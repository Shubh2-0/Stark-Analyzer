package com.stark.analyzer.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

@Service
@Slf4j
public class VectorService {

    private final WebClient webClient;
    private final ObjectMapper objectMapper;

    @Value("${gemini.api.key}")
    private String geminiApiKey;

    @Value("${pinecone.api.key}")
    private String pineconeApiKey;

    @Value("${pinecone.host.url}")
    private String pineconeHostUrl;

    public VectorService(WebClient.Builder webClientBuilder, ObjectMapper objectMapper) {
        this.webClient = webClientBuilder.build();
        this.objectMapper = objectMapper;
        log.info("[STARK-INIT] RAG Pipeline upgraded to gemini-embedding-2-preview (Full 3072 Dimensions).");
    }

    /**
     * Genera un embedding vectorial de alta resolución (3072 dims) usando Gemini Embedding 2.
     */
    public Mono<List<Double>> getEmbedding(String text) {
        // Mission 1: Migration to Gemini Embedding 2 (Full Resolution v1beta)
        String url = "https://generativelanguage.googleapis.com/v1beta/models/gemini-embedding-2-preview:embedContent?key=" + geminiApiKey;

        Map<String, Object> requestBody = Map.of(
                "model", "models/gemini-embedding-2-preview",
                "content", Map.of("parts", List.of(Map.of("text", text)))
        );

        return webClient.post()
                .uri(url)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(requestBody)
                .retrieve()
                .bodyToMono(JsonNode.class)
                .map(json -> {
                    List<Double> vector = new ArrayList<>();
                    JsonNode values = json.path("embedding").path("values");
                    if (values.isArray()) {
                        for (JsonNode val : values) {
                            vector.add(val.asDouble());
                        }
                    }
                    return vector;
                });
    }

    /**
     * Sube un chunk de texto a Pinecone.
     */
    public Mono<Void> upsertChunk(EarningsCallService.TranscriptChunk chunk) {
        return getEmbedding(chunk.text)
                .flatMap(vector -> {
                    String id = chunk.ticker + "-" + UUID.randomUUID().toString();
                    Map<String, Object> vectorData = Map.of(
                            "id", id,
                            "values", vector,
                            "metadata", Map.of(
                                    "ticker", chunk.ticker,
                                    "date", chunk.date,
                                    "source", "earnings_call",
                                    "text", chunk.text
                            )
                    );

                    Map<String, Object> requestBody = Map.of("vectors", List.of(vectorData));

                    return webClient.post()
                            .uri(pineconeHostUrl + "/vectors/upsert")
                            .header("Api-Key", pineconeApiKey)
                            .contentType(MediaType.APPLICATION_JSON)
                            .bodyValue(requestBody)
                            .retrieve()
                            .bodyToMono(Void.class);
                })
                .doOnSuccess(v -> log.info("[STARK-RAG] Chunk upserted to Pinecone for {}", chunk.ticker))
                .doOnError(e -> log.error("[STARK-RAG] Error upserting to Pinecone: {}", e.getMessage()));
    }

    /**
     * Procesa y sube una lista de chunks.
     */
    public Mono<Void> ingestTranscripts(List<EarningsCallService.TranscriptChunk> chunks) {
        return Flux.fromIterable(chunks)
                // Usar delay para no saturar los límites de la API de Gemini (15 RPM o similar)
                .delayElements(java.time.Duration.ofMillis(500))
                .flatMap(this::upsertChunk)
                .then();
    }

    /**
     * Consulta Pinecone buscando la memoria institucional más relevante para el ticker actual.
     */
    public Mono<String> getRelevantContext(String ticker, String queryText) {
        log.info("[STARK-RAG] Querying Pinecone for ticker: {}", ticker);
        return getEmbedding(queryText)
                .flatMap(vector -> {
                    Map<String, Object> requestBody = Map.of(
                            "vector", vector,
                            "topK", 3,
                            "includeMetadata", true,
                            "filter", Map.of("ticker", Map.of("$eq", ticker))
                    );

                    return webClient.post()
                            .uri(pineconeHostUrl + "/query")
                            .header("Api-Key", pineconeApiKey)
                            .contentType(MediaType.APPLICATION_JSON)
                            .bodyValue(requestBody)
                            .retrieve()
                            .bodyToMono(JsonNode.class)
                            .map(json -> {
                                JsonNode matches = json.path("matches");
                                if (matches.isArray() && matches.size() > 0) {
                                    StringBuilder sb = new StringBuilder();
                                    for (JsonNode match : matches) {
                                        String date = match.path("metadata").path("date").asText("Unknown Date");
                                        String text = match.path("metadata").path("text").asText("");
                                        sb.append("--- [").append(date).append("] ---\n").append(text).append("\n\n");
                                    }
                                    return sb.toString();
                                }
                                return "No se encontró memoria institucional relevante para " + ticker + ".";
                            });
                })
                .onErrorResume(e -> {
                    log.error("[STARK-RAG] Fallo al consultar Pinecone: {}", e.getMessage());
                    return Mono.just("Error al recuperar memoria institucional.");
                });
    }

    /**
     * Consulta Pinecone buscando la memoria institucional más relevante para el ticker actual, antes de una fecha.
     */
    public Mono<String> getHistoricalRelevantContext(String ticker, String queryText, java.time.LocalDate targetDate) {
        log.info("[STARK-RAG] Querying Pinecone for ticker: {} before {}", ticker, targetDate);
        return getEmbedding(queryText)
                .flatMap(vector -> {
                    long targetTimestamp = targetDate.atStartOfDay(java.time.ZoneId.systemDefault()).toInstant().toEpochMilli();
                    Map<String, Object> requestBody = Map.of(
                            "vector", vector,
                            "topK", 3,
                            "includeMetadata", true,
                            "filter", Map.of(
                                "ticker", Map.of("$eq", ticker),
                                "timestamp", Map.of("$lte", targetTimestamp)
                            )
                    );

                    return webClient.post()
                            .uri(pineconeHostUrl + "/query")
                            .header("Api-Key", pineconeApiKey)
                            .contentType(MediaType.APPLICATION_JSON)
                            .bodyValue(requestBody)
                            .retrieve()
                            .bodyToMono(JsonNode.class)
                            .map(json -> {
                                JsonNode matches = json.path("matches");
                                if (matches.isArray() && matches.size() > 0) {
                                    StringBuilder sb = new StringBuilder();
                                    for (JsonNode match : matches) {
                                        String date = match.path("metadata").path("date").asText("Unknown Date");
                                        String text = match.path("metadata").path("text").asText("");
                                        sb.append("--- [").append(date).append("] ---\n").append(text).append("\n\n");
                                    }
                                    return sb.toString();
                                }
                                return "No se encontró memoria institucional relevante para " + ticker + " antes de esta fecha.";
                            });
                })
                .onErrorResume(e -> {
                    log.error("[STARK-RAG] Fallo al consultar Pinecone: {}", e.getMessage());
                    return Mono.just("Error al recuperar memoria institucional.");
                });
    }
}
