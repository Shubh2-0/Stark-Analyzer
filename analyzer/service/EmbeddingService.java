package com.stark.analyzer.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Service
@Slf4j
public class EmbeddingService {

    private final WebClient webClient;
    private final ObjectMapper objectMapper;

    @Value("${gemini.api.key}")
    private String geminiApiKey;

    @Value("${pinecone.api.key}")
    private String pineconeApiKey;

    @Value("${pinecone.host.url}")
    private String pineconeHostUrl;

    public EmbeddingService(WebClient.Builder webClientBuilder, ObjectMapper objectMapper) {
        this.webClient = webClientBuilder.build();
        this.objectMapper = objectMapper;
    }

    public Mono<List<Double>> getEmbedding(String text) {
        String url = "https://generativelanguage.googleapis.com/v1beta/models/text-embedding-004:embedContent?key=" + geminiApiKey;
        Map<String, Object> requestBody = Map.of(
                "model", "models/text-embedding-004",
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
                        for (JsonNode val : values) vector.add(val.asDouble());
                    }
                    return vector;
                });
    }

    public Mono<Void> upsertChunk(FmpService.TranscriptChunk chunk) {
        return getEmbedding(chunk.text())
                .flatMap(vector -> {
                    long timestamp = System.currentTimeMillis();
                    Map<String, Object> vectorData = Map.of(
                            "id", chunk.ticker() + "-" + UUID.randomUUID().toString(),
                            "values", vector,
                            "metadata", Map.of(
                                    "ticker", chunk.ticker(),
                                    "source", "fmp_earnings",
                                    "text", chunk.text(),
                                    "timestamp", timestamp,
                                    "fiscal_quarter", "Q" + chunk.quarter() + "-" + chunk.year(),
                                    "transcript_date", chunk.date()
                            )
                    );
                    return webClient.post()
                            .uri(pineconeHostUrl + "/vectors/upsert")
                            .header("Api-Key", pineconeApiKey)
                            .contentType(MediaType.APPLICATION_JSON)
                            .bodyValue(Map.of("vectors", List.of(vectorData)))
                            .retrieve()
                            .bodyToMono(Void.class);
                })
                .doOnSuccess(v -> log.info("[STARK-VECTOR] Upserted chunk for {}", chunk.ticker()))
                .doOnError(e -> log.error("[STARK-VECTOR] Upsert failed: {}", e.getMessage()));
    }

    public Mono<String> getInstitutionalMemory(String ticker) {
        String queryText = "Earnings Guidance, Forward Projections, CEO Statements, Next Quarter performance for " + ticker;
        return getEmbedding(queryText)
                .flatMap(vector -> {
                    long threshold = System.currentTimeMillis() - (365L * 2 * 24 * 60 * 60 * 1000); // 24 months
                    Map<String, Object> requestBody = Map.of(
                            "vector", vector,
                            "topK", 3,
                            "includeMetadata", true,
                            "filter", Map.of(
                                    "ticker", Map.of("$eq", ticker),
                                    "timestamp", Map.of("$gte", threshold)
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
                                StringBuilder sb = new StringBuilder();
                                JsonNode matches = json.path("matches");
                                if (matches.isArray() && matches.size() > 0) {
                                    for (JsonNode m : matches) {
                                        sb.append(m.path("metadata").path("text").asText("")).append("\n---\n");
                                    }
                                }
                                return sb.length() > 0 ? sb.toString() : "No significant institutional memory found.";
                            });
                })
                .onErrorResume(e -> Mono.just("Memory retrieval offline."));
    }

    public Mono<String> getHistoricalInstitutionalMemory(String ticker, java.time.LocalDate targetDate) {
        String queryText = "Earnings Guidance, Forward Projections, CEO Statements, Next Quarter performance for " + ticker;
        return getEmbedding(queryText)
                .flatMap(vector -> {
                    // Filter: timestamp <= targetDate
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
                                StringBuilder sb = new StringBuilder();
                                JsonNode matches = json.path("matches");
                                if (matches.isArray() && matches.size() > 0) {
                                    for (JsonNode m : matches) {
                                        sb.append(m.path("metadata").path("text").asText("")).append("\n---\n");
                                    }
                                }
                                return sb.length() > 0 ? sb.toString() : "No significant institutional memory found before this date.";
                            });
                })
                .onErrorResume(e -> Mono.just("Memory retrieval offline."));
    }

    public Mono<String> getLatestStoredDate(String ticker) {
        log.info("[STARK-MEMORY] Fetching latest stored date for {}", ticker);
        List<Double> dummyVector = java.util.Collections.nCopies(768, 0.0);

        Map<String, Object> requestBody = Map.of(
                "vector", dummyVector,
                "topK", 5,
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
                    String latestDate = "1900-01-01";
                    boolean found = false;
                    if (matches.isArray() && matches.size() > 0) {
                        for (JsonNode m : matches) {
                            String d = m.path("metadata").path("transcript_date").asText("");
                            if (!d.isEmpty() && !d.equals("null")) {
                                found = true;
                                if (d.compareTo(latestDate) > 0) {
                                    latestDate = d;
                                }
                            }
                        }
                    }
                    return found ? latestDate : "N/A";
                })
                .onErrorReturn("N/A");
    }

    public Mono<Boolean> isTickerInIndex(String ticker) {
        // Query minimal metadata to check existence
        List<Double> dummyVector = java.util.Collections.nCopies(768, 0.0);
        Map<String, Object> requestBody = Map.of(
                "vector", dummyVector,
                "topK", 1,
                "filter", Map.of("ticker", Map.of("$eq", ticker))
        );
        return webClient.post()
                .uri(pineconeHostUrl + "/query")
                .header("Api-Key", pineconeApiKey)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(requestBody)
                .retrieve()
                .bodyToMono(JsonNode.class)
                .map(json -> json.path("matches").isArray() && json.path("matches").size() > 0)
                .onErrorResume(e -> Mono.just(false));
    }

    public Mono<Void> pruneOldMemory() {
        long threshold = System.currentTimeMillis() - (365L * 2 * 24 * 60 * 60 * 1000);
        log.info("[STARK-MEMORY] Pruning memory older than: {}", threshold);
        
        Map<String, Object> requestBody = Map.of(
                "filter", Map.of("timestamp", Map.of("$lt", threshold))
        );

        return webClient.post()
                .uri(pineconeHostUrl + "/vectors/delete")
                .header("Api-Key", pineconeApiKey)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(requestBody)
                .retrieve()
                .bodyToMono(Void.class)
                .doOnSuccess(v -> log.info("[STARK-MEMORY] Pruning complete."))
                .doOnError(e -> log.error("[STARK-MEMORY] Pruning failed: {}", e.getMessage()));
    }
}
