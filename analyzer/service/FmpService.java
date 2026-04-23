package com.stark.analyzer.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.List;

@Service
@Slf4j
public class FmpService {

    private final WebClient webClient;
    private final ObjectMapper objectMapper;
    private final EmbeddingService embeddingService;

    @Value("${fmp.api.key}")
    private String fmpApiKey;

    public FmpService(WebClient.Builder webClientBuilder, ObjectMapper objectMapper, EmbeddingService embeddingService) {
        this.webClient = webClientBuilder.build();
        this.objectMapper = objectMapper;
        this.embeddingService = embeddingService;
    }

    public Mono<List<TranscriptChunk>> fetchAndChunkLatestTranscripts(String ticker) {
        String url = String.format("https://financialmodelingprep.com/api/v3/earning_call_transcript/%s?apikey=%s", ticker, fmpApiKey);
        
        return webClient.get()
                .uri(url)
                .retrieve()
                .bodyToMono(JsonNode.class)
                .map(jsonNode -> {
                    List<TranscriptChunk> chunks = new ArrayList<>();
                    if (jsonNode.isArray() && jsonNode.size() > 0) {
                        JsonNode call = jsonNode.get(0); // Latest transcript
                        String content = call.path("content").asText();
                        int quarter = call.path("quarter").asInt();
                        int year = call.path("year").asInt();
                        String date = call.path("date").asText();

                        List<String> textChunks = splitIntoChunks(content, 1000, 150);
                        for (String textChunk : textChunks) {
                            chunks.add(new TranscriptChunk(ticker, textChunk, quarter, year, date));
                        }
                    } else {
                        log.warn("[STARK-FMP] No transcripts found for {}", ticker);
                    }
                    return chunks;
                })
                .doOnError(e -> log.error("[STARK-FMP] Error fetching from FMP: {}", e.getMessage()));
    }

    public Mono<Boolean> isMemoryOutdated(String ticker) {
        return Mono.zip(
            getLatestTranscriptDateFromFmp(ticker),
            embeddingService.getLatestStoredDate(ticker)
        ).map(tuple -> {
            String fmpDate = tuple.getT1();
            String pineconeDate = tuple.getT2();
            
            log.info("[STARK-VERSIONING] Checking {} - FMP: {} | Pinecone: {}", ticker, fmpDate, pineconeDate);
            
            if (fmpDate.equals("N/A")) return false;
            if (pineconeDate.equals("N/A")) return true;
            
            return fmpDate.compareTo(pineconeDate) > 0;
        });
    }

    public Mono<String> getLatestTranscriptDateFromFmp(String ticker) {
        String url = String.format("https://financialmodelingprep.com/api/v3/earning_call_transcript/%s?apikey=%s", ticker, fmpApiKey);
        return webClient.get()
                .uri(url)
                .retrieve()
                .bodyToMono(JsonNode.class)
                .map(node -> {
                    if (node.isArray() && node.size() > 0) {
                        return node.get(0).path("date").asText("N/A");
                    }
                    return "N/A";
                })
                .onErrorReturn("N/A");
    }

    private List<String> splitIntoChunks(String text, int chunkSize, int overlap) {
        List<String> chunks = new ArrayList<>();
        if (text == null || text.isEmpty()) return chunks;
        int start = 0;
        while (start < text.length()) {
            int end = Math.min(text.length(), start + chunkSize);
            chunks.add(text.substring(start, end));
            if (end == text.length()) break;
            start += chunkSize - overlap;
        }
        return chunks;
    }

    public static record TranscriptChunk(String ticker, String text, int quarter, int year, String date) {}
}
