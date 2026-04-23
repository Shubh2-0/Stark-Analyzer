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
public class EarningsCallService {

    private final WebClient webClient;
    private final ObjectMapper objectMapper;

    @Value("${fmp.api.key}")
    private String fmpApiKey;

    public EarningsCallService(WebClient.Builder webClientBuilder, ObjectMapper objectMapper) {
        this.webClient = webClientBuilder.build();
        this.objectMapper = objectMapper;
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
                        // Tomamos los últimos 2 trimestres para memoria reciente
                        int limit = Math.min(2, jsonNode.size());
                        for (int i = 0; i < limit; i++) {
                            JsonNode call = jsonNode.get(i);
                            String date = call.path("date").asText();
                            String content = call.path("content").asText();
                            
                            List<String> textChunks = splitIntoChunks(content, 1000, 200);
                            for (String textChunk : textChunks) {
                                chunks.add(new TranscriptChunk(ticker, date, textChunk));
                            }
                        }
                    } else {
                        log.warn("[STARK-RAG] No se encontraron transcripts para {}", ticker);
                    }
                    return chunks;
                })
                .doOnError(e -> log.error("[STARK-RAG] Error fetching transcripts from FMP: {}", e.getMessage()));
    }

    private List<String> splitIntoChunks(String text, int chunkSize, int overlap) {
        List<String> chunks = new ArrayList<>();
        if (text == null || text.isEmpty()) return chunks;
        
        int start = 0;
        while (start < text.length()) {
            int end = Math.min(text.length(), start + chunkSize);
            chunks.add(text.substring(start, end));
            if (end == text.length()) {
                break;
            }
            start += chunkSize - overlap;
        }
        return chunks;
    }

    public static class TranscriptChunk {
        public String ticker;
        public String date;
        public String text;

        public TranscriptChunk(String ticker, String date, String text) {
            this.ticker = ticker;
            this.date = date;
            this.text = text;
        }
    }
}
