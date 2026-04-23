package com.stark.analyzer.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

@Service
@Slf4j
public class OptionsService {

    private final WebClient webClient;
    private final ObjectMapper objectMapper;

    @Value("${fmp.api.key}")
    private String fmpApiKey;

    public OptionsService(WebClient.Builder webClientBuilder, ObjectMapper objectMapper) {
        this.webClient = webClientBuilder.build();
        this.objectMapper = objectMapper;
    }

    /**
     * Mission 2: Options Sentiment (Put/Call Ratio)
     * Fetches the latest Put/Call ratio for the ticker.
     */
    public Mono<Double> getPutCallRatio(String ticker) {
        String url = String.format("https://financialmodelingprep.com/api/v4/options/put_call_ratio?symbol=%s&apikey=%s", ticker, fmpApiKey);
        
        return webClient.get()
                .uri(url)
                .retrieve()
                .bodyToMono(JsonNode.class)
                .map(node -> {
                    if (node.isArray() && node.size() > 0) {
                        // The API returns a list, we take the most recent one
                        return node.get(0).path("putCallRatio").asDouble(0.0);
                    }
                    return 0.0;
                })
                .onErrorResume(e -> {
                    log.warn("[STARK-OPTIONS] Error fetching Put/Call Ratio for {}: {}", ticker, e.getMessage());
                    return Mono.just(0.0);
                });
    }

    /**
     * Mission 2: Institutional Ownership
     * Fetches the institutional ownership percentage as a fallback/complement.
     */
    public Mono<Double> getInstitutionalOwnership(String ticker) {
        String url = String.format("https://financialmodelingprep.com/api/v4/institutional-ownership/symbol-ownership?symbol=%s&apikey=%s", ticker, fmpApiKey);
        
        return webClient.get()
                .uri(url)
                .retrieve()
                .bodyToMono(JsonNode.class)
                .map(node -> {
                    if (node.isArray() && node.size() > 0) {
                        return node.get(0).path("ownershipPercent").asDouble(0.0);
                    }
                    return 0.0;
                })
                .onErrorResume(e -> {
                    log.warn("[STARK-INSTITUTIONAL] Error fetching Institutional Ownership for {}: {}", ticker, e.getMessage());
                    return Mono.just(0.0);
                });
    }
}
