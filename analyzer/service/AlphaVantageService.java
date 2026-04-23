package com.stark.analyzer.service;

import com.fasterxml.jackson.databind.JsonNode;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.time.LocalDate;

@Service
@Slf4j
public class AlphaVantageService {

    private final WebClient webClient;

    @Value("${alphavantage.api.key:demo}")
    private String apiKey;

    public AlphaVantageService(WebClient.Builder webClientBuilder) {
        this.webClient = webClientBuilder
                .baseUrl("https://www.alphavantage.co")
                .build();
    }

    public Mono<Double> getHistoricalPrice(String ticker, LocalDate date) {
        if ("demo".equalsIgnoreCase(apiKey)) {
            log.warn("[STARK-WARN] AlphaVantage fallback disabled. 'demo' key only works for IBM. Please add your real key.");
            return Mono.just(0.0);
        }
        
        String keyPreview = (apiKey != null && apiKey.length() > 4) ? apiKey.substring(0, 4) + "..." : "NONE";
        log.info("[STARK-ALPHA-RECOVERY] Requesting price for {} on {} via Alpha Vantage using API Key: {}", ticker, date, keyPreview);
        
        String url = String.format("/query?function=TIME_SERIES_DAILY&symbol=%s&apikey=%s&outputsize=full", 
                ticker, apiKey);

        return webClient.get()
                .uri(url)
                .retrieve()
                .bodyToMono(JsonNode.class)
                .map(node -> {
                    try {
                        if (node.has("Note")) {
                            log.warn("[STARK-ALPHA-LIMIT] Rate limit hit for Alpha Vantage: {}", node.get("Note").asText());
                            return 0.0;
                        }
                        
                        JsonNode timeSeries = node.path("Time Series (Daily)");
                        String dateStr = date.toString();
                        
                        if (timeSeries.has(dateStr)) {
                            return timeSeries.get(dateStr).path("4. close").asDouble();
                        }
                        
                        // Fallback: search nearest previous date if target is weekend/holiday
                        for (int i = 1; i <= 5; i++) {
                            String prevDate = date.minusDays(i).toString();
                            if (timeSeries.has(prevDate)) {
                                log.info("[STARK-ALPHA-RECOVERY] Target date {} unavailable. Using nearest: {}", dateStr, prevDate);
                                return timeSeries.get(prevDate).path("4. close").asDouble();
                            }
                        }
                    } catch (Exception e) {
                        log.error("[STARK-ALPHA-ERROR] Error parsing Alpha Vantage response for {}: {}", ticker, e.getMessage());
                    }
                    return 0.0;
                })
                .onErrorReturn(0.0);
    }
}
