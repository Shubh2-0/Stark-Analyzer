package com.stark.analyzer.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.time.LocalDate;
import java.time.format.DateTimeFormatter;

@Service
@Slf4j
public class InsiderService {

    private final WebClient webClient;
    private final ObjectMapper objectMapper;

    @Value("${fmp.api.key}")
    private String fmpApiKey;

    public InsiderService(WebClient.Builder webClientBuilder, ObjectMapper objectMapper) {
        this.webClient = webClientBuilder.build();
        this.objectMapper = objectMapper;
    }

    /**
     * Mission 1: Insider Trading
     * Calculates the net balance of shares (Total Buys - Total Sells) in the last 90 days.
     */
    public Mono<Long> getNetInsiderSentiment(String ticker) {
        String url = String.format("https://financialmodelingprep.com/api/v3/insider-trading?symbol=%s&limit=25&apikey=%s", ticker, fmpApiKey);
        
        return webClient.get()
                .uri(url)
                .retrieve()
                .bodyToMono(JsonNode.class)
                .map(node -> {
                    if (node.isArray()) {
                        long netBalance = 0;
                        LocalDate ninetyDaysAgo = LocalDate.now().minusDays(90);
                        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

                        for (JsonNode trade : node) {
                            try {
                                String dateStr = trade.path("fillingDate").asText();
                                if (dateStr.isEmpty()) continue;
                                
                                // FMP format is usually YYYY-MM-DD HH:mm:ss or YYYY-MM-DD
                                LocalDate fillDate = LocalDate.parse(dateStr.contains(" ") ? dateStr : dateStr + " 00:00:00", formatter);
                                
                                if (fillDate.isAfter(ninetyDaysAgo)) {
                                    String type = trade.path("transactionType").asText();
                                    long shares = trade.path("securitiesTransacted").asLong();
                                    
                                    if (type.contains("P-Purchase") || type.contains("Buy")) {
                                        netBalance += shares;
                                    } else if (type.contains("S-Sale") || type.contains("Sell")) {
                                        netBalance -= shares;
                                    }
                                }
                            } catch (Exception e) {
                                log.warn("[STARK-INSIDER] Error parsing trade date: {}", e.getMessage());
                            }
                        }
                        return netBalance;
                    }
                    return 0L;
                })
                .onErrorResume(e -> {
                    log.error("[STARK-INSIDER] Error fetching data: {}", e.getMessage());
                    return Mono.just(0L);
                });
    }
}
