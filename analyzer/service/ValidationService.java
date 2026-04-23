package com.stark.analyzer.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.stark.analyzer.exception.InvalidTickerException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

@Service
@Slf4j
public class ValidationService {
    private final WebClient webClient;

    public ValidationService(WebClient.Builder builder) {
        this.webClient = builder.baseUrl("https://query1.finance.yahoo.com/v1/finance/search").build();
    }

    public Mono<Void> validateTicker(String ticker) {
        return webClient.get()
                .uri(uriBuilder -> uriBuilder.queryParam("q", ticker).build())
                .retrieve()
                .bodyToMono(JsonNode.class)
                .flatMap(response -> {
                    // Verificamos si hay resultados en el campo "quotes"
                    boolean exists = response.has("quotes") && response.path("quotes").isArray() && response.path("quotes").elements().hasNext();
                    
                    if (!exists) {
                        log.warn("Ticker inválido detectado: {}", ticker);
                        return Mono.error(new InvalidTickerException("El ticker " + ticker + " no es válido en Yahoo Finance."));
                    }
                    
                    log.info("Ticker {} validado correctamente.", ticker);
                    return Mono.empty();
                })
                .onErrorResume(error -> {
                    if (error instanceof InvalidTickerException) {
                        return Mono.error(error);
                    }
                    log.warn("Error conectando con Yahoo Finance para {}. Bypass de validación activado. Error: {}", ticker, error.getMessage());
                    return Mono.empty(); // Asumir válido en caso de 429 u otros fallos de la API
                })
                .then();
    }
}
