package com.stark.analyzer.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.stark.analyzer.dto.FundamentalMetrics;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

@Service
@Slf4j
public class FundamentalDataService {

    private final WebClient webClient;
    private static final String FMP_KEY = "F3oKM1nhrgXDV7C5uY8S2emcLXKvGHam";
    private static final String FINNHUB_KEY = "d7hck4hr01qhiu0b5i5gd7hck4hr01qhiu0b5i60";

    public FundamentalDataService(WebClient.Builder webClientBuilder) {
        this.webClient = webClientBuilder.build();
    }

    /**
     * Fetch fundamentals using Dual-Source Strategy (Patch v18.0)
     */
    public FundamentalMetrics fetchFundamentals(String ticker) {
        log.info("[STARK-DATA] Initiating dual-source fetch for: {}", ticker);
        
        try {
            // STEP 1: PRIMARY SOURCE (FMP)
            FundamentalMetrics fmpData = fetchFromFMP(ticker).block();
            if (fmpData != null) {
                log.info("[STARK-DATA] Fundamentals fetched for {} using FMP.", ticker);
                return fmpData;
            }
        } catch (Exception e) {
            log.warn("[STARK-DATA] FMP failed for {}: {}. Falling back to Finnhub...", ticker, e.getMessage());
        }

        try {
            // STEP 2: FALLBACK SOURCE (Finnhub)
            FundamentalMetrics finnhubData = fetchFromFinnhub(ticker).block();
            if (finnhubData != null) {
                log.info("[STARK-DATA] Fundamentals fetched for {} using Finnhub.", ticker);
                return finnhubData;
            }
        } catch (Exception e) {
            log.error("[STARK-DATA] Finnhub also failed for {}: {}", ticker, e.getMessage());
        }

        log.error("[STARK-DATA] All sources failed for {}. Returning empty fallback metrics.", ticker);
        return createEmptyFallback();
    }

    private Mono<FundamentalMetrics> fetchFromFMP(String ticker) {
        String url = String.format("https://financialmodelingprep.com/api/v3/key-metrics-ttm/%s?apikey=%s", ticker, FMP_KEY);
        return webClient.get()
                .uri(url)
                .retrieve()
                .bodyToMono(JsonNode.class)
                .map(node -> {
                    if (node.isArray() && node.size() > 0) {
                        JsonNode first = node.get(0);
                        return mapFMPToMetrics(first);
                    }
                    return null;
                });
    }

    private FundamentalMetrics mapFMPToMetrics(JsonNode node) {
        FundamentalMetrics m = new FundamentalMetrics();
        m.setPe(node.path("peRatioTTM").asText("0.0"));
        // FMP ROE is decimal (0.45), engine expects absolute (45.0)
        m.setRoe(node.path("returnOnEquityTTM").asDouble(0.0) * 100.0); 
        m.setEps(node.path("netIncomePerShareTTM").asDouble(0.0));
        m.setOperatingMargin(node.path("operatingProfitMarginTTM").asDouble(0.0));
        m.setDebtToEquity(node.path("debtToEquityTTM").asDouble(0.0));
        m.setProfitMargin(node.path("netProfitMarginTTM").asDouble(0.0));
        m.setDividendYield(node.path("dividendYieldTTM").asDouble(0.0) * 100.0);
        m.setFreeCashFlow(node.path("freeCashFlowPerShareTTM").asDouble(0.0));
        m.setPb(node.path("priceToBookRatioTTM").asText("0.0"));
        m.setBeta(node.path("betaTTM").asDouble(0.0));
        return m;
    }

    private Mono<FundamentalMetrics> fetchFromFinnhub(String ticker) {
        String url = String.format("https://finnhub.io/api/v1/stock/metric?symbol=%s&metric=all&token=%s", ticker, FINNHUB_KEY);
        return webClient.get()
                .uri(url)
                .retrieve()
                .bodyToMono(JsonNode.class)
                .map(node -> {
                    JsonNode metric = node.path("metric");
                    if (metric.isObject() && !metric.isEmpty()) {
                        return mapFinnhubToMetrics(metric);
                    }
                    return null;
                });
    }

    private FundamentalMetrics mapFinnhubToMetrics(JsonNode node) {
        FundamentalMetrics m = new FundamentalMetrics();
        m.setPe(node.path("peTTM").asText("0.0"));
        // Finnhub ROE is usually already absolute (45.0)
        m.setRoe(node.path("roeTTM").asDouble(0.0)); 
        m.setEps(node.path("epsActual").asDouble(node.path("epsBasicExclExtraItemsTTM").asDouble(0.0)));
        m.setOperatingMargin(node.path("operatingMarginTTM").asDouble(0.0) / 100.0);
        m.setDebtToEquity(node.path("totalDebt/totalEquity").asDouble(0.0));
        m.setProfitMargin(node.path("netProfitMarginTTM").asDouble(0.0) / 100.0);
        m.setDividendYield(node.path("dividendYieldIndicatedAnnual").asDouble(0.0));
        m.setPb(node.path("pbQuarterly").asText("0.0"));
        return m;
    }

    private FundamentalMetrics createEmptyFallback() {
        FundamentalMetrics m = new FundamentalMetrics();
        m.setPe("0.0");
        m.setRoe(0.0);
        m.setEps(0.0);
        return m;
    }
}
