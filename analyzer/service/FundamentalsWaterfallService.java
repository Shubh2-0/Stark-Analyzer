package com.stark.analyzer.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.stark.analyzer.dto.FundamentalMetrics;
import com.stark.analyzer.dto.SecDataEntity;
import com.stark.analyzer.repository.SecDataRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.publisher.Mono;

import java.time.Duration;

/**
 * STARK Fundamentals Waterfall Service (v101.0 — Mission 2 & 3)
 *
 * Implements a 3-tier waterfall for fetching FundamentalMetrics, ensuring
 * the StarkLogicEngine ALWAYS receives a valid metrics object regardless of
 * API payment status, rate limits, or network failures.
 *
 * Tier 1: FMP /stable/key-metrics  (4s hard timeout — Mission 3)
 * Tier 2: Yahoo Finance quoteSummary (4s hard timeout — Mission 3)
 * Tier 3: SEC Edgar Firestore synthesis (NetIncome + Shares + Equity → EPS, ROE, D/E)
 *
 * Logs at each tier boundary:
 *   [STARK-FALLBACK] FMP Failed. Routing to Yahoo Finance.
 *   [STARK-FALLBACK] Yahoo Failed. Engaging SEC Edgar Synthesis.
 *
 * The returned FundamentalMetrics object is NEVER null.
 * On total failure, returns a neutral survival baseline to prevent VETO triggers.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class FundamentalsWaterfallService {

    private final WebClient webClient;
    private final ObjectMapper objectMapper;
    private final YahooPriceService yahooPriceService;
    private final SecEdgarService secEdgarService;

    @Value("${fmp.api.key}")
    private String fmpApiKey;

    // =========================================================================
    // PUBLIC API: The 3-Tier Waterfall Entry Point
    // =========================================================================

    /**
     * Fetches FundamentalMetrics using the 3-tier waterfall.
     * Strictly non-blocking and timeout-armored at every tier.
     *
     * @param ticker       Stock symbol
     * @param currentPrice Current market price (used in SEC synthesis for P/E calculation)
     * @return FundamentalMetrics, NEVER null
     */
    public Mono<FundamentalMetrics> getFundamentals(String ticker, double currentPrice) {
        return tier1Fmp(ticker)
                .onErrorResume(e -> {
                    boolean isBlocked = isPaymentBlocked(e);
                    boolean isTimeout = e instanceof java.util.concurrent.TimeoutException;

                    if (isBlocked) {
                        log.warn("[STARK-FALLBACK] FMP Failed (402/403/429) for {}. Routing to Yahoo Finance.", ticker);
                    } else if (isTimeout) {
                        log.warn("[STARK-FALLBACK] FMP timed out (4s) for {}. Routing to Yahoo Finance.", ticker);
                    } else {
                        log.warn("[STARK-FALLBACK] FMP Failed for {} ({}). Routing to Yahoo Finance.", ticker, e.getMessage());
                    }

                    return tier2Yahoo(ticker, currentPrice)
                            .flatMap(metrics -> {
                                // Mission 1: Detect Zombie Data (PE=25, EPS=1)
                                try {
                                    double peVal = Double.parseDouble(metrics.getPe());
                                    if (peVal == 25.0 && metrics.getEps() == 1.0) {
                                        log.warn("[STARK-ZOMBIE] Tier 2 returned default baseline for {}. Escalating to Tier 3 SEC.", ticker);
                                        return tier3SecEdgar(ticker, currentPrice);
                                    }
                                } catch (Exception ex) {
                                    log.warn("[STARK-WATERFALL] Could not validate Tier 2 metrics for {}: {}", ticker, ex.getMessage());
                                }
                                return Mono.just(metrics);
                            })
                            .onErrorResume(e2 -> {
                                log.warn("[STARK-FALLBACK] Yahoo Failed for {} ({}). Engaging SEC Edgar Synthesis.", ticker, e2.getMessage());
                                return tier3SecEdgar(ticker, currentPrice);
                            });
                });
    }

    // =========================================================================
    // TIER 1: FMP Key Metrics (4s timeout — Mission 3)
    // =========================================================================

    private Mono<FundamentalMetrics> tier1Fmp(String ticker) {
        if (fmpApiKey == null || fmpApiKey.isBlank()) {
            return Mono.error(new RuntimeException("[STARK-WATERFALL] FMP key not configured."));
        }

        // Try stable endpoint first, fallback URL built in the method
        String stableUrl = String.format(
            "https://financialmodelingprep.com/stable/key-metrics?symbol=%s&period=quarter&limit=2&apikey=%s",
            ticker, fmpApiKey);

        return webClient.get()
                .uri(stableUrl)
                .retrieve()
                .bodyToMono(JsonNode.class)
                // Mission 3: 4s hard timeout
                .timeout(Duration.ofSeconds(4))
                .flatMap(node -> {
                    FundamentalMetrics metrics = parseFmpKeyMetrics(node, ticker);
                    if (metrics != null) {
                        log.info("[STARK-WATERFALL-T1] FMP fundamentals resolved for {}. PE={}, EPS={}",
                                ticker, metrics.getPe(), metrics.getEps());
                        return Mono.just(metrics);
                    }
                    // Empty response — trigger fallback
                    return Mono.error(new RuntimeException("FMP returned empty metrics for " + ticker));
                });
    }

    private FundamentalMetrics parseFmpKeyMetrics(JsonNode node, String ticker) {
        try {
            JsonNode arr = node.isArray() ? node : node.path("metrics");
            if (!arr.isArray() || arr.isEmpty()) return null;

            JsonNode first = arr.path(0);
            FundamentalMetrics m = new FundamentalMetrics();
            m.setPe(String.valueOf(first.path("peRatio").asDouble(0.0)));
            m.setEps(first.path("netIncomePerShare").asDouble(0.0));
            m.setRoe(first.path("roe").asDouble(0.0));
            m.setDebtToEquity(first.path("debtToEquity").asDouble(0.0));
            m.setFreeCashFlow(first.path("freeCashFlowPerShare").asDouble(0.0));
            m.setOperatingMargin(first.path("operatingProfitMargin").asDouble(0.0));
            m.setBeta(1.0); // FMP key-metrics does not return beta — use Yahoo Tier 2 for this
            return m;
        } catch (Exception e) {
            log.warn("[STARK-WATERFALL-T1] Parse error for FMP key-metrics {}: {}", ticker, e.getMessage());
            return null;
        }
    }

    // =========================================================================
    // TIER 2: Yahoo Finance quoteSummary (4s timeout — Mission 3)
    // =========================================================================

    private Mono<FundamentalMetrics> tier2Yahoo(String ticker, double currentPrice) {
        return yahooPriceService.getFallbackFundamentals(ticker)
                // Mission 3: 4s timeout on Yahoo call as well
                .timeout(Duration.ofSeconds(4))
                .map(map -> {
                    FundamentalMetrics m = new FundamentalMetrics();
                    m.setDegraded(true);
                    double pe   = map.getOrDefault("pe", 25.0);
                    double eps  = map.getOrDefault("eps", 0.0);
                    double beta = map.getOrDefault("beta", 1.0);

                    m.setPe(String.valueOf(pe));
                    m.setEps(eps);
                    m.setBeta(beta);

                    // Derive ROE from EPS and price (synthetic approximation)
                    if (eps > 0 && pe > 0 && currentPrice > 0) {
                        // Book Value proxy: price / beta (rough)
                        double bookValueProxy = currentPrice / Math.max(1.0, beta * 1.5);
                        m.setRoe((eps / Math.max(1.0, bookValueProxy)) * 100.0);
                    } else {
                        m.setRoe(0.0);
                    }

                    // FCF proxy: positive EPS → assume ~60% FCF conversion
                    m.setFreeCashFlow(eps > 0 ? eps * 0.6 : 0.0);
                    m.setDebtToEquity(0.5); // Conservative neutral
                    m.setOperatingMargin(0.0);

                    log.info("[STARK-WATERFALL-T2] Yahoo fundamentals for {}: PE={}, EPS={}, Beta={}",
                            ticker, pe, eps, beta);
                    return m;
                });
    }

    // =========================================================================
    // TIER 3: SEC Edgar Firestore Synthesis
    // =========================================================================

    /**
     * Tier 3: Synthesizes FundamentalMetrics from raw SEC data stored in Firestore.
     */
    private Mono<FundamentalMetrics> tier3SecEdgar(String ticker, double currentPrice) {
        return secEdgarService.getSynthesizedFundamentals(ticker, currentPrice)
                .map(data -> {
                    FundamentalMetrics m = new FundamentalMetrics();
                    m.setDegraded(true);
                    m.setEps(data.getOrDefault("eps", 0.0));
                    m.setRoe(data.getOrDefault("roe", 0.0));
                    m.setDebtToEquity(data.getOrDefault("dte", 0.0));
                    m.setFreeCashFlow(data.getOrDefault("ocf", 0.0));
                    m.setPe(String.valueOf(data.getOrDefault("pe", 0.0)));
                    m.setBeta(1.0);
                    return m;
                })
                .switchIfEmpty(Mono.defer(() -> {
                    log.warn("[STARK-WATERFALL-T3] No SEC data found for {}. Using neutral survival baseline.", ticker);
                    return Mono.just(buildSurvivalBaseline(ticker));
                }))
                .onErrorResume(e -> {
                    log.error("[STARK-WATERFALL-T3] SEC Edgar synthesis failed for {}: {}. Using survival baseline.", ticker, e.getMessage());
                    return Mono.just(buildSurvivalBaseline(ticker));
                });
    }


    /**
     * Neutral survival baseline — non-penalising defaults that prevent VETO_CLAUSE.
     * Used only when all 3 tiers fail completely.
     */
    private FundamentalMetrics buildSurvivalBaseline(String ticker) {
        log.warn("[STARK-WATERFALL] TOTAL FAILURE for {}. Issuing neutral survival FundamentalMetrics.", ticker);
        FundamentalMetrics m = new FundamentalMetrics();
        m.setDegraded(true); // Patch v102.0 Mission 4
        m.setPe("25.0");
        m.setEps(1.0);
        m.setRoe(15.0);       // Industry average approximation
        m.setDebtToEquity(0.5); // Conservative, non-penalising
        m.setFreeCashFlow(1.0); // Positive — avoids FCF halving
        m.setOperatingMargin(0.0);
        m.setBeta(1.0);
        return m;
    }

    // =========================================================================
    // HELPERS
    // =========================================================================

    private boolean isPaymentBlocked(Throwable e) {
        if (e instanceof WebClientResponseException wcre) {
            int code = wcre.getStatusCode().value();
            return code == 402 || code == 403 || code == 429;
        }
        return false;
    }
}
