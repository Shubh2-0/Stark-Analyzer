package com.stark.analyzer.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.publisher.Mono;

import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

/**
 * STARK FMP Historical Service (v95.0 - Null-Safe Network)
 * Mission 1:
 *  - All .get(0) replaced with null-safe .path(0) checks.
 *  - Status 429 (Rate Limit) added to fallback trigger alongside 402/403.
 *  - V3 fallback URL built via clean String.format() instead of brittle .replace() chains.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class FmpHistoricalService {

    private final WebClient webClient;
    private final ObjectMapper objectMapper;
    private final YahooFinanceService yahooFinanceService;
    private final YahooPriceService yahooPriceService;

    @Value("${fmp.api.key}")
    private String fmpApiKey;

    @PostConstruct
    public void init() {
        if (fmpApiKey == null || fmpApiKey.isEmpty()) {
            log.error("[CRITICAL] [STARK-CONFIG] FMP API Key is MISSING or EMPTY.");
        } else {
            log.info("[STARK-INIT] FMP Historical Service active. Key loaded ({}...).", fmpApiKey.substring(0, 4));
        }
    }

    // Patch v101.0 Mission 1: 3-level cascade with 8s timeout armor + Yahoo fallback.
    // Level 1: FMP Stable API (primary)
    // Level 2: FMP V3 API (on 402/403/429)
    // Level 3: Empty node — callers have their own onErrorResume to Yahoo candle fallback
    private Mono<JsonNode> fetchWithFallback(String stableUrl, String v3Url) {
        return webClient.get().uri(stableUrl).retrieve().bodyToMono(JsonNode.class)
                // Mission 2: 8-second hard timeout — no hanging broken pipes
                .timeout(java.time.Duration.ofSeconds(8))
                .onErrorResume(e -> {
                    if (e instanceof WebClientResponseException wcre) {
                        int status = wcre.getStatusCode().value();
                        if (status == 402 || status == 403 || status == 429) {
                            log.warn("[STARK-FALLBACK] FMP Stable returned {} for {}. Cascading to V3...", status, stableUrl);
                            return webClient.get().uri(v3Url).retrieve().bodyToMono(JsonNode.class)
                                    .timeout(java.time.Duration.ofSeconds(8))
                                    .onErrorResume(e2 -> {
                                        log.warn("[STARK-FALLBACK-L3] FMP V3 also failed ({}). Returning empty node — callers will route to Yahoo.",
                                                e2.getMessage());
                                        return Mono.just(objectMapper.createArrayNode());
                                    });
                        }
                    } else if (e instanceof java.util.concurrent.TimeoutException) {
                        log.warn("[STARK-TIMEOUT] FMP Stable timed out (8s). Cascading to V3: {}", v3Url);
                        return webClient.get().uri(v3Url).retrieve().bodyToMono(JsonNode.class)
                                .timeout(java.time.Duration.ofSeconds(8))
                                .onErrorResume(e2 -> {
                                    log.warn("[STARK-TIMEOUT-L3] FMP V3 also timed out. Returning empty node.");
                                    return Mono.just(objectMapper.createArrayNode());
                                });
                    }
                    log.error("[STARK-FMP-NETWORK] Non-retryable error for URL {}: {}", stableUrl, e.getMessage());
                    return Mono.just(objectMapper.createArrayNode());
                });
    }

    public Mono<Double> getHistoricalPrice(String ticker, LocalDate date) {
        if (fmpApiKey == null || fmpApiKey.isEmpty()) return Mono.just(0.0);

        // Mission 1: Clean URL construction — no brittle .replace() chains
        String stableUrl = String.format(
                "https://financialmodelingprep.com/stable/historical-price-eod/full?symbol=%s&from=%s&to=%s&apikey=%s",
                ticker, date.minusDays(10), date, fmpApiKey);
        String v3Url = String.format(
                "https://financialmodelingprep.com/api/v3/historical-price-full/%s?from=%s&to=%s&apikey=%s",
                ticker, date.minusDays(10), date, fmpApiKey);

        return fetchWithFallback(stableUrl, v3Url)
                .map(node -> {
                    // Mission 1: Null-safe array access
                    JsonNode dataArray = node.isArray() ? node : node.path("historical");
                    if (!dataArray.isArray() || dataArray.isEmpty()) return 0.0;

                    List<JsonNode> sorted = new ArrayList<>();
                    dataArray.forEach(sorted::add);
                    sorted.sort((a, b) -> b.path("date").asText("").compareTo(a.path("date").asText("")));

                    JsonNode first = sorted.get(0);
                    return first.path("close").asDouble(0.0);
                })
                .onErrorReturn(0.0);
    }

    public Mono<List<com.stark.analyzer.dto.ChartDataPoint>> getHistoricalData(String ticker, LocalDate targetDate) {
        LocalDate startDate = targetDate.minusDays(150);
        return getHistoricalCandles(ticker, startDate, targetDate);
    }

    public Mono<List<com.stark.analyzer.dto.ChartDataPoint>> getHistoricalCandles(String ticker, LocalDate startDate, LocalDate endDate) {
        if (fmpApiKey == null || fmpApiKey.isEmpty()) return Mono.just(new ArrayList<>());

        // Mission 1: Clean URL construction
        String stableUrl = String.format(
                "https://financialmodelingprep.com/stable/historical-price-eod/full?symbol=%s&from=%s&to=%s&apikey=%s",
                ticker, startDate, endDate, fmpApiKey);
        String v3Url = String.format(
                "https://financialmodelingprep.com/api/v3/historical-price-full/%s?from=%s&to=%s&apikey=%s",
                ticker, startDate, endDate, fmpApiKey);

        return fetchWithFallback(stableUrl, v3Url)
                .map(node -> {
                    List<com.stark.analyzer.dto.ChartDataPoint> candles = new ArrayList<>();
                    JsonNode dataArray = node.isArray() ? node : node.path("historical");

                    if (!dataArray.isArray()) return candles;

                    for (int i = dataArray.size() - 1; i >= 0; i--) {
                        // Mission 1: .path(i) instead of .get(i)
                        JsonNode day = dataArray.path(i);
                        if (day.isMissingNode()) continue;
                        String dateStr = day.path("date").asText("");
                        if (dateStr.isEmpty()) continue;
                        long unixTime = LocalDate.parse(dateStr).atStartOfDay(ZoneOffset.UTC).toEpochSecond();
                        candles.add(new com.stark.analyzer.dto.ChartDataPoint(
                                unixTime,
                                day.path("open").asDouble(0.0),
                                day.path("high").asDouble(0.0),
                                day.path("low").asDouble(0.0),
                                day.path("close").asDouble(0.0),
                                day.path("volume").asLong(0L),
                                0.0
                        ));
                    }
                    return candles;
                })
                .flatMap(candles -> {
                    if (candles.isEmpty()) {
                        log.warn("[STARK-CANDLE-RECOVERY] FMP returned empty candles for {}. Falling back to Yahoo Finance...", ticker);
                        long p1 = startDate.atStartOfDay(ZoneOffset.UTC).toEpochSecond();
                        long p2 = endDate.atStartOfDay(ZoneOffset.UTC).toEpochSecond();
                        return yahooFinanceService.getHistoricalDataByPeriod(ticker, p1, p2, "1d");
                    }
                    return Mono.just(candles);
                })
                .onErrorResume(e -> {
                    log.warn("[STARK-CANDLE-RECOVERY] FMP failed for {}. Trying Yahoo Finance as final fallback...", ticker);
                    long p1 = startDate.atStartOfDay(ZoneOffset.UTC).toEpochSecond();
                    long p2 = endDate.atStartOfDay(ZoneOffset.UTC).toEpochSecond();
                    return yahooFinanceService.getHistoricalDataByPeriod(ticker, p1, p2, "1d");
                });
    }

    public Mono<JsonNode> getHistoricalRatios(String ticker, LocalDate targetDate) {
        if (fmpApiKey == null || fmpApiKey.isEmpty()) return Mono.just(objectMapper.createObjectNode());

        String stableUrl = String.format(
                "https://financialmodelingprep.com/stable/key-metrics?symbol=%s&period=quarter&limit=5&apikey=%s",
                ticker, fmpApiKey);
        String v3Url = String.format(
                "https://financialmodelingprep.com/api/v3/key-metrics-ttm/%s?apikey=%s",
                ticker, fmpApiKey);

        return fetchWithFallback(stableUrl, v3Url)
                .flatMap(node -> {
                    if (node.isArray() && !node.isEmpty()) {
                        JsonNode report = findNearestReport(node, targetDate, ticker);
                        if (report.has("peRatio")) return Mono.just(report);
                    }
                    log.info("[STARK-DATA] Key Metrics insufficient for {}. Attempting Income Statement Synthesis...", ticker);
                    return getHistoricalIncomeStatement(ticker, targetDate);
                })
                .onErrorResume(e -> {
                    log.error("[STARK-DATA-ERROR] Failed to fetch fundamentals for {}: {}", ticker, e.getMessage());
                    return Mono.just(objectMapper.createObjectNode());
                });
    }

    public Mono<JsonNode> getHistoricalIncomeStatement(String ticker, LocalDate targetDate) {
        if (fmpApiKey == null || fmpApiKey.isEmpty()) return Mono.just(objectMapper.createObjectNode());

        String stableUrl = String.format(
                "https://financialmodelingprep.com/stable/income-statement?symbol=%s&period=quarter&limit=5&apikey=%s",
                ticker, fmpApiKey);
        String v3Url = String.format(
                "https://financialmodelingprep.com/api/v3/income-statement/%s?period=quarter&limit=5&apikey=%s",
                ticker, fmpApiKey);

        return fetchWithFallback(stableUrl, v3Url)
                .map(node -> findNearestReport(node, targetDate, ticker));
    }

    public Mono<JsonNode> getHistoricalBalanceSheet(String ticker, LocalDate targetDate) {
        if (fmpApiKey == null || fmpApiKey.isEmpty()) return Mono.just(objectMapper.createObjectNode());

        String stableUrl = String.format(
                "https://financialmodelingprep.com/stable/balance-sheet-statement?symbol=%s&period=quarter&limit=5&apikey=%s",
                ticker, fmpApiKey);
        String v3Url = String.format(
                "https://financialmodelingprep.com/api/v3/balance-sheet-statement/%s?period=quarter&limit=5&apikey=%s",
                ticker, fmpApiKey);

        return fetchWithFallback(stableUrl, v3Url)
                .map(node -> findNearestReport(node, targetDate, ticker));
    }

    private JsonNode findNearestReport(JsonNode node, LocalDate targetDate, String ticker) {
        if (!node.isArray() || node.isEmpty()) return objectMapper.createObjectNode();
        List<JsonNode> reports = new ArrayList<>();
        node.forEach(reports::add);
        reports.sort((a, b) -> b.path("date").asText("").compareTo(a.path("date").asText("")));
        for (JsonNode r : reports) {
            String d = r.path("date").asText("");
            if (!d.isEmpty()) {
                try {
                    LocalDate reportDate = LocalDate.parse(d);
                    if (!reportDate.isAfter(targetDate)) {
                        log.info("[INFO] [STARK-DATA] Using Quarterly Data for {} from {}.", ticker, d);
                        return r;
                    }
                } catch (Exception e) {
                    log.warn("[STARK-DATA] Could not parse report date '{}' for {}", d, ticker);
                }
            }
        }
        return objectMapper.createObjectNode();
    }

    public Mono<String> getHistoricalAltData(String ticker, LocalDate targetDate) {
        if (fmpApiKey == null || fmpApiKey.isEmpty()) return Mono.just("ALT-DATA: UNAVAILABLE");
        String url = String.format("https://financialmodelingprep.com/api/v4/institutional-ownership/symbol-ownership-percent?symbol=%s&apikey=%s",
                ticker, fmpApiKey);

        return webClient.get().uri(url).retrieve().bodyToMono(JsonNode.class)
                .map(node -> {
                    if (!node.isArray() || node.isEmpty()) return "ALT-DATA: UNAVAILABLE FOR THIS PERIOD";
                    for (JsonNode entry : node) {
                        String dateStr = entry.path("date").asText("");
                        if (!dateStr.isEmpty()) {
                            try {
                                LocalDate reportDate = LocalDate.parse(dateStr);
                                if (!reportDate.isAfter(targetDate)) {
                                    double pct = entry.path("ownershipPercent").asDouble() * 100;
                                    return String.format("INSTITUTIONAL OWNERSHIP: %.2f%% (As of %s)", pct, dateStr);
                                }
                            } catch (Exception e) {
                                log.warn("[STARK-DATA] Could not parse alt-data date '{}' for {}", dateStr, ticker);
                            }
                        }
                    }
                    return "ALT-DATA: UNAVAILABLE FOR THIS PERIOD";
                })
                .onErrorReturn("ALT-DATA: UNAVAILABLE (API ERROR)");
    }
}
