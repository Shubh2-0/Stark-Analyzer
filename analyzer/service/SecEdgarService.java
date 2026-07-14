package com.stark.analyzer.service;

import com.stark.analyzer.dto.SecDataEntity;
import com.stark.analyzer.repository.SecDataRepository;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.time.LocalDate;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * STARK SEC Edgar Service (v95.0 - Unbreakable Data Pipeline)
 *
 * Mission 2: Temporal Cache Integrity
 *  - Composite cache key: ticker_YEAR_Q# ensures backtest isolation.
 *  - lastUpdatedEpoch (Unix millis) replaces string dates for TTL — no parsing.
 *  - Pure local TTL check: no SEC API call to validate expiry.
 *
 * Mission 3: High-Frequency Bootstrapping
 *  - CIK map loaded ONCE into a ConcurrentHashMap at @PostConstruct startup.
 *  - extractQuarterlyData now extracts longTermDebt, shortTermDebt, operatingCashFlow
 *    for the Engine's D/E and FCF veto logic.
 */
@Service
@Slf4j
public class SecEdgarService {

    private static final String REDIS_CIK_KEY_PREFIX = "stark:cik:";

    private final WebClient webClient;
    private final ObjectMapper objectMapper;
    private final SecDataRepository secDataRepository;
    private final RedisTemplate<String, Object> redisTemplate;

    // Mission 3: In-memory CIK map — loaded once at startup, O(1) lookup thereafter.
    private final ConcurrentHashMap<String, String> cikMap = new ConcurrentHashMap<>();

    public SecEdgarService(WebClient.Builder webClientBuilder, ObjectMapper objectMapper, SecDataRepository secDataRepository, RedisTemplate<String, Object> redisTemplate) {
        this.webClient = webClientBuilder
                .defaultHeader("User-Agent", "StarkAnalyzer admin@starkanalyzer.local")
                .exchangeStrategies(org.springframework.web.reactive.function.client.ExchangeStrategies.builder()
                        .codecs(configurer -> configurer.defaultCodecs().maxInMemorySize(10 * 1024 * 1024))
                        .build())
                .build();
        this.objectMapper = objectMapper;
        this.secDataRepository = secDataRepository;
        this.redisTemplate = redisTemplate;
    }

    /**
     * Mission 3: Download the SEC ticker→CIK mapping ONCE at startup.
     * Stored in Distributed Redis + RAM (ConcurrentHashMap) for O(1) lookups on all subsequent requests.
     */
    @PostConstruct
    public void loadCikMap() {
        log.info("[STARK-EDGAR] Bootstrapping CIK map from SEC...");
        webClient.get()
                .uri("https://www.sec.gov/files/company_tickers.json")
                .retrieve()
                .bodyToMono(String.class)
                .subscribe(jsonStr -> {
                    try {
                        JsonNode node = objectMapper.readTree(jsonStr);
                        Iterator<Map.Entry<String, JsonNode>> fields = node.fields();
                        int count = 0;
                        while (fields.hasNext()) {
                            JsonNode company = fields.next().getValue();
                            String ticker = company.path("ticker").asText("").toUpperCase();
                            String cikRaw = company.path("cik_str").asText("");
                            if (!ticker.isEmpty() && !cikRaw.isEmpty()) {
                                String paddedCik = String.format("%010d", Long.parseLong(cikRaw));
                                cikMap.put(ticker, paddedCik);
                                try {
                                    redisTemplate.opsForValue().set(REDIS_CIK_KEY_PREFIX + ticker, paddedCik);
                                } catch (Exception ignored) {}
                                count++;
                            }
                        }
                        log.info("[STARK-EDGAR] CIK map loaded successfully. {} tickers indexed in Distributed Redis + RAM.", count);
                    } catch (Exception e) {
                        log.error("[STARK-EDGAR-BOOTSTRAP] Failed to parse CIK map: {}", e.getMessage());
                    }
                }, error -> log.error("[STARK-EDGAR-BOOTSTRAP] Network error fetching CIK map: {}", error.getMessage()));
    }

    public Mono<Map<String, Double>> getHistoricalFundamentals(String ticker, LocalDate targetDate) {
        return getHistoricalFundamentals(ticker, targetDate, false);
    }

    public Mono<Map<String, Double>> getHistoricalFundamentals(String ticker, LocalDate targetDate, boolean forceRefresh) {
        // Mission 2: Composite cache key for temporal isolation
        int quarter = (targetDate.getMonthValue() - 1) / 3 + 1;
        String cacheKey = String.format("%s_%d_Q%d", ticker.toUpperCase(), targetDate.getYear(), quarter);

        return secDataRepository.findById(cacheKey)
                .flatMap(entity -> {
                    if (forceRefresh) {
                        log.info("[STARK-VAULT] Force refresh requested for {}. Bypassing cache...", cacheKey);
                        return Mono.empty();
                    }

                    // Mission 2: Pure local TTL — no outbound SEC call for validation
                    if (entity.isStale()) {
                        log.info("[STARK-VAULT] Cache stale for {}. Re-fetching from SEC.", cacheKey);
                        return Mono.empty();
                    }

                    log.info("[STARK-VAULT] Cache HIT for {}. Loading from Firestore.", cacheKey);
                    return Mono.just(buildDataMap(entity));
                })
                .switchIfEmpty(
                        Mono.defer(() -> {
                            log.info("[STARK-VAULT] Cache MISS for {}. Fetching from Federal Servers...", cacheKey);
                            return fetchFromSec(ticker, targetDate, cacheKey);
                        })
                )
                .onErrorResume(e -> {
                    log.error("[STARK-VAULT-ERROR] Vault access failed for {}: {}. Falling back to direct SEC.", ticker, e.getMessage());
                    return fetchFromSec(ticker, targetDate, cacheKey);
                });
    }

    private Mono<Map<String, Double>> fetchFromSec(String ticker, LocalDate targetDate, String cacheKey) {
        // Mission 3: O(1) lookup from Distributed Redis Cache with local RAM fallback
        String uppercaseTicker = ticker.toUpperCase();
        String cik = null;
        try {
            Object redisCik = redisTemplate.opsForValue().get(REDIS_CIK_KEY_PREFIX + uppercaseTicker);
            if (redisCik != null) {
                cik = redisCik.toString();
            }
        } catch (Exception e) {
            log.warn("[STARK-EDGAR] Redis lookup failed for CIK {}: {}. Falling back to RAM map.", uppercaseTicker, e.getMessage());
        }

        if (cik == null) {
            cik = cikMap.get(uppercaseTicker);
        }

        if (cik == null) {
            log.warn("[STARK-EDGAR] CIK not found in Redis/RAM map for {}. CIK map may still be loading.", ticker);
            return Mono.just(Map.of());
        }

        return fetchCompanyFacts(cik)
                .flatMap(facts -> {
                    Map<String, Double> data = extractQuarterlyData(facts, targetDate);
                    return saveToVault(ticker, cik, data, targetDate, cacheKey).thenReturn(data);
                });
    }

    private Mono<SecDataEntity> saveToVault(String ticker, String cik, Map<String, Double> data, LocalDate targetDate, String cacheKey) {
        SecDataEntity entity = SecDataEntity.builder()
                .id(cacheKey)
                .ticker(ticker)
                .cik(cik)
                .netIncome(data.getOrDefault("netIncome", 0.0))
                .equity(data.getOrDefault("equity", 0.0))
                .sharesOutstanding(data.getOrDefault("shares", 0.0))
                .longTermDebt(data.getOrDefault("longTermDebt", 0.0))
                .shortTermDebt(data.getOrDefault("shortTermDebt", 0.0))
                .operatingCashFlow(data.getOrDefault("operatingCashFlow", 0.0))
                .targetDate(targetDate.toString())
                // Mission 2: Store as Unix epoch millis — zero parsing overhead
                .lastUpdatedEpoch(System.currentTimeMillis())
                .build();

        return secDataRepository.save(entity)
                .doOnSuccess(saved -> log.info("[STARK-VAULT] Successfully indexed {} in Firestore.", cacheKey))
                .doOnError(err -> log.error("[STARK-VAULT-ERROR] Failed to save {} to Firestore: {}", cacheKey, err.getMessage()));
    }

    private Mono<JsonNode> fetchCompanyFacts(String cik) {
        String url = String.format("https://data.sec.gov/api/xbrl/companyfacts/CIK%s.json", cik);
        log.info("[STARK-EDGAR] Fetching facts from SEC for CIK {}...", cik);
        return webClient.get().uri(url)
                .exchangeToMono(response -> {
                    if (response.statusCode().is2xxSuccessful()) {
                        return response.bodyToMono(JsonNode.class);
                    } else {
                        return response.createException().flatMap(Mono::error);
                    }
                })
                .doOnError(e -> log.error("[STARK-EDGAR-INTERNAL] Facts fetch failed for CIK {}: {}", cik, e.getMessage()));
    }

    /**
     * Mission 3: Enriched XBRL extraction.
     * Now extracts: netIncome, equity, shares, longTermDebt, shortTermDebt, operatingCashFlow.
     * These power the Engine's D/E ratio and FCF veto logic.
     */
    private Map<String, Double> extractQuarterlyData(JsonNode facts, LocalDate targetDate) {
        JsonNode usGaap = facts.path("facts").path("us-gaap");
        JsonNode dei = facts.path("facts").path("dei");

        double netIncome = findClosestFact(usGaap.path("NetIncomeLoss"), targetDate, "USD");

        double equity = findClosestFact(usGaap.path("StockholdersEquity"), targetDate, "USD");
        if (equity == 0) {
            equity = findClosestFact(usGaap.path("StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"), targetDate, "USD");
        }

        double shares = findClosestFact(dei.path("EntityCommonStockSharesOutstanding"), targetDate, "shares");
        if (shares == 0) {
            shares = findClosestFact(usGaap.path("CommonStockSharesOutstanding"), targetDate, "shares");
        }

        // Mission 3: Long-Term Debt extraction for D/E veto
        double longTermDebt = findClosestFact(usGaap.path("LongTermDebt"), targetDate, "USD");
        if (longTermDebt == 0) {
            longTermDebt = findClosestFact(usGaap.path("LongTermDebtNoncurrent"), targetDate, "USD");
        }

        // Mission 3: Short-Term Debt extraction for total debt calc
        double shortTermDebt = findClosestFact(usGaap.path("ShortTermBorrowings"), targetDate, "USD");
        if (shortTermDebt == 0) {
            shortTermDebt = findClosestFact(usGaap.path("DebtCurrent"), targetDate, "USD");
        }

        // Mission 3: Operating Cash Flow extraction for FCF veto
        double operatingCashFlow = findClosestFact(usGaap.path("NetCashProvidedByUsedInOperatingActivities"), targetDate, "USD");

        log.info("[STARK-EDGAR] Extracted for {}: NetIncome={}, Equity={}, LTD={}, STD={}, OCF={}",
                targetDate, netIncome, equity, longTermDebt, shortTermDebt, operatingCashFlow);

        return Map.of(
                "netIncome", netIncome,
                "equity", equity,
                "shares", shares,
                "longTermDebt", longTermDebt,
                "shortTermDebt", shortTermDebt,
                "operatingCashFlow", operatingCashFlow
        );
    }

    private Map<String, Double> buildDataMap(SecDataEntity entity) {
        return Map.of(
                "netIncome", entity.getNetIncome(),
                "equity", entity.getEquity(),
                "shares", entity.getSharesOutstanding(),
                "longTermDebt", entity.getLongTermDebt(),
                "shortTermDebt", entity.getShortTermDebt(),
                "operatingCashFlow", entity.getOperatingCashFlow()
        );
    }

    private double findClosestFact(JsonNode conceptNode, LocalDate targetDate, String unitName) {
        JsonNode units = conceptNode.path("units").path(unitName);
        if (!units.isArray() || units.isEmpty()) return 0.0;

        double closestValue = 0.0;
        LocalDate closestDate = LocalDate.MIN;

        for (JsonNode entry : units) {
            String endStr = entry.path("end").asText("");
            if (endStr.isEmpty()) continue;
            try {
                LocalDate endDate = LocalDate.parse(endStr);
                if (endDate.isBefore(targetDate) && endDate.isAfter(closestDate)) {
                    closestDate = endDate;
                    closestValue = entry.path("val").asDouble(0.0);
                }
            } catch (Exception e) {
                // Skip malformed date entries silently
            }
        }
        return closestValue;
    }
    /**
     * Patch v103.0 Mission 3: Enforce Tier 3 SEC Synthesis.
     * Synthesizes metrics from the most recent SEC data in Firestore.
     */
    public Mono<Map<String, Double>> getSynthesizedFundamentals(String ticker, double currentPrice) {
        return secDataRepository.findAll()
                .filter(entity -> ticker.equalsIgnoreCase(entity.getTicker()))
                .sort((a, b) -> Long.compare(b.getLastUpdatedEpoch(), a.getLastUpdatedEpoch()))
                .next()
                .map(entity -> {
                    double netIncome = entity.getNetIncome();
                    double shares = entity.getSharesOutstanding();
                    double equity = entity.getEquity();
                    double ltDebt = entity.getLongTermDebt();
                    double stDebt = entity.getShortTermDebt();

                    double eps = (shares > 0) ? netIncome / shares : 0.0;
                    double roe = (equity > 0) ? (netIncome / equity) * 100.0 : 0.0;
                    double dte = (equity > 0) ? (ltDebt + stDebt) / equity : 0.0;
                    double pe = (eps > 0) ? currentPrice / eps : 0.0;

                    log.info("[STARK-SEC-SYNTHESIS] {} | EPS={}, ROE={}%, D/E={}, PE={}", 
                             ticker, eps, String.format("%.2f", roe), String.format("%.2f", dte), String.format("%.2f", pe));
                             
                    return Map.of(
                        "eps", eps,
                        "roe", roe,
                        "dte", dte,
                        "pe", pe,
                        "ocf", entity.getOperatingCashFlow()
                    );
                })
                .switchIfEmpty(Mono.defer(() -> {
                    log.warn("[STARK-SEC-AGGRESSIVE] No synthesized data for {}. Triggering emergency fetch...", ticker);
                    return getHistoricalFundamentals(ticker, LocalDate.now(), true)
                            .flatMap(data -> {
                                // Once saved, we retry the synthesis
                                return secDataRepository.findAll()
                                        .filter(entity -> ticker.equalsIgnoreCase(entity.getTicker()))
                                        .sort((a, b) -> Long.compare(b.getLastUpdatedEpoch(), a.getLastUpdatedEpoch()))
                                        .next()
                                        .map(entity -> {
                                            double netInc = entity.getNetIncome();
                                            double sh = entity.getSharesOutstanding();
                                            double eq = entity.getEquity();
                                            double eps = (sh > 0) ? netInc / sh : 0.0;
                                            double pe = (eps > 0) ? currentPrice / eps : 0.0;
                                            return Map.of(
                                                "eps", eps,
                                                "roe", (eq > 0) ? (netInc / eq) * 100.0 : 0.0,
                                                "dte", (eq > 0) ? (entity.getLongTermDebt() + entity.getShortTermDebt()) / eq : 0.0,
                                                "pe", pe,
                                                "ocf", entity.getOperatingCashFlow()
                                            );
                                        });
                            });
                }));
    }
}
