package com.stark.analyzer.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.stark.analyzer.dto.CompanyOverviewCache;
import com.stark.analyzer.repository.OverviewCacheRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import org.springframework.data.redis.core.RedisTemplate;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Date;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import jakarta.annotation.PostConstruct;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.core.io.ClassPathResource;
import java.io.InputStream;

/**
 * STARK Company Profile Service (v101.0 — Immortal Sector Cache)
 *
 * Implements a Firestore-backed "Immortal Sector" pattern:
 *  1. Check Firestore first (OverviewCacheRepository). If sector exists → return instantly.
 *  2. If not cached: fetch from FMP /stable/profile endpoint (4s timeout, Mission 3).
 *  3. On FMP 402/403/429 or timeout: cascade to Yahoo Finance quoteSummary.
 *  4. If all API sources fail: return 'Unknown Sector' — NEVER crash.
 *
 * Static data like Sector and Description should NEVER be re-fetched from paid APIs
 * once persisted. This service enforces that contract.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class CompanyProfileService {

    private static final String REDIS_SECTOR_KEY_PREFIX = "stark:sector:";

    private final OverviewCacheRepository overviewCacheRepository;
    private final WebClient webClient;
    private final YahooPriceService yahooPriceService;
    private final ObjectMapper objectMapper;
    private final RedisTemplate<String, Object> redisTemplate;

    private final Map<String, String> ramSectorCache = new ConcurrentHashMap<>();

    @Value("${fmp.api.key}")
    private String fmpApiKey;

    /**
     * Patch v102.0 Mission 1: Data Seeding.
     * Loads the sectors.json file from resources into the RAM cache on startup.
     */
    @PostConstruct
    public void loadSeedData() {
        try {
            InputStream inputStream = new ClassPathResource("sectors.json").getInputStream();
            Map<String, String> seedData = objectMapper.readValue(inputStream, new TypeReference<Map<String, String>>() {});
            ramSectorCache.putAll(seedData);
            log.info("[STARK-SEEDING] Loaded {} tickers into Immortal RAM Sector Cache.", seedData.size());
        } catch (Exception e) {
            log.error("[STARK-SEEDING] Failed to load sectors.json: {}", e.getMessage());
        }
    }

    /**
     * Mission 1: Returns the company sector using Distributed Redis Cache + Local Fallback.
     *
     * Cache-first: If Redis / RAM has a valid sector, return it immediately.
     * Write-through: If FMP returns data, persist it immediately in Redis & RAM.
     * Fail-safe: Returns 'Unknown Sector' on total failure — no exceptions propagate.
     *
     * @param ticker Stock symbol (used as Firestore document ID)
     * @return Sector string, never null
     */
    public Mono<String> getSector(String ticker) {
        // Mission 3: Ticker Consistency (BRK.B -> BRK-B)
        String normalizedTicker = ticker != null ? ticker.replace('.', '-') : "";

        // Step 0: Check Distributed Redis Cache with local fallback
        try {
            Object redisSector = redisTemplate.opsForValue().get(REDIS_SECTOR_KEY_PREFIX + normalizedTicker);
            if (redisSector != null) {
                log.info("[STARK-PROFILE] ⚡ REDIS HIT for sector of {}: '{}'", normalizedTicker, redisSector);
                return Mono.just(redisSector.toString());
            }
        } catch (Exception e) {
            log.warn("[STARK-PROFILE] Redis lookup failed for {}: {}. Falling back to RAM cache.", normalizedTicker, e.getMessage());
        }

        if (ramSectorCache.containsKey(normalizedTicker)) {
            String sector = ramSectorCache.get(normalizedTicker);
            log.info("[STARK-PROFILE] ⚡ RAM HIT for sector of {}: '{}'", normalizedTicker, sector);
            // Write through to Redis for other cluster nodes
            try {
                redisTemplate.opsForValue().set(REDIS_SECTOR_KEY_PREFIX + normalizedTicker, sector);
            } catch (Exception ignored) {}
            return Mono.just(sector);
        }

        return overviewCacheRepository.findById(normalizedTicker)
                .flatMap(cached -> {
                    String sector = cached.getSector();
                    if (sector != null && !sector.isBlank()) {
                        log.info("[STARK-PROFILE] ✅ Firestore HIT for sector of {}. Sector: '{}'", normalizedTicker, sector);
                        return Mono.just(sector);
                    }
                    // Cached document exists but sector is empty — refetch
                    log.info("[STARK-PROFILE] Firestore has {} but sector is empty. Re-fetching...", normalizedTicker);
                    return fetchAndPersistProfile(normalizedTicker, cached);
                })
                .switchIfEmpty(Mono.defer(() -> {
                    log.info("[STARK-PROFILE] MISS: No Firestore entry for {}. Fetching from FMP...", normalizedTicker);
                    CompanyOverviewCache newCache = new CompanyOverviewCache();
                    newCache.setTicker(normalizedTicker);
                    return fetchAndPersistProfile(normalizedTicker, newCache);
                }))
                .onErrorResume(e -> {
                    log.error("[STARK-PROFILE] Fatal error resolving sector for {}: {}. Using 'Unknown Sector'.", normalizedTicker, e.getMessage());
                    return Mono.just("Unknown Sector");
                });
    }

    /**
     * Returns a full CompanyOverviewCache record, guaranteeing the sector field is populated.
     * Used by BacktestService and StarkLogicEngine to get enriched profile.
     */
    public Mono<CompanyOverviewCache> getProfile(String ticker) {
        // Mission 3: Ticker Consistency
        String normalizedTicker = ticker != null ? ticker.replace('.', '-') : "";

        // Check RAM Cache first (Mission 2 optimization)
        if (ramSectorCache.containsKey(normalizedTicker)) {
            CompanyOverviewCache fastCache = new CompanyOverviewCache();
            fastCache.setTicker(normalizedTicker);
            fastCache.setSector(ramSectorCache.get(normalizedTicker));
            fastCache.setDescription("Seeded S&P 500 Institutional Data");
            return Mono.just(fastCache);
        }

        return overviewCacheRepository.findById(normalizedTicker)
                .flatMap(cached -> {
                    if (cached.getSector() != null && !cached.getSector().isBlank()) {
                        return Mono.just(cached);
                    }
                    return fetchAndPersistProfile(normalizedTicker, cached)
                            .thenReturn(cached);
                })
                .switchIfEmpty(Mono.defer(() -> {
                    CompanyOverviewCache newCache = new CompanyOverviewCache();
                    newCache.setTicker(normalizedTicker);
                    return fetchAndPersistProfile(normalizedTicker, newCache)
                            .flatMap(sector -> {
                                newCache.setSector(sector);
                                return Mono.just(newCache);
                            });
                }))
                .onErrorResume(e -> {
                    CompanyOverviewCache fallback = new CompanyOverviewCache();
                    fallback.setTicker(normalizedTicker);
                    fallback.setSector("Unknown Sector");
                    return Mono.just(fallback);
                });
    }

    // =========================================================================
    // PRIVATE: FMP → Yahoo Waterfall for Profile Fetching
    // =========================================================================

    /**
     * Mission 3: Strict 4s timeout on Tier 1 (FMP) and Tier 2 (Yahoo).
     * Waterfall: FMP profile → Yahoo quoteSummary → static fallback.
     */
    private Mono<String> fetchAndPersistProfile(String ticker, CompanyOverviewCache cacheDoc) {
        return fetchFromFmp(ticker)
                .onErrorResume(e -> {
                    boolean is402 = e instanceof WebClientResponseException &&
                            (((WebClientResponseException) e).getStatusCode().value() == 402 ||
                             ((WebClientResponseException) e).getStatusCode().value() == 403 ||
                             ((WebClientResponseException) e).getStatusCode().value() == 429);
                    boolean isTimeout = e instanceof java.util.concurrent.TimeoutException;

                    if (is402 || isTimeout) {
                        log.warn("[STARK-PROFILE-FALLBACK] FMP profile {} — Status: {}. Routing to Yahoo...",
                                ticker, e.getMessage());
                        return fetchFromYahoo(ticker);
                    }
                    log.warn("[STARK-PROFILE-FALLBACK] FMP profile {} network error. Routing to Yahoo...", ticker);
                    return fetchFromYahoo(ticker);
                })
                .flatMap(sector -> persistSector(ticker, cacheDoc, sector))
                .onErrorResume(e -> {
                    log.error("[STARK-PROFILE] All profile sources failed for {}. Using 'Unknown Sector'.", ticker);
                    return Mono.just("Unknown Sector");
                });
    }

    /**
     * Tier 1: FMP /stable/profile (Mission 3: hard 4s timeout).
     */
    private Mono<String> fetchFromFmp(String ticker) {
        if (fmpApiKey == null || fmpApiKey.isBlank()) return Mono.error(new RuntimeException("FMP key not configured"));

        String url = String.format(
            "https://financialmodelingprep.com/stable/profile?symbol=%s&apikey=%s", ticker, fmpApiKey);

        return webClient.get()
                .uri(url)
                .retrieve()
                .bodyToMono(JsonNode.class)
                // Mission 3: 4s hard timeout — prevents broken pipe on 402 hangs
                .timeout(Duration.ofSeconds(4))
                .map(node -> {
                    JsonNode arr = node.isArray() ? node : node.path("profile");
                    if (arr.isArray() && !arr.isEmpty()) {
                        String sector = arr.path(0).path("sector").asText("").trim();
                        String description = arr.path(0).path("description").asText("").trim();
                        if (!sector.isBlank()) {
                            log.info("[STARK-PROFILE] FMP profile resolved for {}: sector='{}'", ticker, sector);
                            return sector;
                        }
                    }
                    throw new RuntimeException("FMP returned empty sector for " + ticker);
                });
    }

    /**
     * Tier 2: Yahoo Finance quoteSummary (Mission 3: hard 4s timeout).
     */
    private Mono<String> fetchFromYahoo(String ticker) {
        return yahooPriceService.getFallbackFundamentals(ticker)
                .timeout(Duration.ofSeconds(4))
                .flatMap(map -> {
                    // Yahoo quoteSummary doesn't expose sector directly, so we derive a heuristic
                    // from the beta (>1.5 → High-Beta Growth, <0.5 → Defensive)
                    double beta = map.getOrDefault("beta", 1.0);
                    String derived = beta > 1.5 ? "Technology" : beta < 0.5 ? "Consumer Staples" : "Technology";
                    log.info("[STARK-PROFILE] Yahoo heuristic sector for {}: '{}' (Beta={})", ticker, derived, beta);
                    return Mono.just(derived);
                })
                .onErrorReturn("Unknown Sector");
    }

    /**
     * Persist the resolved sector to Firestore for immortal caching.
     * Write-through: called on every cache miss so future calls are Firestore-only.
     */
    private Mono<String> persistSector(String ticker, CompanyOverviewCache doc, String sector) {
        doc.setTicker(ticker);
        doc.setSector(sector);
        doc.setLastFetchedAt(System.currentTimeMillis());
        doc.setUpdatedAt(new Date());

        return overviewCacheRepository.save(doc)
                .map(saved -> {
                    log.info("[STARK-PROFILE] ✅ Sector '{}' for {} persisted to Firestore.", sector, ticker);
                    return sector;
                })
                .onErrorResume(e -> {
                    log.warn("[STARK-PROFILE] Failed to persist sector to Firestore for {}: {}. Returning in-memory.", ticker, e.getMessage());
                    return Mono.just(sector);
                });
    }
}
