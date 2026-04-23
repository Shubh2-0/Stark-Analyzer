package com.stark.analyzer.service;

import com.stark.analyzer.dto.SectorPriceCache;
import com.stark.analyzer.repository.SectorCacheRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;

@Service
@RequiredArgsConstructor
@Slf4j
public class SectorCacheService {

    private final SectorCacheRepository repository;
    private final NewsService newsService;
    private final YahooFinanceService yahooFinanceService;
    private static final long TTL_HOURS = 24; // Purgado Diario (v7.0)

    // Fallback de ROE por Sector (Promedios Institucionales)
    private static final Map<String, Double> ROE_FALLBACK = Map.ofEntries(
        Map.entry("XLK", 24.5), // Tech
        Map.entry("SMH", 28.0), // Semiconductors
        Map.entry("XLF", 11.8), // Financials
        Map.entry("XLV", 18.5), // Healthcare
        Map.entry("XLE", 22.0), // Energy
        Map.entry("XLY", 16.0), // Consumer Disc
        Map.entry("XLI", 15.5), // Industrials
        Map.entry("XLB", 14.0), // Materials
        Map.entry("XLRE", 9.5),  // Real Estate
        Map.entry("XLU", 10.5), // Utilities
        Map.entry("XLC", 17.5), // Communication
        Map.entry("SPY", 15.0)  // Benchmark General
    );

    public Mono<SectorPriceCache> getSectorMetrics(String benchmarkTicker) {
        log.info("[STARK-CACHE] Verificando métricas institucionales para sector: {}", benchmarkTicker);
        
        return repository.findByTicker(benchmarkTicker)
                .flatMap(cache -> {
                    if (isExpired(cache)) {
                        log.info("[STARK-CACHE] Métricas expiradas para {}. Iniciando Recalibración...", benchmarkTicker);
                        return fetchAndCache(benchmarkTicker);
                    }
                    log.info("[STARK-CACHE] HIT: Usando métricas de Firestore para {}", benchmarkTicker);
                    return Mono.just(cache);
                })
                .switchIfEmpty(Mono.defer(() -> {
                    log.info("[STARK-CACHE] MISS: Consultando API por primera vez para {}", benchmarkTicker);
                    return fetchAndCache(benchmarkTicker);
                }));
    }

    public Mono<Double> getMacroRate() {
        String ticker = "^TNX";
        log.info("[STARK-MACRO] Verificando Costo de Capital (US10Y) en caché...");
        
        return repository.findByTicker(ticker)
                .flatMap(cache -> {
                    if (isExpired(cache)) {
                        log.info("[STARK-MACRO] Tasa US10Y expirada. Recalibrando...");
                        return fetchAndCacheMacro(ticker);
                    }
                    return Mono.just(cache.getPriceChangePercent());
                })
                .switchIfEmpty(Mono.defer(() -> {
                    log.info("[STARK-MACRO] MISS: Consultando Yield por primera vez...");
                    return fetchAndCacheMacro(ticker);
                }));
    }

    private Mono<Double> fetchAndCacheMacro(String ticker) {
        return yahooFinanceService.getBasicFundamentals(ticker)
            .flatMap(rawJson -> {
                try {
                    com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
                    com.fasterxml.jackson.databind.JsonNode rootNode = mapper.readTree(rawJson);
                    com.fasterxml.jackson.databind.JsonNode result = rootNode.path("quoteResponse").path("result").get(0);
                    
                    double yield = 4.0; // Fallback
                    if (result != null && !result.isMissingNode()) {
                        yield = result.path("regularMarketPrice").asDouble(4.0);
                    }
                    
                    log.info("[STARK-MACRO] Tasa detectada: {}%", yield);
                    SectorPriceCache newCache = new SectorPriceCache(ticker, yield, 0.0, 0.0, Instant.now());
                    return repository.save(newCache).map(c -> c.getPriceChangePercent());
                } catch (Exception e) {
                    log.error("[STARK-MACRO-FATAL] Error calibrando US10Y: {}", e.getMessage());
                    return Mono.just(4.0);
                }
            });
    }

    private boolean isExpired(SectorPriceCache cache) {
        return Duration.between(cache.getTimestamp(), Instant.now()).toHours() >= TTL_HOURS;
    }

    private Mono<SectorPriceCache> fetchAndCache(String ticker) {
        log.info("[STARK-SECTOR] Iniciando One-Shot Fetch para Benchmark: {}", ticker);
        
        return Mono.zip(
            newsService.getCurrentPrice(ticker),
            yahooFinanceService.getBasicFundamentals(ticker) // v7/quote para trailingPE de ETFs
        ).flatMap(tuple -> {
            try {
                Map<String, String> priceData = tuple.getT1();
                String rawYahooJson = tuple.getT2();
                
                // 1. Extraer Performance
                String changeRaw = priceData.getOrDefault("change", "0").replace("%", "");
                double change = Double.parseDouble(changeRaw);
                
                // 2. Extraer P/E Promedio del sector
                double avgPe = 18.0; // Default conservador
                double avgRoe = ROE_FALLBACK.getOrDefault(ticker, 15.0);
                
                com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
                com.fasterxml.jackson.databind.JsonNode rootNode = mapper.readTree(rawYahooJson);
                com.fasterxml.jackson.databind.JsonNode result = rootNode.path("quoteResponse").path("result").get(0);
                
                if (result != null && !result.isMissingNode()) {
                    String peStr = result.path("trailingPE").asText();
                    if (!peStr.isEmpty() && !peStr.equals("None")) avgPe = Double.parseDouble(peStr);
                    
                    log.info("[STARK-SECTOR] Benchmark {} calibrado: PE={}, ROE={}", ticker, avgPe, avgRoe);
                }

                SectorPriceCache newCache = new SectorPriceCache(ticker, change, avgPe, avgRoe, Instant.now());
                return repository.save(newCache);
            } catch (Exception e) {
                log.error("[STARK-CACHE] Fallo crítico al calibrar sector {}: {}", ticker, e.getMessage());
                return Mono.just(new SectorPriceCache(ticker, 0.0, 18.0, 15.0, Instant.now()));
            }
        });
    }
}
