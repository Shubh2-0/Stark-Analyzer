package com.stark.analyzer.task;


import com.stark.analyzer.dto.FundamentalMetrics;
import com.stark.analyzer.dto.MarketScan;
import com.stark.analyzer.dto.SectorPriceCache;
import com.stark.analyzer.dto.StarkContextPayload;
import com.stark.analyzer.dto.StarkPerformance;
import com.stark.analyzer.repository.MarketScanRepository;
import com.stark.analyzer.repository.StarkPerformanceRepository;
import com.stark.analyzer.repository.StarkReportRepository;
import com.stark.analyzer.service.*;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * STARK Background Screener (v1.0)
 * Monitorea el mercado de forma autónoma siguiendo las 'Reglas de Oro'.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class MarketScreenerTask {

    private final NewsService newsService;
    private final GeminiService geminiService;
    private final YahooFinanceService yahooFinanceService;
    private final StarkLogicEngine starkLogicEngine;
    private final SectorCacheService sectorCacheService;
    private final SectorBenchmarkMapper benchmarkMapper;
    private final MarketScanRepository marketScanRepository;
    private final StarkReportRepository starkReportRepository;
    private final DiscordAlertService discordAlertService;
    private final AlpacaExecutionService alpacaExecutionService;
    private final StarkRiskManager starkRiskManager;
    private final StarkPerformanceRepository starkPerformanceRepository;
    private final RamExecutionEngine ramExecutionEngine;
    private final FundamentalsWaterfallService fundamentalsWaterfall;
    private final CompanyProfileService companyProfileService;

    @Value("${stark.screener.tickers}")
    private List<String> tickers;

    /**
     * Tarea Programada: 2 AM Cron.
     * También incluye un fixedRate de 30 min para pruebas (ajustable).
     */
    @Scheduled(cron = "0 0 2 * * *")
    public void executeBackgroundScreener() {
        executeScreener(4, "[STARK-SCREENER] Iniciando barrido autónomo del mercado (v1.0)...");
    }

    /**
     * Disparo manual forzado (v1.0)
     */
    public void runForcedScan() {
        executeScreener(4, "[STARK-SCREENER] Iniciando ESCANEO FORZADO de seguridad...");
    }

    private void executeScreener(int delaySeconds, String logPrefix) {
        log.info(logPrefix);
        Flux.fromIterable(tickers != null ? tickers : Collections.emptyList())
            .concatMap(ticker -> analyzeTicker(ticker)
                .delayElement(Duration.ofSeconds(20)) // 'Safety Drip' Rate Limiter (v11.0)
                .onErrorResume(e -> {
                    log.error("[STARK-SCREENER] Error procesando {}: {}", ticker, e.getMessage());
                    return Mono.empty();
                })
            )
            .subscribe();
    }

    private Mono<Void> analyzeTicker(String ticker) {
        return newsService.getCurrentPrice(ticker)
            .onErrorReturn(Map.of("price", "0.0"))
            .flatMap(priceData -> {
                double currentPrice = 0.0;
                try {
                    String priceStr = priceData.getOrDefault("price", "0.0");
                    if (!"N/A".equals(priceStr)) {
                        currentPrice = Double.parseDouble(priceStr);
                    }
                } catch (Exception e) {
                    log.warn("[STARK-SCREENER] Error parseando precio para ROE: {}", e.getMessage());
                }
                
                final double finalPrice = currentPrice;

                return Mono.zip(
                    newsService.getRecentNews(ticker).onErrorReturn("No news available"),
                    fundamentalsWaterfall.getFundamentals(ticker, finalPrice),
                    companyProfileService.getSector(ticker),
                    yahooFinanceService.getHistoricalData(ticker, "6mo").onErrorReturn(List.of()),
                    newsService.getNextEarningsDate(ticker).onErrorReturn("N/A")
                ).flatMap(tuple -> {
                    String news = tuple.getT1();
                    FundamentalMetrics metrics = tuple.getT2();
                    String sector = tuple.getT3();
                    var histData = tuple.getT4();
                    String earningsDate = tuple.getT5();

                    // Mission 4: Detect Degraded Data
                    boolean isDegraded = metrics.isDegraded();

                    String benchmarkTicker = benchmarkMapper.getBenchmarkTicker(sector);

            // 2. Orquestación Consolidada (Macro Radar v10.0)
            return Mono.zip(
                sectorCacheService.getSectorMetrics(benchmarkTicker),
                sectorCacheService.getMacroRate()
            ).flatMap(macroTuple -> {
                SectorPriceCache cache = macroTuple.getT1();
                double macroRate = macroTuple.getT2();

                // 2b. Cálculos Técnicos (Restaurados)
                double atr = yahooFinanceService.calculateATR(histData);
                double rsi = yahooFinanceService.calculateRSI(histData);
                var macd = yahooFinanceService.calculateMACD(histData);
                var vol = yahooFinanceService.calculateVolumeMetrics(histData);

                // 3. Evaluación Inicial (Macro-Aware v92.2)
                boolean isAutonomyMode = priceData.containsKey("shield_trigger");
                double bollingerBW = yahooFinanceService.calculateBollingerBandwidth(histData);
                double sma50 = yahooFinanceService.calculateSMA(histData, 50);
                double sma200 = yahooFinanceService.calculateSMA(histData, 200);

                double evalPrice = 0.0;
                double evalChangePct = 0.0;
                try {
                    evalPrice = Double.parseDouble(priceData.getOrDefault("price", "0.0"));
                    evalChangePct = Double.parseDouble(priceData.getOrDefault("changePercent", "0.0"));
                } catch (Exception e) {}

                double volRatio = 1.0;
                String volDir = "NEUTRAL";
                try {
                    volRatio = Double.parseDouble(vol.getOrDefault("volRatio", "1.0"));
                    volDir = vol.getOrDefault("volDirection", "NEUTRAL");
                } catch (Exception e) {}

                StarkContextPayload payload = starkLogicEngine.evaluate(
                    ticker, evalPrice, evalChangePct, metrics, sector, 
                    volRatio, volDir, atr, rsi,
                    macd.getOrDefault("macdLine", 0.0), 
                    macd.getOrDefault("signalLine", 0.0),
                    sma50,
                    sma200,
                    5.0, cache.getPriceChangePercent(),
                    earningsDate,
                    false, 
                    new java.util.ArrayList<>(),
                    benchmarkTicker,
                    cache.getAveragePE(),
                    cache.getAverageROE(),
                    0.15,
                    "MID",
                    macroRate,
                    isAutonomyMode,
                    false,
                    bollingerBW
                );

                payload.setMacroRate(macroRate);
                payload.setDegradedData(isDegraded);

                // ==========================================================
                // --- THE QUANT FUNNEL (Patch v38.0) ---
                // ==========================================================
                if (payload.getOmniScore() < 6.0) {
                    log.debug("[STARK-FUNNEL] Ticker {} descartado por matemática baja (Score: {}). IA no invocada.", ticker, String.format("%.2f", payload.getOmniScore()));
                    return Mono.empty();
                }

                // --- COGNITIVE MOMENTUM INJECTION ---
                return starkReportRepository.findById(ticker)
                    .defaultIfEmpty(new com.stark.analyzer.dto.StarkReport()) // Handle no previous data gracefully
                    .flatMap(oldReport -> {
                        if (oldReport.getTimestamp() != null && oldReport.getTicker() != null) {
                            // Hydrate Payload with past memory
                            payload.setPreviousSentimentScore(oldReport.getRatingScore());
                            
                            String oldNarrative = oldReport.getReportText();
                            if (oldNarrative != null && oldNarrative.length() > 500) {
                                oldNarrative = oldNarrative.substring(0, 500) + "... [TRUNCATED]";
                            }
                            payload.setPreviousNarrative(oldNarrative);
                            log.info("[STARK-MOMENTUM] Memoria histórica inyectada para {}", ticker);
                        }

                        // 4. Ejecución One-Shot (IA Sentiment + Recalculate)
                        return geminiService.analyzeFinancialData(payload, false, false)
                            .collectList()
                            .flatMap(chunks -> {
                                String fullNarrative = String.join("", chunks);
                                
                                // Final safety check after AI sentiment impact
                                if (payload.getOmniScore() >= 6.0 && payload.getCurrentPrice() > 0) {
                                    MarketScan scan = MarketScan.builder()
                                        .ticker(ticker)
                                        .currentPrice(payload.getCurrentPrice())
                                        .omniScore(payload.getOmniScore())
                                        .confidenceScore(payload.getConfidenceScore())
                                        .healthScore(payload.getHealthScore())
                                        .trendScore(payload.getTrendScore())
                                        .sentimentScore(payload.getSentimentScore())
                                        .verdict(payload.getVerdict())
                                        .reportText(fullNarrative)
                                        .timestamp(Instant.now())
                                        .formattedTimestamp(java.time.LocalDateTime.now().format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm")))
                                        .expireAt(Instant.now().plus(48, ChronoUnit.HOURS))
                                        .build();

                                    return marketScanRepository.save(scan)
                                        .doOnSuccess(s -> {
                                            log.info("[STARK-SCREENER] ¡OPORTUNIDAD DETECTADA! {} | Score: {}", ticker, String.format("%.2f", payload.getOmniScore()));
                                        })
                                        .then(discordAlertService.sendAnomalyAlert(scan, payload.getSentimentMomentum()))
                                        .then(Mono.defer(() -> {
                                            // --- INSTITUTIONAL EXECUTION TRIGGER (Patch v41.0) ---
                                            if (scan.getOmniScore() >= 7.5 && "IMPROVING".equalsIgnoreCase(payload.getSentimentMomentum())) {
                                                log.info("[STARK-EXECUTION] Gatillo institucional activado para {}. OmniScore: {}", ticker, scan.getOmniScore());
                                                
                                                return starkPerformanceRepository.findById("GLOBAL_PERFORMANCE")
                                                    .defaultIfEmpty(StarkPerformance.builder()
                                                        .wonTrades(0).closedTrades(0).sumWinPct(0.0).sumLossPct(0.0).build())
                                                    .flatMap(perf -> {
                                                        double size = starkRiskManager.calculateOptimalPositionSize(
                                                            scan.getOmniScore(),
                                                            payload.getCurrentPrice(),
                                                            payload.getSma200(),
                                                            payload.getRsi(),
                                                            perf.getWonTrades(),
                                                            perf.getClosedTrades(),
                                                            perf.getSumWinPct(),
                                                            perf.getSumLossPct()
                                                        );

                                                        if (size > 0) {
                                                            return alpacaExecutionService.executeFractionalBuy(
                                                                ticker, size, payload.getStopLoss(), payload.getTargetPrice()
                                                            ).doOnSuccess(qty -> {
                                                                if (qty != null && qty > 0) {
                                                                    ramExecutionEngine.registerPosition(ticker, qty, payload.getStopLoss(), payload.getTargetPrice());
                                                                }
                                                            });
                                                        } else {
                                                            log.warn("[STARK-RISK] Sizing result was 0.0 for {}. Execution aborted.", ticker);
                                                            return Mono.empty();
                                                        }
                                                    });
                                            }
                                            return Mono.empty();
                                        }));
                                }
                                return Mono.empty();
                            });
                    });
                });
            });
        }).then();
    }
}
