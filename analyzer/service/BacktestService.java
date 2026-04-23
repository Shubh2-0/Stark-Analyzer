package com.stark.analyzer.service;

import com.stark.analyzer.dto.AiAnalysisResult;
import com.stark.analyzer.dto.BacktestResponse;
import com.stark.analyzer.dto.ChartDataPoint;
import com.stark.analyzer.dto.FundamentalMetrics;
import com.stark.analyzer.dto.StarkContextPayload;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@Service
@RequiredArgsConstructor
@Slf4j
public class BacktestService {

    private final FmpHistoricalService fmpHistoricalService;
    private final GeminiService geminiService;
    private final YahooFinanceService yahooFinanceService;
    private final StarkLogicEngine starkLogicEngine;
    private final StarkRiskManager starkRiskManager;
    private final com.stark.analyzer.repository.BacktestResultRepository backtestResultRepository;
    private final SecEdgarService secEdgarService;
    private final ObjectMapper objectMapper;
    private final YahooPriceService yahooPriceService;
    private final AlphaVantageService alphaVantageService;
    private final StatisticsService statisticsService;
    private final FundamentalsWaterfallService fundamentalsWaterfall;
    private final CompanyProfileService companyProfileService;

    public Mono<Map<String, Object>> getStats() {
        return statisticsService.getBacktestStatistics();
    }

    public Mono<Void> resetStats() {
        log.warn("[CRITICAL] [STARK-SYSTEM] Oracle history wiped by user command.");
        return backtestResultRepository.deleteAll();
    }

    public Mono<BacktestResponse> simulatePastAnalysis(String ticker, LocalDate targetDate, String timeframe) {
        log.info("[STARK-ORACLE] Initiating Time Machine for {} on {}...", ticker, targetDate);

        return recoverPriceWaterfall(ticker, targetDate)
                .<BacktestResponse>flatMap(priceResult -> {
                    double currentPrice = priceResult.price();

                    return Mono.zip(
                            fmpHistoricalService.getHistoricalData(ticker, targetDate),
                            fmpHistoricalService.getHistoricalAltData(ticker, targetDate),
                            fundamentalsWaterfall.getFundamentals(ticker, currentPrice),
                            companyProfileService.getSector(ticker),
                            yahooPriceService.getHistoricalVix(targetDate)
                    ).<BacktestResponse>flatMap(tuple -> {
                        List<ChartDataPoint> finalHistData = tuple.getT1();
                        String altData = tuple.getT2();
                        FundamentalMetrics metrics = tuple.getT3();
                        String resolvedSector = tuple.getT4();
                        double realVix = tuple.getT5();

                        // Mission 4: Detect Degraded Data (Tier 3 or 4 used)
                        boolean isDegraded = metrics.isDegraded();

                        double atrValue = yahooFinanceService.calculateATR(finalHistData);
                        double rsiValue = yahooFinanceService.calculateRSI(finalHistData);
                        Map<String, Double> macdMetrics = yahooFinanceService.calculateMACD(finalHistData);
                        Map<String, String> volMetrics = yahooFinanceService.calculateVolumeMetrics(finalHistData);
                        double bollingerBW = yahooFinanceService.calculateBollingerBandwidth(finalHistData);

                        double macdLine = macdMetrics.getOrDefault("macdLine", 0.0);
                        double macdSignal = macdMetrics.getOrDefault("signalLine", 0.0);
                        double sma50 = yahooFinanceService.calculateSMA(finalHistData, 50);
                        double sma200 = yahooFinanceService.calculateSMA(finalHistData, 200);

                        double volRatio = 1.0;
                        String volDir = "NEUTRAL";
                        try {
                            volRatio = Double.parseDouble(volMetrics.getOrDefault("volRatio", "1.0"));
                            volDir = volMetrics.getOrDefault("volDirection", "NEUTRAL");
                        } catch (Exception e) {}

                        log.info("[STARK-ORACLE] Historical VIX for {} on {}: {}", ticker, targetDate, String.format(java.util.Locale.US, "%.2f", realVix));

                        List<String> preEngineLogs = new ArrayList<>();
                        if (isDegraded) {
                            preEngineLogs.add("[STARK-WATERFALL] API Restricted. Using Synthesized/Survival Metrics.");
                        }

                        double peVal = 0.0;
                        try {
                            String peStr = metrics.getPe();
                            if (peStr != null && !"N/A".equals(peStr)) {
                                peVal = Double.parseDouble(peStr);
                            }
                        } catch (Exception e) {}

                        double sectorRoeBenchmark = 15.0;
                        if ("Consumer Cyclical".equalsIgnoreCase(resolvedSector)) {
                            sectorRoeBenchmark = 12.0;
                        } else if ("Technology".equalsIgnoreCase(resolvedSector)) {
                            sectorRoeBenchmark = 18.0;
                        } else if ("Financial Services".equalsIgnoreCase(resolvedSector)) {
                            sectorRoeBenchmark = 10.0;
                        }

                        StarkContextPayload payload = starkLogicEngine.evaluate(
                                ticker, currentPrice, 0.0, metrics,
                                resolvedSector,
                                volRatio, volDir, atrValue, rsiValue, macdLine, macdSignal, sma50, sma200, 5.0, 0.0, "UNAVAILABLE", true,
                                preEngineLogs, "SPY", 25.0, sectorRoeBenchmark, 0.15, timeframe != null ? timeframe : "MID", 5.0, false, true, bollingerBW
                        );

                        payload.setMacroVix(String.format(java.util.Locale.US, "%.2f", realVix));
                        payload.setDegradedData(isDegraded);
                        payload.getSystemLogs().add("[STARK-ORACLE] Time Machine initialized at T-Zero: " + targetDate);
                        payload.setNews("NEWS: UNAVAILABLE FOR HISTORICAL DATE (Temporal Isolation enforced)");
                        payload.setNetInsiderBalance(altData);
                        payload.setPutCallRatio(altData);
                        payload.setInstitutionalOwnership(altData);

                        final int finalMaxDays = "SHORT".equalsIgnoreCase(timeframe) ? 14 : ("MID".equalsIgnoreCase(timeframe) || "AUTO".equalsIgnoreCase(timeframe) ? 30 : 90);

                        return fmpHistoricalService.getHistoricalCandles(ticker, targetDate.plusDays(1), targetDate.plusDays(finalMaxDays + 15))
                                .<BacktestResponse>flatMap(candles -> {
                                    if (candles.isEmpty()) return Mono.error(new RuntimeException("No future data found for path simulation"));
                                    return geminiService.fetchHistoricalAnalysisMono(payload, targetDate)
                                            .flatMap(aiResult -> runSimulation(ticker, targetDate, currentPrice, timeframe, candles, aiResult, payload, finalMaxDays, finalHistData));
                                });
                    });
                })
                .onErrorResume(e -> {
                    log.warn("[STARK-ORACLE-RESCUE] Rescuing backtest for {}: {}", ticker, e.getMessage());
                    return Mono.just(BacktestResponse.builder().ticker(ticker).targetDate(targetDate.toString()).predictionStatus("DATA_NOT_FOUND").judgeVerdict("El Oráculo no pudo encontrar datos en ninguna bóveda histórica para esta fecha.").bullThesis("DATA_ARCHEOLOGY_FAILED").bearThesis("DATA_ARCHEOLOGY_FAILED").build());
                });
    }

    private Mono<PriceResult> recoverPriceWaterfall(String ticker, LocalDate targetDate) {
        return fmpHistoricalService.getHistoricalPrice(ticker, targetDate)
                .<PriceResult>flatMap(price -> {
                    if (price > 0) {
                        log.info("[STARK-PRICE] Price for {} recovered via FMP.", ticker);
                        return Mono.just(new PriceResult(price, false));
                    }
                    return yahooPriceService.getHistoricalPrice(ticker, targetDate)
                            .<PriceResult>flatMap(yPrice -> {
                                if (yPrice > 0) {
                                    log.info("[STARK-PRICE] Price for {} recovered via Yahoo Finance.", ticker);
                                    return Mono.just(new PriceResult(yPrice, false));
                                }
                                return alphaVantageService.getHistoricalPrice(ticker, targetDate)
                                        .map(aPrice -> {
                                            if (aPrice > 0) {
                                                log.info("[STARK-PRICE] Price for {} recovered via Alpha Vantage.", ticker);
                                            }
                                            return new PriceResult(aPrice, false);
                                        });
                            });
                })
                .flatMap(result -> {
                    if (result.price() == 0) {
                        log.error("[STARK-CRITICAL] No historical price available for {}. Backtest aborted.", ticker);
                        return Mono.error(new RuntimeException("No historical price available across all sources."));
                    }
                    return Mono.just(result);
                });
    }

    private record PriceResult(double price, boolean simulated) {}
    
    private static final double MIN_EXECUTION_SCORE = 7.0;

    private Mono<BacktestResponse> runSimulation(String ticker, LocalDate targetDate, double currentPrice, String timeframe, List<ChartDataPoint> candles, AiAnalysisResult aiResult, StarkContextPayload payload, int finalMaxDays, List<ChartDataPoint> pastHistory) {
        String finalTimeframe = timeframe;
        int simulationLimit = finalMaxDays;
        if ("AUTO".equalsIgnoreCase(timeframe)) {
            finalTimeframe = aiResult.recommendedTimeframe();
            simulationLimit = "SHORT".equalsIgnoreCase(finalTimeframe) ? 10 : 30;
        }

        double entryPrice = currentPrice;
        double stopLevel = payload.getStopLoss();
        double targetLevel = payload.getTargetPrice();
        double t1Level = entryPrice + (Math.abs(targetLevel - entryPrice) * 0.50);
        double decayThreshold = entryPrice + (Math.abs(targetLevel - entryPrice) * 0.15);
        boolean scaledOut = false;
        double t1ProfitPct = 0.0;
        double exitPrice = candles.get(0).getClose();
        String exitReason = "EXPIRED";
        int exitDay = 0;
        int actualLimit = Math.min(simulationLimit, candles.size());
        double peakPrice = entryPrice;
        double finalStarkScore = payload.getOmniScore();
        boolean isHighConviction = (finalStarkScore >= 7.5);
        boolean isInstitutionalAbsorption = payload.isInstitutionalAbsorption();

        // Mission 3: O(1) RSI via Wilder's Incremental Smoothing
        // Seed avgGain/avgLoss from past history (last 14 candles)
        double avgGain = 0.0;
        double avgLoss = 0.0;
        int seedPeriod = 14;
        int seedStart = Math.max(1, pastHistory.size() - seedPeriod);
        for (int i = seedStart; i < pastHistory.size(); i++) {
            double change = pastHistory.get(i).getClose() - pastHistory.get(i - 1).getClose();
            if (change > 0) avgGain += change;
            else avgLoss += Math.abs(change);
        }
        int seedCount = pastHistory.size() - seedStart;
        if (seedCount > 0) { avgGain /= seedCount; avgLoss /= seedCount; }
        double prevClose = pastHistory.isEmpty() ? entryPrice : pastHistory.get(pastHistory.size() - 1).getClose();

        // Pre-compute historical ATR norm for volatility scalar (avg of past ATRs)
        double historicalAtrNorm = yahooFinanceService.calculateATR(pastHistory);

        for (int d = 0; d < actualLimit; d++) {
            ChartDataPoint candle = candles.get(d);
            if (candle.getLow() <= 0 || candle.getClose() <= 0) continue;
            exitDay = d + 1;

            // Mission 3: O(1) Incremental RSI Update (Wilder's Smoothing)
            double change = candle.getClose() - prevClose;
            avgGain = ((avgGain * (seedPeriod - 1)) + Math.max(0, change)) / seedPeriod;
            avgLoss = ((avgLoss * (seedPeriod - 1)) + Math.abs(Math.min(0, change))) / seedPeriod;
            double currentRsi = (avgLoss == 0) ? 100.0 : 100.0 - (100.0 / (1.0 + (avgGain / avgLoss)));
            prevClose = candle.getClose();

            // Current ATR (single candle approximation via atr from payload)
            double currentAtr = payload.getAtr() > 0 ? payload.getAtr() : (candle.getHigh() - candle.getLow());

            if (d == 0 && isHighConviction) {
                log.info("[STARK-TREND] Sovereign Trend Following activated for High Conviction trade (Score: {}). Chandelier Exit active.", finalStarkScore);
            }

            // 1. Peak Tracking & Mission 2: ATR Chandelier Exit
            peakPrice = Math.max(peakPrice, candle.getHigh());
            if (isHighConviction) {
                // Mission 2: ATR-based Chandelier Exit replaces static 20% trailing stop
                double chandelierStop = peakPrice - (currentAtr * 3.0);
                if (stopLevel < chandelierStop) {
                    stopLevel = chandelierStop;
                }
            } else if (finalStarkScore > 7.2) {
                // Standard trailing stop for scores in 7.2-7.5 range
                double trailingStop = peakPrice * 0.80;
                if (stopLevel < trailingStop) stopLevel = trailingStop;
            }

            // 2. Mission 2: Gap-Down Slippage Check (must come BEFORE low check)
            if (candle.getOpen() < stopLevel) {
                exitPrice = candle.getOpen(); // Filled at open, not stop level
                exitReason = "GAP_DOWN_SLIPPAGE";
                log.warn("[STARK-SLIPPAGE] Gap-Down detected for {}. Open: {} gapped below stop: {}. Exiting at open.", ticker, candle.getOpen(), stopLevel);
                break;
            }

            // 3. Mission 2: Sovereign Trend Protection Fix
            // RSI bypass requires BOTH Score > 7.5 AND Institutional Absorption. Sentiment alone is NOT enough.
            boolean rsiBypass = isHighConviction && isInstitutionalAbsorption;
            if (currentRsi > 75.0 && !rsiBypass) {
                exitPrice = candle.getClose();
                exitReason = "RSI_OVERBOUGHT";
                break;
            }

            // 4. Standard Exit Protocols (T1 Partial Scale-Out)
            if (!scaledOut && candle.getHigh() >= t1Level) {
                scaledOut = true;
                t1ProfitPct = ((t1Level - entryPrice) / entryPrice) * 100.0;
                stopLevel = entryPrice; // Move stop to breakeven
            }

            if (candle.getHigh() >= entryPrice * 1.05 && stopLevel < entryPrice) stopLevel = entryPrice;

            // 5. Stop Loss / Trailing Stop Exit (after gap check)
            if (candle.getLow() <= stopLevel || candle.getLow() <= entryPrice * 0.85) {
                exitPrice = Math.min(stopLevel, entryPrice * 0.85);
                exitReason = (stopLevel > entryPrice) ? "TRAILING_STOP" : "STOP_LOSS";
                if ("TRAILING_STOP".equals(exitReason) && isHighConviction) {
                    log.info("[STARK-TREND] Chandelier Stop triggered. High Conviction trade exited.");
                }
                break;
            }

            // 6. Target Ceiling (Bypassed for High Conviction — Chandelier Stop takes over)
            if (!isHighConviction && candle.getHigh() >= targetLevel) {
                exitPrice = targetLevel;
                exitReason = "TARGET_HIT";
                break;
            }

            // 7. Mission 2: TIME_DECAY only for LOW conviction trades (removed for Score > 7.5)
            if (!isHighConviction && exitDay >= 21 && candle.getClose() < decayThreshold) {
                exitPrice = candle.getClose();
                exitReason = "TIME_DECAY";
                break;
            }
            exitPrice = candle.getClose();
        }
        double finalExitProfitPct = ((exitPrice - entryPrice) / entryPrice) * 100.0;
        double totalRoi = scaledOut ? (0.5 * t1ProfitPct) + (0.5 * finalExitProfitPct) : finalExitProfitPct;
        return finalizeBacktestResponse(ticker, targetDate, entryPrice, exitPrice, totalRoi, aiResult, finalTimeframe, payload, exitDay);
    }

    private Mono<BacktestResponse> finalizeBacktestResponse(String ticker, LocalDate targetDate, double currentPrice, double futurePrice, double roi, AiAnalysisResult aiResult, String chosenTimeframe, StarkContextPayload payload, int exitDay) {
        double logicScore = payload.getOmniScore();
        double geminiScore = aiResult.sentimentScore();
        Double futureSentimentScore = aiResult.futureSentimentScore();
        double aiConfidence = aiResult.aiConfidenceScore();
        payload.setAiConfidenceScore(aiConfidence);
        double finalStarkScore;
        
        boolean isBlindMath = payload.getSystemLogs().stream().anyMatch(log -> log.contains("API Restricted") || log.contains("Inference") || log.contains("Virtual Database") || log.contains("Shield"));
        boolean isEdgarSuccess = payload.getSystemLogs().stream().anyMatch(log -> log.contains("STARK-EDGAR"));

        if (aiConfidence < 6.0) {
            finalStarkScore = (logicScore * 0.8) + (geminiScore * 0.2);
            log.info("[STARK-WEIGHTS] Formula applied: LOW_CONFIDENCE_OVERRIDE (Math: 80%, AI: 20%). Score: {}", finalStarkScore);
        } else if (futureSentimentScore != null) {
            double discountFactor = logicScore / 10.0;
            double anchoredFutureScore = futureSentimentScore * discountFactor;
            finalStarkScore = (logicScore * 0.6) + (anchoredFutureScore * 0.4);
            log.info("[STARK-WEIGHTS] Formula applied: ANCHORED_FUTURE (Math: 60%, Anchored AI: 40%). Score: {}", finalStarkScore);
        } else if (geminiScore <= -1.0) {
            finalStarkScore = logicScore;
            log.warn("[STARK-WEIGHTS] Formula applied: AI_OFFLINE (Math: 100%, AI: 0%). Score: {}", finalStarkScore);
        } else if (geminiScore <= 3.0) {
            finalStarkScore = (logicScore * 0.4) + (geminiScore * 0.6);
            log.info("[STARK-WEIGHTS] Formula applied: VETO_CLAUSE (Math: 40%, AI: 60%). Score: {}", finalStarkScore);
        } else if (isEdgarSuccess) {
            finalStarkScore = (logicScore * 0.7) + (geminiScore * 0.3);
            log.info("[STARK-WEIGHTS] Formula applied: STANDARD_INSTITUTIONAL (SEC Data) (Math: 70%, AI: 30%). Score: {}", finalStarkScore);
        } else if (isBlindMath) {
            finalStarkScore = (geminiScore * 0.8) + (logicScore * 0.2);
            log.info("[STARK-WEIGHTS] Formula applied: INFERENCE_MODE (Math: 20%, AI: 80%). Score: {}", finalStarkScore);
        } else {
            finalStarkScore = (logicScore * 0.7) + (geminiScore * 0.3);
            log.info("[STARK-WEIGHTS] Formula applied: STANDARD_INSTITUTIONAL (Math: 70%, AI: 30%). Score: {}", finalStarkScore);
        }

        String executionStatus = (finalStarkScore >= MIN_EXECUTION_SCORE) ? "EXECUTED" : "AVOIDED";
        
        String status = "FAIL";
        if ("AVOIDED".equals(executionStatus)) {
            status = "SMART AVOID";
        } else {
            if (finalStarkScore >= 7.0 && roi > 3.0) status = "BULL SUCCESS";
            else if (finalStarkScore <= 4.0 && roi < -3.0) status = "BEAR SUCCESS";
            else if (finalStarkScore > 4.0 && finalStarkScore < 7.0 && roi >= -5.0 && roi <= 5.0) status = "HOLD SUCCESS";
        }

        if ("EXECUTED".equals(executionStatus) && (status.equals("FAIL") || status.contains("MISMATCH")) && roi > 1.0 && finalStarkScore >= 6.5) {
            status = (roi > 0) ? "BULL SUCCESS (INF)" : "BEAR SUCCESS (INF)";
            log.info("[STARK-ORACLE] Protocol Ghost: Trade recovered as SUCCESS via AI Inference.");
        }
        if (status.equals("FAIL") && roi > 0) {
            status = "ANALYST MISMATCH (WIN)";
            log.warn("[STARK-ORACLE] Analyst Mismatch for {}: ROI was positive ({}) but AI Score ({}) forced a FAIL.", ticker, roi, finalStarkScore);
        }

        // Mission 2 (v98.0): Use real historical VIX from payload for Sigmoid leverage
        double realVixForRisk = 20.0;
        try {
            String vixStr = payload.getMacroVix();
            if (vixStr != null && !vixStr.isBlank() && !"N/A".equals(vixStr)) {
                realVixForRisk = Double.parseDouble(vixStr);
            }
        } catch (Exception ignored) {}
        double dynamicLeverage = starkRiskManager.calculateMacroLeverage(realVixForRisk);
        log.info(String.format(java.util.Locale.US, "[STARK-ORACLE] Real VIX-based Sigmoid Leverage for %s: %.3fx (VIX: %.2f)", ticker, dynamicLeverage, realVixForRisk));

        // Use full 11-parameter signature to pass the real historical VIX (v98.0)
        double posSize = starkRiskManager.calculateOptimalPositionSize(
                payload.getOmniScore(),
                currentPrice,
                payload.getSma200(),
                payload.getRsi(),
                15, 25, 20.0, 15.0, // Historical stats placeholders
                payload.getAtr(), // currentAtr
                payload.getAtr(), // historicalAtrNorm (using same as proxy for backtest T-Zero)
                realVixForRisk    // realVix (Mission 2 Fix)
        );


        BacktestResponse response = BacktestResponse.builder().ticker(ticker).targetDate(targetDate.toString()).historicalPrice(currentPrice).futurePrice(futurePrice).actualRoi(roi).predictionStatus(status).sentimentScore(finalStarkScore).mathScore(logicScore).aiScore(geminiScore).bullThesis(aiResult.bullThesis()).bearThesis(aiResult.bearThesis()).judgeVerdict(aiResult.narrative()).timeframe(chosenTimeframe).exitDay(exitDay).recommendedPositionSize(posSize).executionStatus(executionStatus).build();

        com.stark.analyzer.dto.BacktestResult resultEntity = com.stark.analyzer.dto.BacktestResult.builder().ticker(ticker).targetDate(targetDate.toString()).historicalPrice(currentPrice).futurePrice(futurePrice).actualRoi(roi).predictionStatus(status).sentimentScore(finalStarkScore).timeframe(chosenTimeframe).timestamp(java.time.Instant.now()).recommendedPositionSize(posSize).executionStatus(executionStatus).build();
        
        return backtestResultRepository.save(resultEntity).thenReturn(response);
    }
}
