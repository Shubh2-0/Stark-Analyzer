package com.stark.analyzer.service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.stark.analyzer.dto.BacktestReport;
import com.stark.analyzer.dto.BacktestTrade;
import com.stark.analyzer.dto.ChartDataPoint;
import com.stark.analyzer.dto.CompanyOverviewCache;
import com.stark.analyzer.dto.FundamentalMetrics;
import com.stark.analyzer.dto.StarkContextPayload;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.io.File;
import java.util.*;

@Service
@Slf4j
@RequiredArgsConstructor
public class StarkBacktester {

    private final StarkLogicEngine starkLogicEngine;
    private final YahooFinanceService yahooFinanceService;
    private final ObjectMapper objectMapper;

    private static final String DATA_DIR = "backend/src/main/resources/historical_data";

    public BacktestReport runSimulation(String ticker, double initialCapital, double positionSizePct) {
        log.info("[STARK-BACKTESTER] Iniciando simulación para {} con capital inicial de ${}", ticker, initialCapital);

        // 1. Cargar datos locales
        List<ChartDataPoint> dataPoints = loadLocalData(ticker);
        if (dataPoints.isEmpty() || dataPoints.size() < 200) {
            log.warn("[STARK-BACKTESTER] Datos insuficientes para {}. Abortando.", ticker);
            return BacktestReport.builder().ticker(ticker).trades(new ArrayList<>()).build();
        }

        // 1.1 Cargar datos del Benchmark (Market Gravity) [Patch v35.0]
        String benchmarkTicker = "SPY";
        List<ChartDataPoint> benchmarkData = loadLocalData(benchmarkTicker);
        Map<String, Double> benchmarkChanges = new HashMap<>();
        if (!benchmarkData.isEmpty()) {
            for (int j = 1; j < benchmarkData.size(); j++) {
                ChartDataPoint bToday = benchmarkData.get(j);
                ChartDataPoint bPrev = benchmarkData.get(j - 1);
                double bChange = ((bToday.getClose() - bPrev.getClose()) / bPrev.getClose()) * 100.0;
                benchmarkChanges.put(formatDate(bToday.getTime()), bChange);
            }
            log.info("[STARK-BENCHMARK] Map de gravedad construido: {} días cargados de {}.", benchmarkChanges.size(), benchmarkTicker);
        } else {
            log.warn("[STARK-BENCHMARK] No se encontraron datos del benchmark ({}). La divergencia CAPM será 0.0.", benchmarkTicker);
        }

        double maxScore = 0.0;

        // --- QUANT PROTOCOL (Patch v21.0) ---
        double currentCapital = initialCapital;
        double peakCapital = initialCapital;
        double maxDrawdown = 0.0;
        List<BacktestTrade> trades = new ArrayList<>();
        BacktestTrade activeTrade = null;
        
        int closedTrades = 0, wonTrades = 0, lostTrades = 0;
        double sumWinPct = 0.0, sumLossPct = 0.0;

        // --- FUNDAMENTAL LAKE (Patch v18.0) ---
        CompanyOverviewCache overview = loadLocalFundamentals(ticker);

        // 3. Bucle de simulación (Comenzar después del buffer para SMA200)
        for (int i = 200; i < dataPoints.size(); i++) {
            ChartDataPoint today = dataPoints.get(i);
            List<ChartDataPoint> history = dataPoints.subList(0, i + 1);

            // Gestionar trade activo (Exit Logic)
            if (activeTrade != null) {
                boolean closedThisBar = false;
                double distanceToTarget = activeTrade.getTargetLevel() - activeTrade.getEntryPrice();

                // 0. TARGET 1 SCALE OUT (Patch v25.0) - Bayesian ATR Logic
                double t1Level = activeTrade.getEntryPrice() + (distanceToTarget * 0.50);
                if (!activeTrade.isScaledOut() && today.getHigh() >= t1Level) {
                    double exitPrice = t1Level;
                    double soldShares = activeTrade.getShares() * 0.5;
                    currentCapital += (soldShares * exitPrice);
                    
                    activeTrade.setShares(activeTrade.getShares() - soldShares);
                    activeTrade.setScaledOut(true);
                    activeTrade.setT1ProfitPct(((exitPrice - activeTrade.getEntryPrice()) / activeTrade.getEntryPrice()) * 100.0);
                    activeTrade.setStopLevel(activeTrade.getEntryPrice()); // Runner moves to Break-Even
                    
                    log.info("[STARK-SCALE] Target 1 hit for {}. 50% position secured at +50% of target distance. Runner risk removed.", ticker);
                }

                // 1. TIME DECAY (Patch v25.0) - Capital Recycling
                int daysOpen = i - activeTrade.getEntryIndex();
                double decayThreshold = activeTrade.getEntryPrice() + (distanceToTarget * 0.15);
                if (daysOpen >= 21 && today.getClose() < decayThreshold) {
                    closeTrade(activeTrade, today, today.getClose(), "TIME_DECAY");
                    log.info("[STARK-TIME] Trade stagnant for 21 days for {}. Below 15% target distance threshold. Capital freed at ${}.", ticker, activeTrade.getExitPrice());
                    closedThisBar = true;
                }
                // 2. BREAK-EVEN SHIELD (Patch v20.0)
                else if (today.getHigh() >= activeTrade.getEntryPrice() * 1.05 && activeTrade.getStopLevel() < activeTrade.getEntryPrice()) {
                    activeTrade.setStopLevel(activeTrade.getEntryPrice());
                    log.info("[STARK-SHIELD] Break-even secured for {}. Risk eliminated (Price hit +5% gain).", ticker);
                }

                // 3. HARD STOP 15% (Protocolo 'Airbag' v19.0)
                if (!closedThisBar && today.getLow() <= activeTrade.getEntryPrice() * 0.85) {
                    closeTrade(activeTrade, today, activeTrade.getEntryPrice() * 0.85, "HARD_STOP_15");
                    closedThisBar = true;
                } else if (!closedThisBar && today.getHigh() >= activeTrade.getTargetLevel()) {
                    closeTrade(activeTrade, today, activeTrade.getTargetLevel(), "TARGET_HIT");
                    closedThisBar = true;
                } else if (!closedThisBar && today.getLow() <= activeTrade.getStopLevel()) {
                    closeTrade(activeTrade, today, activeTrade.getStopLevel(), "STOP_LOSS");
                    closedThisBar = true;
                }

                if (closedThisBar) {
                    double monetaryProfit = activeTrade.getShares() * (activeTrade.getExitPrice() - activeTrade.getEntryPrice());
                    currentCapital += monetaryProfit;
                    trades.add(activeTrade);

                    // Update Kelly Performance Stats
                    closedTrades++;
                    if (activeTrade.getProfitPct() > 0) {
                        wonTrades++;
                        sumWinPct += activeTrade.getProfitPct();
                    } else {
                        lostTrades++;
                        sumLossPct += Math.abs(activeTrade.getProfitPct());
                    }

                    activeTrade = null;
                }
            }

            // Recuperar gravedad del mercado para esta fecha (Patch v35.0)
            String currentDate = formatDate(today.getTime());
            double currentBenchmarkChange = benchmarkChanges.getOrDefault(currentDate, 0.0);
            if (!benchmarkChanges.containsKey(currentDate)) {
                // Log warning solo ocasionalmente para no saturar
                if (i % 50 == 0) log.warn("[STARK-BENCHMARK] Datos faltantes para {}. Usando 0.0%", currentDate);
            }

            // Evaluar entrada siempre para tracking de maxScore
            StarkContextPayload evaluation = evaluateHistoricalPoint(ticker, history, overview, currentBenchmarkChange);
            if (evaluation != null) {
                maxScore = Math.max(maxScore, evaluation.getOmniScore());
            }

            // Evaluar entrada si no hay posición
            if (activeTrade == null && evaluation != null && evaluation.getOmniScore() >= 6.0) {
                // BAYESIAN KELLY SIZING (Patch v25.0) - Institutional Quant Guardrails
                double dynamicPositionPct = 0.08; // Base risk for first trade
                
                double priorWinRate = 0.50;
                double priorRR = 1.5;
                double priorWeight = 15.0;

                double w = (wonTrades + (priorWinRate * priorWeight)) / (closedTrades + priorWeight);
                
                double avgWin = wonTrades > 0 ? sumWinPct / wonTrades : 0.0;
                double avgLoss = lostTrades > 0 ? sumLossPct / lostTrades : 0.01;
                double rawR = (lostTrades == 0 || avgLoss == 0) ? priorRR : avgWin / avgLoss;
                
                // Bayesian Shrinkage for Risk/Reward Ratio
                double r = ((rawR * closedTrades) + (priorRR * priorWeight)) / (closedTrades + priorWeight);
                
                double kellyPct = w - ((1 - w) / r);

                if (kellyPct <= 0) {
                    log.info(String.format(java.util.Locale.US, "[STARK-KELLY] Entry skipped for %s. Negative Bayesian Kelly (%.4f).", ticker, kellyPct));
                    continue; 
                }

                // Apply Half-Kelly (0.50 multiplier) and strict caps
                dynamicPositionPct = kellyPct * 0.50;
                dynamicPositionPct = Math.min(0.15, Math.max(0.02, dynamicPositionPct)); 
                
                log.info(String.format(java.util.Locale.US, "[STARK-BAYES] W: %.2f | R: %.2f | Kelly: %.2f | Size: %.2f%%", w, r, kellyPct, dynamicPositionPct * 100));

                // ==========================================================
                // --- DYNAMIC LEVERAGE PROTOCOL (Patch v34.0) ---
                // ==========================================================
                double baseLeverage = 1.0;
                double maxLeverage = 2.5;
                double dynamicLeverage = 1.0;

                // 1. Continuous Asymmetric Leverage (No Cliff Effects)
                // Scale leverage smoothly: Score 6.0 = 1.0x | Score 10.0 = 2.5x
                double scoreConviction = Math.max(0.0, evaluation.getOmniScore() - 6.0) / 4.0; 
                dynamicLeverage = baseLeverage + (scoreConviction * (maxLeverage - baseLeverage));

                // 2. Regime Filter (No margin in Bear Markets)
                double currentPrice = evaluation.getCurrentPrice();
                double sma200 = evaluation.getSma200();
                if (sma200 > 0 && currentPrice < sma200) {
                    dynamicLeverage = 1.0; 
                    log.info("[STARK-MARGIN] Bearish Regime detected for {}. Leverage revoked.", ticker);
                }

                // 3. Volatility/Panic Override (RSI Extreme)
                if (evaluation.getRsi() > 75.0 || evaluation.getRsi() < 30.0) {
                    dynamicLeverage = 1.0; 
                    log.info("[STARK-MARGIN] RSI Extreme (Panic/Overbought) for {}. Leverage revoked.", ticker);
                }

                // 4. Apply Leverage to Kelly
                double leveragedPositionPct = dynamicPositionPct * dynamicLeverage;

                // 5. Absolute Institutional Cap (Max 30% of total portfolio per trade)
                double finalPositionSizePct = Math.min(0.30, leveragedPositionPct); 

                if (dynamicLeverage > 1.0) {
                    log.info(String.format(java.util.Locale.US, "[STARK-MARGIN] Asymmetric Leverage applied: %.2fx. Final Size: %.2f%%", dynamicLeverage, finalPositionSizePct * 100));
                }

                // SECONDARY REGIME CHECK (Patch v20.0 - Maintaining Defense Layer)
                List<Double> closes = history.stream().map(ChartDataPoint::getClose).toList();
                if (closes.size() >= 200) {
                    double sma200Calc = yahooFinanceService.calculateSMAForDoubles(closes, 200);
                    if (today.getClose() < sma200Calc) {
                        finalPositionSizePct = finalPositionSizePct / 2.0;
                        log.info("[STARK-RISK] Secondary Bearish Defense triggered for {}. Position halved to {}%.", ticker, (finalPositionSizePct * 100));
                    }
                }

                double investedAmount = currentCapital * finalPositionSizePct;
                double sharesToBuy = investedAmount / today.getClose();

                activeTrade = BacktestTrade.builder()
                        .ticker(ticker)
                        .entryDate(formatDate(today.getTime()))
                        .entryPrice(today.getClose())
                        .entryScore(evaluation.getOmniScore())
                        .targetLevel(evaluation.getTargetPrice())
                        .stopLevel(evaluation.getStopLoss())
                        .shares(sharesToBuy)
                        .entryIndex(i)
                        .build();
                log.info("[STARK-BACKTESTER] Entrada detectada en {}: Price={}, Score={}, Target={}, Shares={}", 
                         activeTrade.getEntryDate(), activeTrade.getEntryPrice(), activeTrade.getEntryScore(), activeTrade.getTargetLevel(), activeTrade.getShares());
            }

            // Tracking de Drawdown
            peakCapital = Math.max(peakCapital, currentCapital);
            double currentDrawdown = (peakCapital - currentCapital) / peakCapital;
            maxDrawdown = Math.max(maxDrawdown, currentDrawdown);
        }

        log.info("[STARK-BACKTEST] Max OmniScore reached during simulation: {}", maxScore);

        // Cerrar trade pendiente al final de los datos
        if (activeTrade != null) {
            ChartDataPoint lastDay = dataPoints.get(dataPoints.size() - 1);
            closeTrade(activeTrade, lastDay, lastDay.getClose(), "END_OF_DATA");
            double monetaryProfit = activeTrade.getShares() * (activeTrade.getExitPrice() - activeTrade.getEntryPrice());
            currentCapital += monetaryProfit;
            trades.add(activeTrade);
        }

        // 4. Generar reporte
        return calculateFinalReport(ticker, initialCapital, currentCapital, maxDrawdown, trades);
    }

    private StarkContextPayload evaluateHistoricalPoint(String ticker, List<ChartDataPoint> history, CompanyOverviewCache overview, double actualBenchmarkChange) {
        try {
            ChartDataPoint today = history.get(history.size() - 1);
            ChartDataPoint yesterday = history.size() > 1 ? history.get(history.size() - 2) : today;
            double changePct = ((today.getClose() - yesterday.getClose()) / yesterday.getClose()) * 100.0;

            Map<String, String> priceData = Map.of(
                "price", String.valueOf(today.getClose()), 
                "changePercent", String.format(java.util.Locale.US, "%.2f", changePct)
            );

            Map<String, String> volMetrics = yahooFinanceService.calculateVolumeMetrics(history);
            double atr = yahooFinanceService.calculateATR(history);
            double rsi = yahooFinanceService.calculateRSI(history);
            Map<String, Double> macd = yahooFinanceService.calculateMACD(history);
            double bollingerBW = yahooFinanceService.calculateBollingerBandwidth(history);
            double sma50 = yahooFinanceService.calculateSMA(history, 50);
            double sma200 = yahooFinanceService.calculateSMA(history, 200);

            // Debug Log Pre-flight (Real Data Check)
            double currentPriceVal = 0.0;
            double priceChangePctVal = 0.0;
            try {
                currentPriceVal = Double.parseDouble(priceData.getOrDefault("price", "0.0"));
                priceChangePctVal = Double.parseDouble(priceData.getOrDefault("changePercent", "0.0"));
            } catch (Exception e) {}

            FundamentalMetrics metrics = new FundamentalMetrics();
            try {
                metrics = objectMapper.readValue(overview.getOverviewData(), FundamentalMetrics.class);
                if (metrics.getBeta() <= 0.0) metrics.setBeta(1.0);
            } catch (Exception e) {}

            double volRatioVal = 1.0;
            String volDirVal = "NEUTRAL";
            try {
                volRatioVal = Double.parseDouble(volMetrics.getOrDefault("volRatio", "1.0"));
                volDirVal = volMetrics.getOrDefault("volDirection", "NEUTRAL");
            } catch (Exception e) {}

            StarkContextPayload evaluation = starkLogicEngine.evaluate(
                    ticker,
                    currentPriceVal,
                    priceChangePctVal,
                    metrics,
                    overview.getSector() != null ? overview.getSector() : "Unknown",
                    volRatioVal,
                    volDirVal,
                    atr,
                    rsi,
                    macd.getOrDefault("macdLine", 0.0),
                    macd.getOrDefault("macdSignal", 0.0),
                    sma50,
                    sma200,
                    5.0, 
                    actualBenchmarkChange,
                    "N/A",
                    false,
                    new ArrayList<>(),
                    "SPY",
                    25.0, 
                    15.0, 
                    0.15,
                    "MID",
                    5.0,
                    false,
                    true,
                    bollingerBW
            );

            // --- COGNITIVE FUSION (Patch v24.0) ---
            // Trigger the fusion recalculation to apply simulated AI sentiment to the OmniScore
            if (evaluation != null) {
                starkLogicEngine.recalculateWithSentiment(evaluation, evaluation.getSentimentScore(), null, 5.0);
            }

            return evaluation;
        } catch (Exception e) {
            return null;
        }
    }

    private void closeTrade(BacktestTrade trade, ChartDataPoint exitPoint, double exitPrice, String reason) {
        trade.setExitDate(formatDate(exitPoint.getTime()));
        trade.setExitPrice(exitPrice);
        trade.setExitReason(reason);
        
        double finalExitPct = ((exitPrice - trade.getEntryPrice()) / trade.getEntryPrice()) * 100.0;
        
        if (trade.isScaledOut()) {
            // Weighted PnL: (50% * Target1) + (50% * FinalExit)
            trade.setProfitPct((0.5 * trade.getT1ProfitPct()) + (0.5 * finalExitPct));
        } else {
            trade.setProfitPct(finalExitPct);
        }
    }

    private BacktestReport calculateFinalReport(String ticker, double initial, double finalCap, double maxDD, List<BacktestTrade> trades) {
        long wins = trades.stream().filter(t -> t.getProfitPct() > 0).count();
        double winRate = trades.isEmpty() ? 0.0 : (double) wins / trades.size() * 100.0;

        return BacktestReport.builder()
                .ticker(ticker)
                .initialCapital(initial)
                .finalCapital(finalCap)
                .totalReturnPct(((finalCap - initial) / initial) * 100.0)
                .winRatePct(winRate)
                .maxDrawdownPct(maxDD * 100.0)
                .totalTrades(trades.size())
                .trades(trades)
                .build();
    }

    private List<ChartDataPoint> loadLocalData(String ticker) {
        try {
            // Buscamos archivos que empiecen con el ticker
            File dir = new File(DATA_DIR);
            File[] matches = dir.listFiles((d, name) -> name.startsWith(ticker + "_") && name.endsWith(".json"));
            
            if (matches == null || matches.length == 0) return new ArrayList<>();
            
            // Tomamos el primero que coincida (por simplificación)
            List<ChartDataPoint> result = objectMapper.readValue(matches[0], new TypeReference<List<ChartDataPoint>>() {});
            log.info("[STARK-BACKTESTER] Cargados {} puntos de datos desde {}", result.size(), matches[0].getName());
            return result;
        } catch (Exception e) {
            log.error("[STARK-BACKTESTER] Error cargando datos para {}: {}", ticker, e.getMessage());
            return new ArrayList<>();
        }
    }

    private String formatDate(long unixSeconds) {
        return java.time.Instant.ofEpochSecond(unixSeconds)
                .atZone(java.time.ZoneId.systemDefault())
                .toLocalDate().toString();
    }

    private CompanyOverviewCache loadLocalFundamentals(String ticker) {
        CompanyOverviewCache cache = new CompanyOverviewCache();
        cache.setSector("Technology"); // Default fallback

        try {
            File fundFile = new File(DATA_DIR, ticker + "_fundamentals.json");
            if (fundFile.exists()) {
                FundamentalMetrics metrics = objectMapper.readValue(fundFile, FundamentalMetrics.class);
                // Convert back to JSON string for the LogicEngine to parse internally
                String jsonData = objectMapper.writeValueAsString(metrics);
                cache.setOverviewData(jsonData);
                log.info("[STARK-BACKTESTER] [V18.0] Real fundamentals loaded from data lake for {}", ticker);
            } else {
                log.warn("[STARK-BACKTESTER] No fundamentals found for {}. Using generic rescue fallback.", ticker);
                cache.setOverviewData("{\"PriceToBookRatio\": \"2.5\", \"PERatio\": \"25\", \"ProfitMargin\": \"0.15\", \"ReturnOnEquityTTM\": 20.0, \"DebtToEquity\": \"0.5\", \"Beta\": \"1.1\"}");
            }
        } catch (Exception e) {
            log.error("[STARK-BACKTESTER] Data Lake failure for {}: {}", ticker, e.getMessage());
            cache.setOverviewData("{}");
        }
        return cache;
    }
}
