package com.stark.analyzer.service;

import com.stark.analyzer.dto.FundamentalMetrics;
import com.stark.analyzer.dto.StarkContextPayload;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * STARK Quantitative Logic Engine (v97.0 - Innovation Alpha Patch)
 * Institutional performance with SPDO Hidden Buy signal injection.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class StarkLogicEngine {

    public static final double MISSING_DATA_SENTINEL = -9999.0;
    private final ObjectMapper objectMapper;
    private final StarkAlphaService starkAlphaService;

    public ObjectMapper getObjectMapper() {
        return objectMapper;
    }

    public StarkContextPayload evaluate(
            String ticker,
            double currentPrice,
            double priceChangePct,
            FundamentalMetrics metrics,
            String currentSector,
            double volRatio,
            String volDirection,
            double atr,
            double rsi,
            double macdLine,
            double macdSignal,
            double sma50,
            double sma200,
            double aiSentimentScore,
            double benchmarkChange,
            String nextEarningsDate,
            boolean isManualRequest,
            List<String> preEngineLogs,
            String benchmarkTicker,
            double sectorPE,
            double sectorROE,
            double sectorMargin,
            String timeframe,
            double macroRate,
            boolean isAutonomyMode,
            boolean isBacktestMode,
            double bollingerBandwidth) {

        List<String> systemLogs = new ArrayList<>(preEngineLogs != null ? preEngineLogs : new ArrayList<>());
        long startTime = System.currentTimeMillis();

        addLog(systemLogs, "[STARK-INIT] Starting Momentum-Anchored Evaluation for " + ticker);
        if (metrics != null && metrics.isDegraded()) {
            addLog(systemLogs, "[STARK-WATERFALL] Using SEC-Synthesized or Fallback metrics for " + ticker);
        }
        double peRaw = metrics != null ? parsePE(metrics.getPe()) : MISSING_DATA_SENTINEL;
        double roeRaw = metrics != null ? metrics.getRoe() : 0.0;
        double dteRaw = metrics != null ? metrics.getDebtToEquity() : 0.0;
        double fcfRaw = metrics != null ? metrics.getFreeCashFlow() : 0.0;
        double divYieldRaw = metrics != null ? metrics.getDividendYield() : 0.0;
        double opMarginRaw = metrics != null ? metrics.getOperatingMargin() : 0.0;
        double betaRaw = metrics != null ? metrics.getBeta() : 1.0;
        boolean fundamentalDataMissing = (metrics == null); // true = API starvation, not real FCF loss

        // 2. FUNDAMENTAL SCORE (Health)
        double fundamentalScore = 5.0;

        if (peRaw != MISSING_DATA_SENTINEL) {
            if (peRaw < sectorPE * 0.7) fundamentalScore += 2.0;
            else if (peRaw < sectorPE * 0.9) fundamentalScore += 1.0;
            else if (peRaw > sectorPE * 1.5) fundamentalScore -= 1.5;
        }

        if (roeRaw > 20.0) fundamentalScore += 1.5;
        if (roeRaw > sectorROE) fundamentalScore += 0.5;
        if (opMarginRaw > sectorMargin) fundamentalScore += 1.0;

        // ---------------------------------------------------------------
        // PATCH v101.0 Mission 3: CAPITULATION SHIELD
        // FCF Penalization is BYPASSED when RSI + volRatio scream a panic bottom.
        // Rationale: API 402/403/429 failures cause fcfRaw = 0.0 by default.
        // Halving the score due to a NETWORK FAILURE during a generational bottom
        // would be a catastrophic false VETO. Detect capitulation BEFORE penalizing.
        // ---------------------------------------------------------------
        boolean isCapitulationMode = false;
        if (rsi < 25.0 && volRatio > 2.0) {
            if (fundamentalDataMissing) {
                // Data starvation during panic — use neutral baseline, skip ALL penalties.
                fundamentalScore = 5.0;
                isCapitulationMode = true;
                addLog(systemLogs, String.format(Locale.US,
                        "[STARK-CAPITULATION] Blood in the Streets + DATA BLINDNESS! RSI=%.1f, VolRatio=%.2fx. " +
                        "API failure CANNOT veto a Generational Bottom. Neutral baseline FundScore=5.0 activated.",
                        rsi, volRatio));
            } else if (fcfRaw > 0.0) {
                // Classic Capitulation: data confirmed AND FCF is positive.
                fundamentalScore = Math.min(10.0, fundamentalScore + 2.5);
                isCapitulationMode = true;
                addLog(systemLogs, String.format(Locale.US,
                        "[STARK-CAPITULATION] Blood in the Streets detected! RSI=%.1f, VolRatio=%.2fx, FCF>0. " +
                        "Falling Knife penalty OVERRIDDEN. Conviction Bonus +2.5 injected. FundScore=%.2f",
                        rsi, volRatio, fundamentalScore));
            }
            // If FCF is genuinely negative (not a data gap): no bypass — falling knife risk remains.
        }

        // Mission 1: Cash Flow Blindspot (FCF Penalization) — SKIPPED during Capitulation Mode
        if (!isCapitulationMode) {
            if (fcfRaw <= 0.0) {
                fundamentalScore *= 0.5;
                addLog(systemLogs, "[CRITICAL DATA WARNING] Negative or Missing FCF. Health halved.");
            }
        }

        // Mission 1: Cash Cow Exemption (D/E vs ROE)
        if (dteRaw > 3.0 && roeRaw < 30.0) {
            fundamentalScore *= 0.8;
            addLog(systemLogs, "[STARK-RISK] High D/E penalty applied (ROE < 30%).");
        } else if (dteRaw > 3.0) {
            addLog(systemLogs, "[STARK-RISK] High D/E detected but ROE is massive (>= 30%). Penalty bypassed.");
        }

        // Mission 4 (v97.0 Part 2): Ecosystem Sympathy Bonus
        // Checks if this ticker is a known supplier in a high-correlation ecosystem.
        // O(1) Pearson cache lookup + Bear's Veto (margin survival check).
        String leaderTicker = starkAlphaService.resolveLeader(ticker);
        if (leaderTicker != null) {
            double ecosystemBonus = starkAlphaService.getEcosystemBonus(
                    leaderTicker, ticker, opMarginRaw, sectorMargin);
            if (ecosystemBonus > 0.0) {
                fundamentalScore = Math.min(10.0, fundamentalScore + ecosystemBonus);
                addLog(systemLogs, String.format(Locale.US,
                        "[STARK-ECOSYSTEM] Sympathy Play detected with leader %s. Alpha Bonus injected: +%.4f",
                        leaderTicker, ecosystemBonus));
            }
        }

        // 3. TECHNICAL SCORE (Trend & Momentum)
        // A. Continuous Momentum (Distance to SMA)
        double distSma200 = (sma200 > 0) ? (currentPrice - sma200) / sma200 : 0;
        double distSma50 = (sma50 > 0) ? (currentPrice - sma50) / sma50 : 0;
        double momentumVal = 5.0 + Math.min(2.5, distSma200 * 25.0) + Math.min(2.5, distSma50 * 25.0);
        momentumVal = Math.max(0.0, Math.min(10.0, momentumVal));

        // B. Regime-Filtered RSI
        double rsiVal = 5.0;
        if (sma200 > 0 && currentPrice > sma200) {
            rsiVal = 10.0 - ((rsi - 20.0) / 6.0); // Bullish Regime: Buy dips (high score for low RSI)
        } else {
            rsiVal = (rsi - 20.0) / 6.0; // Bearish Regime: Sell rips (high score for high RSI)
        }
        rsiVal = Math.max(0.0, Math.min(10.0, rsiVal));

        // C. ATR-Normalized MACD
        double macdHist = macdLine - macdSignal;
        double macdVal = 5.0 + ((macdHist / Math.max(0.01, atr)) * 10.0);
        macdVal = Math.max(0.0, Math.min(10.0, macdVal));

        double technicalScore = (momentumVal * 0.4) + (rsiVal * 0.3) + (macdVal * 0.3);

        // Wyckoff Volume Conviction
        boolean isInstitutionalAbsorption = (volRatio > 1.5 && Math.abs(priceChangePct) <= 1.5);
        if (volRatio > 1.5 && Math.abs(priceChangePct) > 1.5) {
            technicalScore = Math.max(0.0, Math.min(10.0, technicalScore + (volDirection.equals("BULLISH") ? 1.0 : -1.0)));
        }

        // 4. STRATEGIC ENTRY (Mission 2: Adaptive MoS)
        double entryPoint = currentPrice;
        double discountFactor = (betaRaw >= 1.0) ? 0.85 : 0.95;
        double marginOfSafetyPrice = currentPrice * discountFactor;

        if (fundamentalScore < 5.0 && !"SHORT".equals(timeframe)) {
            if (isInstitutionalAbsorption) {
                entryPoint = currentPrice;
                addLog(systemLogs, "[STARK-WYCKOFF] Absorption Detected. Bypassing MoS.");
            } else {
                entryPoint = marginOfSafetyPrice;
                addLog(systemLogs, String.format(Locale.US, "[STARK-STRATEGY] Adaptive MoS (Beta: %.2f) -> %.2f", betaRaw, entryPoint));
            }
        }

        // 5. FUSIÓN OMNI-CORE (Baseline 50/50 - Institutional Standard)
        double omniScore = (fundamentalScore * 0.5) + (technicalScore * 0.5);

        addLog(systemLogs, String.format(Locale.US, "[STARK-TECH] SMA50: %.2f | SMA200: %.2f | RSI: %.1f", sma50, sma200, rsi));

        String metricsJson = "{}";
        try {
            metricsJson = objectMapper.writeValueAsString(metrics);
        } catch (Exception e) {
            log.error("[STARK-LOGIC] Failed to serialize metrics: {}", e.getMessage());
        }

        return StarkContextPayload.builder()
                .ticker(ticker)
                .currentPrice(currentPrice)
                .atr(atr)
                .entryPoint(entryPoint)
                .stopLoss(currentPrice - (atr * 3.0))
                .targetPrice(currentPrice + (atr * 6.0))
                .healthScore(fundamentalScore)
                .trendScore(technicalScore)
                .omniScore(omniScore)
                .rsi(rsi)
                .macdLine(macdLine)
                .macdSignal(macdSignal)
                .sector(currentSector)
                .timeframe(timeframe)
                .systemLogs(systemLogs)
                .roeRaw(roeRaw)
                .dteRaw(dteRaw)
                .fcfRaw(fcfRaw)
                .overview(metricsJson)
                .isInstitutionalAbsorption(isInstitutionalAbsorption)
                .isCapitulationMode(isCapitulationMode)
                .isDegradedData(metrics != null && metrics.isDegraded())
                .build();

    }

    public void recalculateWithSentiment(StarkContextPayload payload, double sentimentScore, Double futureSentimentScore, double aiConfidenceScore) {
        payload.setSentimentScore(sentimentScore);
        payload.setFutureSentimentScore(futureSentimentScore);
        payload.setAiConfidenceScore(aiConfidenceScore);

        double mathScore = payload.getOmniScore();
        double finalScore;

        if (payload.getHealthScore() >= 5.0 && sentimentScore >= 8.5 && payload.isInstitutionalAbsorption()) {
            finalScore = (sentimentScore * 0.7) + (mathScore * 0.3);
            addLog(payload.getSystemLogs(), "[STARK-OVERRIDE] High Conviction AI + Absorption. Shift to 70/30 AI-Heavy.");
        } else if (aiConfidenceScore < 6.0) {
            finalScore = (mathScore * 0.8) + (sentimentScore * 0.2);
            addLog(payload.getSystemLogs(), String.format(Locale.US, "[STARK-STRATEGY] Low AI Confidence (%.1f). Shift to 80%% Math / 20%% AI.", aiConfidenceScore));
        } else if (futureSentimentScore != null) {
            double anchoredAI = futureSentimentScore * (mathScore / 10.0);
            finalScore = (mathScore * 0.6) + (anchoredAI * 0.4);
        } else {
            finalScore = (mathScore * 0.7) + (sentimentScore * 0.3);
        }

        // Hard Constraints
        if (payload.getDteRaw() > 3.0 && payload.getRoeRaw() < 30.0) finalScore = Math.min(5.0, finalScore);
        if (payload.getHealthScore() < 3.0) finalScore = Math.min(6.5, finalScore);

        // Mission 2: SPDO Hidden Buy Signal (Innovation Alpha Patch v97.0)
        double spdo = starkAlphaService.calculateSpdo(
                payload.getTicker(),
                payload.getCurrentPrice(),
                sentimentScore,
                payload.getFcfRaw()
        );

        if (spdo >= 2.0) {
            finalScore = Math.min(10.0, finalScore + 1.5);
            addLog(payload.getSystemLogs(), String.format(Locale.US,
                    "[STARK-ALPHA] SPDO Hidden Buy Signal Detected (SPDO=%.2f). Alpha injected: +1.5", spdo));
        }

        payload.setOmniScore(finalScore);
        payload.setVerdict(finalScore >= 7.0 ? "BULLISH" : finalScore <= 4.0 ? "BEARISH" : "NEUTRAL");
    }

    private double parsePE(String pe) {
        if (pe == null || "N/A".equalsIgnoreCase(pe) || pe.isEmpty()) return MISSING_DATA_SENTINEL;
        try {
            return Double.parseDouble(pe.replace("$", "").replace(",", "").trim());
        } catch (Exception e) { return MISSING_DATA_SENTINEL; }
    }

    private void addLog(List<String> logs, String msg) { if (logs != null) logs.add(msg); }
}
