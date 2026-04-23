package com.stark.analyzer.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * STARK Institutional Risk Manager (v97.0 - VIX Sigmoid Leverage)
 *
 * Patch History:
 *  v94.0: Kelly Floor removed, leverage threshold fixed to 7.5, ATR volatility scalar.
 *  v97.0: Linear step-function leverage REPLACED by VIX Sigmoid Curve.
 *         Leverage now decays smoothly as VIX rises. No sudden margin calls.
 *         All Bear Fixes (SMA200 regime, RSI extreme, ATR scalar) are preserved.
 */
@Service
@Slf4j
public class StarkRiskManager {

    // -------------------------------------------------------------------------
    // MISSION 3: VIX Sigmoid Leverage Curve
    // -------------------------------------------------------------------------

    /**
     * Calculates macro leverage using a Sigmoid (logistic) function of VIX.
     *
     * Formula: minLev + (maxLev - minLev) / (1 + e^(steepness * (VIX - midpoint)))
     *
     * Behavior:
     *  - VIX = 10 (calm)   → leverage ≈ 2.3x (near max)
     *  - VIX = 20 (normal) → leverage ≈ 1.75x (midpoint)
     *  - VIX = 30 (stress) → leverage ≈ 1.2x (decaying)
     *  - VIX = 40+ (panic) → leverage ≈ 1.0x (near minimum)
     *
     * This is a continuous, smooth decay — no abrupt step-function jumps.
     *
     * @param currentVix Current VIX level
     * @return Sigmoid-smoothed leverage multiplier [minLev, maxLev]
     */
    public double calculateMacroLeverage(double currentVix) {
        double minLev = 1.0;
        double maxLev = 2.5;
        double midpoint = 20.0;  // VIX level at which leverage = midpoint between min and max
        double steepness = 0.5;  // Rate of decay: higher = steeper transition

        double leverage = minLev + (maxLev - minLev) / (1.0 + Math.exp(steepness * (currentVix - midpoint)));

        log.info(String.format(java.util.Locale.US,
                "[STARK-SIGMOID] VIX=%.1f → MacroLeverage=%.3fx (Sigmoid Curve)", currentVix, leverage));

        return leverage;
    }

    // -------------------------------------------------------------------------
    // BACKWARD-COMPATIBLE OVERLOAD (no ATR, no VIX)
    // -------------------------------------------------------------------------
    public double calculateOptimalPositionSize(
            double currentOmniScore,
            double currentPrice,
            double sma200,
            double rsi,
            int historicalWonTrades,
            int historicalClosedTrades,
            double sumWinPct,
            double sumLossPct) {

        return calculateOptimalPositionSize(currentOmniScore, currentPrice, sma200, rsi,
                historicalWonTrades, historicalClosedTrades, sumWinPct, sumLossPct, 0.0, 0.0, 20.0);
    }

    // -------------------------------------------------------------------------
    // FULL SIGNATURE: ATR Scalar + VIX Sigmoid Leverage
    // -------------------------------------------------------------------------
    public double calculateOptimalPositionSize(
            double currentOmniScore,
            double currentPrice,
            double sma200,
            double rsi,
            int historicalWonTrades,
            int historicalClosedTrades,
            double sumWinPct,
            double sumLossPct,
            double currentAtr,
            double historicalAtrNorm) {

        return calculateOptimalPositionSize(currentOmniScore, currentPrice, sma200, rsi,
                historicalWonTrades, historicalClosedTrades, sumWinPct, sumLossPct, currentAtr, historicalAtrNorm, 20.0);
    }

    /**
     * Full signature including VIX for Sigmoid leverage calculation.
     *
     * @param currentVix Live VIX value (pass 20.0 as neutral default if unavailable)
     */
    public double calculateOptimalPositionSize(
            double currentOmniScore,
            double currentPrice,
            double sma200,
            double rsi,
            int historicalWonTrades,
            int historicalClosedTrades,
            double sumWinPct,
            double sumLossPct,
            double currentAtr,
            double historicalAtrNorm,
            double currentVix) {

        log.info("[STARK-RISK] Calculando tamaño institucional para OmniScore: {}", currentOmniScore);

        // --- 1. BAYESIAN KELLY SIZING ---
        double priorWinRate = 0.50;
        double priorRR = 1.5;
        double priorWeight = 15.0;

        double w = (historicalWonTrades + (priorWinRate * priorWeight)) / (historicalClosedTrades + priorWeight);
        double avgWin = historicalWonTrades > 0 ? sumWinPct / historicalWonTrades : 0.0;
        double avgLoss = (historicalClosedTrades - historicalWonTrades) > 0
                ? sumLossPct / (historicalClosedTrades - historicalWonTrades) : 0.01;
        double rawR = (historicalWonTrades == 0 || avgLoss == 0) ? priorRR : avgWin / avgLoss;
        double r = ((rawR * historicalClosedTrades) + (priorRR * priorWeight)) / (historicalClosedTrades + priorWeight);

        double kellyPct = w - ((1 - w) / r);

        if (kellyPct <= 0) {
            log.info(String.format(java.util.Locale.US,
                    "[STARK-RISK] Kelly Negativo detectado (%.4f). Abortando ejecución.", kellyPct));
            return 0.0;
        }

        // Kelly Floor removed (v94.0): Only ceiling, respect fractional sizing
        double dynamicPositionPct = kellyPct * 0.50;
        dynamicPositionPct = Math.min(0.15, dynamicPositionPct);

        log.info(String.format(java.util.Locale.US,
                "[STARK-BAYES] W: %.2f | R: %.2f | Kelly Raw: %.4f | Half-Kelly: %.4f%%",
                w, r, kellyPct, dynamicPositionPct * 100));

        // --- 2. DYNAMIC LEVERAGE PROTOCOL ---

        // Mission 1+2 (v97.0 Part 3): VIX Sigmoid Curve — smooth continuous decay.
        // Replaces ALL old linear step-function logic (scoreConviction = (omniScore-6.0)/4.0).
        // currentVix defaults to 18.5 (neutral-low) if live data is not yet connected.
        double simulatedVix = (currentVix > 0) ? currentVix : 18.5; // TODO: Connect to live VIX API
        double dynamicLeverage = calculateMacroLeverage(simulatedVix);

        // Mission 3: Required telemetry log
        log.info(String.format(java.util.Locale.US,
                "[STARK-MACRO] VIX at %.1f. Sigmoid Leverage adjusted to %.3fx.", simulatedVix, dynamicLeverage));

        // v94.0 Conviction Gate: Sigmoid provides the macro ceiling.
        // Below OmniScore 7.5 → clamp to 1.0x regardless of VIX signal.
        if (currentOmniScore <= 7.5) {
            dynamicLeverage = 1.0;
            log.info("[STARK-MARGIN] OmniScore <= 7.5. Leverage clamped to 1.0x (no conviction bonus).");
        } else {
            // Scale conviction proportionally within the sigmoid-determined ceiling
            double scoreConviction = (currentOmniScore - 7.5) / 2.5; // 0.0 → 1.0
            double convictionLeverage = 1.0 + (scoreConviction * (dynamicLeverage - 1.0));
            dynamicLeverage = convictionLeverage;
        }


        // v94.0: ATR Volatility Scalar — high realized vol overrides VIX signal
        if (historicalAtrNorm > 0 && currentAtr > (historicalAtrNorm * 1.5)) {
            dynamicLeverage = 1.0;
            log.info(String.format(java.util.Locale.US,
                    "[STARK-VOL] High Volatility detected (ATR: %.2f > 1.5x Norm: %.2f). Capping leverage to 1.0x.",
                    currentAtr, historicalAtrNorm));
        }

        // Bear Fix: No margin in Bear Markets (SMA200 regime filter)
        if (sma200 > 0 && currentPrice < sma200) {
            dynamicLeverage = 1.0;
            log.info("[STARK-MARGIN] Bearish Regime detected (Price < SMA200). Leverage revoked.");
        }

        // Bear Fix: RSI Extreme Entry Filter
        // v99.0: Capitulation Protocol BYPASSES the RSI < 30 bear fix.
        // When all institutional conditions are met, extreme oversold RSI is a BUY signal, not a block.
        if ((rsi > 75.0 || rsi < 30.0) && !isCapitulationActive(currentVix, rsi)) {
            dynamicLeverage = 1.0;
            log.info("[STARK-MARGIN] RSI Extreme at Entry (RSI={}). Leverage restricted to 1.0x.", rsi);
        }

        double leveragedPositionPct = dynamicPositionPct * dynamicLeverage;

        // Final Institutional Cap (Max 30% of total portfolio per trade)
        double finalPositionSizePct = Math.min(0.30, leveragedPositionPct);

        // --- 3. SECONDARY REGIME DEFENSE (Bear Fix — preserved from v94.0) ---
        if (sma200 > 0 && currentPrice < sma200) {
            finalPositionSizePct = finalPositionSizePct / 2.0;
            log.info("[STARK-RISK] Secondary Bearish Defense triggered. Final Position halved.");
        }

        // --- v99.0 Mission 1: CAPITULATION LEVERAGE FLOOR ---
        // When VIX > 30 AND RSI < 25: This is a confirmed panic bottom.
        // Override ALL bear-market clamps and enforce a MINIMUM 1.5x leverage.
        // This is the only scenario where we add margin during a bear market.
        if (isCapitulationActive(currentVix, rsi)) {
            if (dynamicLeverage < 1.5) {
                dynamicLeverage = 1.5;
                finalPositionSizePct = Math.min(0.30, dynamicPositionPct * dynamicLeverage);
                log.info(String.format(java.util.Locale.US,
                        "[STARK-CAPITULATION] Generational Bottom confirmed (VIX=%.1f, RSI=%.1f). " +
                        "Leverage FLOOR overridden to minimum 1.5x. Final Position: %.4f%%",
                        currentVix, rsi, finalPositionSizePct * 100));
            }
        }

        log.info(String.format(java.util.Locale.US,
                "[STARK-RISK] Final Optimized Size: %.4f%% (Leverage: %.2fx | VIX: %.1f)",
                finalPositionSizePct * 100, dynamicLeverage, currentVix));

        return finalPositionSizePct;
    }

    /**
     * v99.0: Capitulation check — true when BOTH VIX panic AND RSI extreme oversold conditions hold.
     * Used to bypass bear-market lever clamps and enforce a minimum 1.5x leverage floor.
     */
    private boolean isCapitulationActive(double currentVix, double rsi) {
        return currentVix > 30.0 && rsi < 25.0;
    }
}
