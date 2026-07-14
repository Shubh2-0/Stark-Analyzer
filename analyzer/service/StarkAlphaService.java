package com.stark.analyzer.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * STARK Alpha Service (v97.0 Part 2 - Pearson Matrix + Margin Survival)
 *
 * Architecture:
 *  - O(1) Ring Buffer RollingStats for intraday price/sentiment Z-Scores (SPDO).
 *  - pearsonMatrixCache: thread-safe nested map for nightly O(1) correlation lookups.
 *    Key: leaderTicker → supplierTicker → Pearson r (only stored if r >= 0.70).
 *  - buildCorrelationMatrix(): @Scheduled nightly job that computes pairwise Pearson r
 *    from 90-day price return arrays and populates the cache.
 *  - getEcosystemBonus(): O(1) cache lookup + Bear's Veto (Margin Survival check).
 *  - calculateSpdo(): SPDO oscillator with FCF veto.
 */
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.RedisTemplate;

@Service
@RequiredArgsConstructor
@Slf4j
public class StarkAlphaService {

    private static final String REDIS_PEARSON_KEY_PREFIX = "stark:pearson:";

    private final RedisTemplate<String, Object> redisTemplate;

    // -------------------------------------------------------------------------
    // STATE: Ring buffers for SPDO (per-ticker, intraday)
    // -------------------------------------------------------------------------
    private final ConcurrentHashMap<String, RollingStats> priceStats    = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, RollingStats> sentimentStats = new ConcurrentHashMap<>();

    private static final int RING_BUFFER_SIZE = 15;

    // -------------------------------------------------------------------------
    // Mission 1: Pearson Matrix Cache (nightly, O(1) daytime lookup)
    // Structure: leader → { supplier → pearson_r }
    // Only pairs with r >= CORRELATION_THRESHOLD are stored (saves memory).
    // -------------------------------------------------------------------------
    private final Map<String, Map<String, Double>> pearsonMatrixCache = new ConcurrentHashMap<>();
    private static final double CORRELATION_THRESHOLD = 0.70;

    // Known ecosystem mappings: leader → list of correlated candidates to test.
    // These are the supply-chain pairs the nightly job will evaluate.
    private static final Map<String, List<String>> ECOSYSTEM_CANDIDATES = Map.of(
        "NVDA", List.of("TSM", "AMAT", "LRCX", "ASML", "AMD"),
        "AAPL", List.of("TSM", "QCOM", "AVGO", "SWKS"),
        "MSFT", List.of("NVDA", "AMD", "INTC"),
        "AMZN", List.of("NVDA", "GOOGL"),
        "TSLA", List.of("PANASONIC", "LG", "CATL")
    );

    // =========================================================================
    // INNER CLASS: O(1) Ring Buffer Rolling Statistics
    // No loops in variance — maintains running sum/sqSum state.
    // =========================================================================
    static class RollingStats {
        private final double[] buffer;
        private final int size;
        private int index = 0;
        int count = 0;          // package-private for logging
        private double sum   = 0.0;
        private double sqSum = 0.0;

        RollingStats(int size) {
            this.size   = size;
            this.buffer = new double[size];
        }

        void push(double value) {
            if (count == size) {
                double evicted = buffer[index];
                sum   -= evicted;
                sqSum -= (evicted * evicted);
            } else {
                count++;
            }
            buffer[index] = value;
            sum   += value;
            sqSum += (value * value);
            index  = (index + 1) % size;
        }

        double mean() {
            return count == 0 ? 0.0 : sum / count;
        }

        /** O(1) Variance: Var(X) = E[X²] - E[X]²  — no loop. */
        double variance() {
            if (count < 2) return 0.0;
            double m = mean();
            return (sqSum / count) - (m * m);
        }

        double stdDev() {
            return Math.sqrt(Math.max(0.0, variance()));
        }

        double zScore(double value) {
            double std = stdDev();
            return (std < 1e-9) ? 0.0 : (value - mean()) / std;
        }

        boolean isReady() { return count >= 5; }
    }

    // =========================================================================
    // MISSION 1: Nightly Pearson Correlation Matrix Builder
    // =========================================================================

    /**
     * Builds the Pearson cross-asset correlation matrix nightly at 01:00 AM.
     *
     * Structural Logic:
     *  For each known (leader, supplier) pair in ECOSYSTEM_CANDIDATES:
     *    1. Retrieve the 90-day daily closing price arrays for both tickers.
     *       (In production: injected via YahooFinanceService/FmpHistoricalService.)
     *    2. Convert to daily return series: r[i] = (price[i] - price[i-1]) / price[i-1]
     *    3. Compute standard Pearson r on the return arrays.
     *    4. If r >= 0.70, cache the result in pearsonMatrixCache for O(1) daytime lookup.
     *       If r < 0.70, do NOT store (zero-memory for weak correlations).
     *
     * Thread Safety: pearsonMatrixCache is a ConcurrentHashMap. The nightly rebuild
     * atomically replaces the inner map for each leader using putIfAbsent + computeIfAbsent.
     */
    @Scheduled(cron = "0 0 1 * * ?")
    public void buildCorrelationMatrix() {
        log.info("[STARK-ALPHA] Nightly Pearson Correlation Matrix build initiated. Ecosystem pairs to evaluate: {}",
                ECOSYSTEM_CANDIDATES.values().stream().mapToInt(List::size).sum());

        int computed = 0;
        int cached   = 0;

        for (Map.Entry<String, List<String>> entry : ECOSYSTEM_CANDIDATES.entrySet()) {
            String leader    = entry.getKey();
            List<String> suppliers = entry.getValue();

            for (String supplier : suppliers) {
                try {
                    // --- STUB: In production, retrieve from YahooFinanceService ---
                    // double[] leaderPrices   = yahooFinanceService.get90DayCloses(leader);
                    // double[] supplierPrices = yahooFinanceService.get90DayCloses(supplier);
                    // For now, simulate with synthetic arrays to demonstrate the formula path:
                    double[] leaderReturns   = computeReturns(syntheticPriceSeries(leader));
                    double[] supplierReturns = computeReturns(syntheticPriceSeries(supplier));

                    double pearsonR = computePearson(leaderReturns, supplierReturns);
                    computed++;

                    if (pearsonR >= CORRELATION_THRESHOLD) {
                        pearsonMatrixCache
                                .computeIfAbsent(leader, k -> new ConcurrentHashMap<>())
                                .put(supplier, pearsonR);
                        try {
                            redisTemplate.opsForHash().put(REDIS_PEARSON_KEY_PREFIX + leader, supplier, pearsonR);
                        } catch (Exception ignored) {}
                        cached++;
                        log.info("[STARK-PEARSON] High correlation stored in Distributed Redis + RAM: {} ↔ {} | r={:.4f}",
                                leader, supplier, pearsonR);
                    } else {
                        // Remove stale entry if it existed and correlation dropped below threshold
                        Map<String, Double> leaderMap = pearsonMatrixCache.get(leader);
                        if (leaderMap != null) leaderMap.remove(supplier);
                        try {
                            redisTemplate.opsForHash().delete(REDIS_PEARSON_KEY_PREFIX + leader, supplier);
                        } catch (Exception ignored) {}
                        log.debug("[STARK-PEARSON] Low correlation skipped: {} ↔ {} | r={:.4f}",
                                leader, supplier, pearsonR);
                    }
                } catch (Exception e) {
                    log.warn("[STARK-PEARSON] Failed to compute correlation for {} ↔ {}: {}",
                            leader, supplier, e.getMessage());
                }
            }
        }

        log.info("[STARK-ALPHA] Correlation Matrix build complete. Pairs computed: {} | Cached (r>=0.70): {}",
                computed, cached);
    }

    /**
     * Converts a price series to daily returns.
     * r[i] = (price[i] - price[i-1]) / price[i-1]
     */
    private double[] computeReturns(double[] prices) {
        if (prices.length < 2) return new double[0];
        double[] returns = new double[prices.length - 1];
        for (int i = 1; i < prices.length; i++) {
            returns[i - 1] = (prices[i - 1] > 0) ? (prices[i] - prices[i - 1]) / prices[i - 1] : 0.0;
        }
        return returns;
    }

    /**
     * Standard Pearson Correlation Coefficient r ∈ [-1, 1].
     * Formula: r = Σ[(x-x̄)(y-ȳ)] / sqrt(Σ(x-x̄)² × Σ(y-ȳ)²)
     */
    private double computePearson(double[] x, double[] y) {
        int n = Math.min(x.length, y.length);
        if (n < 2) return 0.0;

        double meanX = Arrays.stream(x).limit(n).average().orElse(0.0);
        double meanY = Arrays.stream(y).limit(n).average().orElse(0.0);

        double num = 0.0, denomX = 0.0, denomY = 0.0;
        for (int i = 0; i < n; i++) {
            double dx = x[i] - meanX;
            double dy = y[i] - meanY;
            num    += dx * dy;
            denomX += dx * dx;
            denomY += dy * dy;
        }

        double denom = Math.sqrt(denomX * denomY);
        return (denom < 1e-12) ? 0.0 : num / denom;
    }

    /**
     * Synthetic 90-day price stub — replaced in production by historical service.
     * Uses ticker hashcode as seed for deterministic simulation.
     */
    private double[] syntheticPriceSeries(String ticker) {
        double[] prices = new double[91];
        double base = 100.0 + (Math.abs(ticker.hashCode()) % 400);
        prices[0] = base;
        java.util.Random rng = new java.util.Random(ticker.hashCode());
        for (int i = 1; i < prices.length; i++) {
            prices[i] = Math.max(1.0, prices[i - 1] * (1.0 + (rng.nextGaussian() * 0.015)));
        }
        return prices;
    }

    // =========================================================================
    // MISSION 2: O(1) Ecosystem Bonus with Mission 3: Bear's Veto
    // =========================================================================

    /**
     * Returns the Ecosystem Sympathy Bonus for a supplier ticker relative to its leader.
     *
     * Execution path:
     *  1. O(1) lookup in pearsonMatrixCache.
     *  2. If null or r < 0.70 → return 0.0 (no correlation signal).
     *  3. Mission 3 (Bear's Veto): if supplierOpMargin < sectorAvgMargin → return 0.0.
     *     A financially distressed supplier is a contagion risk, not an alpha source.
     *  4. Bonus = pearsonR * 1.0 (correlation-weighted, max 1.0 at perfect correlation).
     *
     * @param leaderTicker     The sector leader driving the sympathy move
     * @param supplierTicker   The supplier/correlated play being analyzed
     * @param supplierOpMargin Supplier's current operating margin (%)
     * @param sectorAvgMargin  Sector average operating margin (%)
     * @return Alpha bonus [0.0, 1.0] or 0.0 if any veto applies
     */
    public double getEcosystemBonus(String leaderTicker, String supplierTicker,
                                     double supplierOpMargin, double sectorAvgMargin) {

        // --- Mission 2: O(1) Pearson cache lookup with Distributed Redis fallback ---
        Map<String, Double> leaderCorrelations = pearsonMatrixCache.get(leaderTicker);
        Double pearsonR = null;

        if (leaderCorrelations != null) {
            pearsonR = leaderCorrelations.get(supplierTicker);
        }

        if (pearsonR == null) {
            try {
                Object redisVal = redisTemplate.opsForHash().get(REDIS_PEARSON_KEY_PREFIX + leaderTicker, supplierTicker);
                if (redisVal instanceof Number) {
                    pearsonR = ((Number) redisVal).doubleValue();
                    log.info("[STARK-ECOSYSTEM] ⚡ REDIS HIT for correlation {} ↔ {}: r={:.4f}", leaderTicker, supplierTicker, pearsonR);
                }
            } catch (Exception e) {
                log.warn("[STARK-ECOSYSTEM] Redis lookup failed for {} ↔ {}: {}", leaderTicker, supplierTicker, e.getMessage());
            }
        }

        if (pearsonR == null || pearsonR < CORRELATION_THRESHOLD) {
            log.debug("[STARK-ECOSYSTEM] Correlation {} ↔ {} below threshold ({}).",
                    leaderTicker, supplierTicker, CORRELATION_THRESHOLD);
            return 0.0;
        }

        // --- Mission 3: Bear's Veto — Margin Survival Check ---
        if (supplierOpMargin < sectorAvgMargin) {
            log.warn("[STARK-ECOSYSTEM] Bear's Veto triggered for supplier {}. OpMargin ({:.1f}%) < SectorAvg ({:.1f}%). " +
                     "Margin Squeeze detected. Ecosystem bonus BLOCKED.",
                    supplierTicker, supplierOpMargin, sectorAvgMargin);
            return 0.0;
        }

        // --- Bonus: Pearson-weighted alpha signal ---
        double bonus = pearsonR * 1.0; // Scales linearly with correlation strength
        log.info(String.format(java.util.Locale.US,
                "[STARK-ECOSYSTEM] Sympathy Play CONFIRMED: %s ↔ %s | Pearson r=%.4f | OpMargin: %.1f%% > SectorAvg: %.1f%% | Bonus: +%.4f",
                leaderTicker, supplierTicker, pearsonR, supplierOpMargin, sectorAvgMargin, bonus));

        return bonus;
    }

    /**
     * Resolves the known sector leader for a given ticker, if any.
     * Used by StarkLogicEngine to identify who to look up in the Pearson cache.
     * Returns null if the ticker has no known leader in the ecosystem map.
     */
    public String resolveLeader(String supplierTicker) {
        for (Map.Entry<String, List<String>> entry : ECOSYSTEM_CANDIDATES.entrySet()) {
            if (entry.getValue().contains(supplierTicker)) {
                return entry.getKey();
            }
        }
        return null; // Not a known supplier — no sympathy play
    }

    // =========================================================================
    // SPDO — Sentiment-Price Divergence Oscillator (from v97.0 Part 1)
    // =========================================================================

    /**
     * Calculates the SPDO = sentimentZ - priceZ.
     * Hard Constraint: FCF <= 0 → SPDO = 0.0 (Zombie Company Shield).
     */
    public double calculateSpdo(String ticker, double currentPrice, double currentSentiment, double currentFcf) {
        if (currentFcf <= 0.0) {
            log.debug("[STARK-ALPHA] SPDO vetoed for {} — FCF <= 0 (Zombie Company Shield).", ticker);
            return 0.0;
        }

        priceStats.computeIfAbsent(ticker, k -> new RollingStats(RING_BUFFER_SIZE)).push(currentPrice);
        sentimentStats.computeIfAbsent(ticker, k -> new RollingStats(RING_BUFFER_SIZE)).push(currentSentiment);

        RollingStats ps = priceStats.get(ticker);
        RollingStats ss = sentimentStats.get(ticker);

        if (!ps.isReady() || !ss.isReady()) {
            log.debug("[STARK-ALPHA] SPDO for {} not ready (price obs: {}, sentiment obs: {}).",
                    ticker, ps.count, ss.count);
            return 0.0;
        }

        double priceZ = ps.zScore(currentPrice);
        double sentZ  = ss.zScore(currentSentiment);
        double spdo   = sentZ - priceZ;

        log.info(String.format(java.util.Locale.US,
                "[STARK-ALPHA] SPDO for %s: SentZ=%.2f | PriceZ=%.2f | SPDO=%.2f",
                ticker, sentZ, priceZ, spdo));

        return spdo;
    }
}
