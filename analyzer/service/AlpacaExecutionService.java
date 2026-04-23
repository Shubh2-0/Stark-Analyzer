package com.stark.analyzer.service;

import com.fasterxml.jackson.databind.JsonNode;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * STARK Execution Engine (v99.0 — Bracket Order Protocol)
 *
 * Mission 2: All BUY orders are submitted as Alpaca Bracket Orders.
 * Stop loss = entryPrice - 2*ATR (server-side calculation).
 * Take profit = entryPrice + 4*ATR (2:1 risk/reward minimum).
 *
 * Rationale: Hard stops embedded in the order prevent "Cloud Reboot Amnesia"
 * where in-memory RAM stops are lost on pod restart, leaving naked positions.
 * The Alpaca exchange engine holds the stop natively — zero dependency on JVM RAM.
 */
@Service
@Slf4j
public class AlpacaExecutionService {

    private final WebClient alpacaWebClient;

    public AlpacaExecutionService(@Qualifier("alpacaWebClient") WebClient alpacaWebClient) {
        this.alpacaWebClient = alpacaWebClient;
    }

    /**
     * Get absolute buying power from Alpaca account.
     */
    public Mono<Double> getAccountBuyingPower() {
        return alpacaWebClient.get()
                .uri("/v2/account")
                .retrieve()
                .bodyToMono(JsonNode.class)
                .map(node -> node.path("buying_power").asDouble())
                .doOnError(e -> log.error("[STARK-ALPACA-ERROR] Error fetching account data: {}", e.getMessage()))
                .onErrorReturn(0.0);
    }

    /**
     * Mission 2 (v99.0): Execute an ATR-anchored Bracket Order.
     *
     * The stop loss and take profit are calculated from the current ATR and embedded
     * directly in the Alpaca order payload. This is cloud-reboot-safe: if the JVM
     * restarts, Alpaca holds the hard stops independently.
     *
     * Stop  = entryPrice - (2 * atr)   → tight institutional stop
     * Target= entryPrice + (4 * atr)   → 2:1 Risk/Reward minimum
     *
     * @param ticker          Stock symbol
     * @param positionSizePct Fraction of buying power to allocate (e.g. 0.08 = 8%)
     * @param entryPrice      Current market price at time of signal
     * @param atr             Current Average True Range for dynamic stop calculation
     */
    public Mono<Double> executeBracketOrder(String ticker, double positionSizePct, double entryPrice, double atr) {
        double stopLossPrice  = entryPrice - (2.0 * atr);
        double takeProfitPrice = entryPrice + (4.0 * atr);

        return getAccountBuyingPower()
            .flatMap(buyingPower -> {
                double allocatedCapital = buyingPower * positionSizePct;

                log.info("[STARK-EXECUTION] Bracket Order Request → {} | Size: {}% | Capital: ${} | " +
                         "Entry: {} | ATR-Stop: {} | ATR-Target: {}",
                         ticker,
                         String.format(java.util.Locale.US, "%.2f", positionSizePct * 100),
                         String.format(java.util.Locale.US, "%.2f", allocatedCapital),
                         String.format(java.util.Locale.US, "%.4f", entryPrice),
                         String.format(java.util.Locale.US, "%.4f", stopLossPrice),
                         String.format(java.util.Locale.US, "%.4f", takeProfitPrice));

                if (allocatedCapital < 5.0) {
                    log.warn("[STARK-EXECUTION] Capital insuficiente ($5 min) para {}. Cancelando orden.", ticker);
                    return Mono.just(0.0);
                }

                // v99.0: Use LinkedHashMap to guarantee field order in JSON payload.
                Map<String, Object> stopLossMap = new LinkedHashMap<>();
                stopLossMap.put("stop_price", String.format(java.util.Locale.US, "%.4f", stopLossPrice));

                Map<String, Object> takeProfitMap = new LinkedHashMap<>();
                takeProfitMap.put("limit_price", String.format(java.util.Locale.US, "%.4f", takeProfitPrice));

                Map<String, Object> orderRequest = new LinkedHashMap<>();
                orderRequest.put("symbol", ticker);
                orderRequest.put("notional", String.format(java.util.Locale.US, "%.2f", allocatedCapital));
                orderRequest.put("side", "buy");
                orderRequest.put("type", "market");
                orderRequest.put("time_in_force", "day");
                orderRequest.put("order_class", "bracket");
                orderRequest.put("stop_loss", stopLossMap);
                orderRequest.put("take_profit", takeProfitMap);

                return alpacaWebClient.post()
                        .uri("/v2/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(orderRequest)
                        .retrieve()
                        .bodyToMono(JsonNode.class)
                        .map(node -> {
                            double qty = node.path("qty").asDouble();
                            log.info("[STARK-EXECUTION] ✅ Bracket Order CONFIRMED by Alpaca for {}. " +
                                    "Order ID: {} | Qty: {} | Stop: {} | Target: {}",
                                    ticker, node.path("id").asText(), qty,
                                    String.format(java.util.Locale.US, "%.4f", stopLossPrice),
                                    String.format(java.util.Locale.US, "%.4f", takeProfitPrice));
                            return qty;
                        })
                        .doOnError(e -> log.error(
                                "[STARK-EXECUTION-FAIL] Bracket Order rejected for {}: {}", ticker, e.getMessage()))
                        .onErrorReturn(0.0);
            });
    }

    /**
     * Backward-compatible shim (pre-v99.0 callers).
     * Delegates to executeBracketOrder with a synthetic ATR from the stop distance.
     * Returns Mono<Double> representing the quantity bought.
     */
    public Mono<Double> executeFractionalBuy(String ticker, double positionSizePct, double stopLossPrice, double targetPrice) {
        // Derive a synthetic ATR from the provided stop and target levels
        double impliedEntryApprox = stopLossPrice + ((targetPrice - stopLossPrice) / 3.0);
        double syntheticAtr = (impliedEntryApprox - stopLossPrice) / 2.0;
        log.info("[STARK-EXECUTION] Legacy executeFractionalBuy redirected → executeBracketOrder for {}", ticker);
        return executeBracketOrder(ticker, positionSizePct, impliedEntryApprox, syntheticAtr);
    }
}
