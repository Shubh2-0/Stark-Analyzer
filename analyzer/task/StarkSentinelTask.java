package com.stark.analyzer.task;
import com.fasterxml.jackson.databind.JsonNode;
import com.stark.analyzer.dto.AlpacaPosition;
import com.stark.analyzer.dto.StarkTelemetry;
import com.stark.analyzer.service.StarkHealthService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.List;

/**
 * STARK Sentinel Module (v41.0)
 * Monitors live Alpaca positions and broadcasts live telemetry via WebSockets.
 */
@Component
@Slf4j
@RequiredArgsConstructor
public class StarkSentinelTask {

    @Qualifier("alpacaWebClient")
    private final WebClient alpacaWebClient;
    private final SimpMessagingTemplate messagingTemplate;
    private final StarkHealthService starkHealthService;

    /**
     * Runs every 5 minutes to audit open exposure and stream telemetry.
     */
    @Scheduled(fixedRate = 300000)
    public void monitorPositions() {
        log.info("[STARK-SENTINEL] Iniciando auditoría de posiciones y streaming de telemetría...");

        Mono.zip(
            alpacaWebClient.get().uri("/v2/account").retrieve().bodyToMono(JsonNode.class),
            alpacaWebClient.get().uri("/v2/positions").retrieve().bodyToMono(JsonNode.class)
        ).subscribe(
            tuple -> {
                JsonNode account = tuple.getT1();
                JsonNode positions = tuple.getT2();

                double equity = account.path("equity").asDouble();
                double lastEquity = account.path("last_equity").asDouble();
                double buyingPower = account.path("buying_power").asDouble();

                double dailyChange = equity - lastEquity;
                double dailyChangePct = (lastEquity != 0) ? (dailyChange / lastEquity) * 100.0 : 0.0;

                List<AlpacaPosition> activePositions = new ArrayList<>();
                if (positions.isArray()) {
                    for (JsonNode pos : positions) {
                        AlpacaPosition alpacaPos = AlpacaPosition.builder()
                            .ticker(pos.path("symbol").asText())
                            .entryPrice(pos.path("avg_entry_price").asDouble())
                            .currentPrice(pos.path("current_price").asDouble())
                            .profitPct(pos.path("unrealized_plpc").asDouble() * 100.0)
                            .profitDollar(pos.path("unrealized_pl").asDouble())
                            .build();
                        activePositions.add(alpacaPos);
                        
                        log.info("[STARK-SENTINEL] Posición activa: {} | P&L: {}%", 
                                 alpacaPos.getTicker(), String.format("%.2f", alpacaPos.getProfitPct()));
                    }
                }

                // Construct and Broadcast Telemetry
                StarkTelemetry telemetry = StarkTelemetry.builder()
                    .totalEquity(equity)
                    .buyingPower(buyingPower)
                    .dailyChange(dailyChange)
                    .dailyChangePct(dailyChangePct)
                    .openPositions(activePositions)
                    .systemStatus(starkHealthService.getSystemStatus())
                    .build();

                messagingTemplate.convertAndSend("/topic/telemetry", telemetry);
                log.info("[STARK-LIVE] Telemetría cuántica enviada a /topic/telemetry. Equity: ${}", String.format("%.2f", equity));
            },
            error -> {
                log.error("[STARK-SENTINEL-ERROR] Falló la auditoría de telemetría: {}", error.getMessage());
                starkHealthService.reportError("Alpaca", error.getMessage());
            }
        );
    }
}
