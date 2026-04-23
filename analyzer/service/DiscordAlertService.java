package com.stark.analyzer.service;

import com.stark.analyzer.dto.MarketScan;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;

/**
 * STARK Command Center: Discord Telemetry (v39.0)
 * Sends real-time institutional-grade alerts to project stakeholders.
 */
@Service
@Slf4j
public class DiscordAlertService {

    private final WebClient webClient;

    @Value("${discord.webhook.url}")
    private String webhookUrl;

    @Value("${discord.webhook.health.url}")
    private String healthWebhookUrl;

    public DiscordAlertService(WebClient.Builder webClientBuilder) {
        this.webClient = webClientBuilder.build();
    }

    public Mono<Void> sendAnomalyAlert(MarketScan scan, String momentum) {
        if (webhookUrl == null || webhookUrl.isEmpty()) {
            log.warn("[STARK-DISCORD] Webhook URL is missing. Skipping alert for {}.", scan.getTicker());
            return Mono.empty();
        }

        log.info("[STARK-DISCORD] Desplegando alerta de oportunidad para: {}", scan.getTicker());

        // Logic: Color Mapping (Hex to Decimal)
        // Green (IMPROVING): 5763719
        // Red (DETERIORATING): 15548997
        // Cyan (Default): 5814783
        int color = 5814783;
        String emoji = "⚪";

        if ("IMPROVING".equalsIgnoreCase(momentum)) {
            color = 5763719;
            emoji = "🟢";
        } else if ("DETERIORATING".equalsIgnoreCase(momentum)) {
            color = 15548997;
            emoji = "🔴";
        }

        Map<String, Object> embed = Map.of(
            "title", "🚨 [STARK ALERT] Oportunidad Detectada: " + scan.getTicker(),
            "description", "El radar autónomo ha validado un setup de alta convicción.",
            "color", color,
            "fields", List.of(
                Map.of("name", "OmniScore", "value", String.format("%.2f", scan.getOmniScore()), "inline", true),
                Map.of("name", "Momentum", "value", emoji + " " + momentum, "inline", true),
                Map.of("name", "Verdict", "value", "**" + scan.getVerdict() + "**", "inline", true),
                Map.of("name", "Precio Actual", "value", "$" + scan.getCurrentPrice(), "inline", true),
                Map.of("name", "Confianza", "value", String.format("%.1f / 10", scan.getConfidenceScore() / 10.0), "inline", true),
                Map.of("name", "Scan Time (Local)", "value", java.time.LocalDateTime.now().format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")), "inline", false)
            ),
            "footer", Map.of("text", "STARK Analyzer v39.0 | Cognitive Intelligence Unit")
        );

        Map<String, Object> payload = Map.of("embeds", List.of(embed));

        return webClient.post()
            .uri(webhookUrl)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(payload)
            .retrieve()
            .bodyToMono(Void.class)
            .doOnError(e -> log.error("[STARK-DISCORD-FAIL] Error al despachar alerta a Discord: {}", e.getMessage()))
            .onErrorResume(e -> Mono.empty());
    }

    public Mono<Void> sendHealthAlert(String system, String errorMessage) {
        System.out.println("[STARK-DEBUG] Enviando alerta de salud a: " + 
            (healthWebhookUrl != null && healthWebhookUrl.length() > 40 ? healthWebhookUrl.substring(0, 40) : healthWebhookUrl) + "...");
            
        if (healthWebhookUrl == null || healthWebhookUrl.isEmpty()) {
            return Mono.empty();
        }

        Map<String, Object> embed = Map.of(
            "title", "🚨 [STARK DIAGNOSTIC] System Degradation",
            "description", "**" + system + " API** ha reportado un fallo crítico.",
            "color", 16731469, // Stark Red (0xFF4D4D)
            "fields", List.of(
                Map.of("name", "Subsystem", "value", system, "inline", true),
                Map.of("name", "Status", "value", "OFFLINE 🔴", "inline", true),
                Map.of("name", "Error Trace", "value", "```" + errorMessage + "```", "inline", false),
                Map.of("name", "Detection Time", "value", java.time.LocalDateTime.now().format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")), "inline", false)
            ),
            "footer", Map.of("text", "STARK Diagnostics Unit v43.0")
        );

        Map<String, Object> payload = Map.of("embeds", List.of(embed));

        String maskedUrl = healthWebhookUrl.substring(0, 25) + "..." + healthWebhookUrl.substring(healthWebhookUrl.length() - 5);
        log.info("[STARK-DIAGNOSTIC] Dispatching Red Alert to: {}", maskedUrl);

        return webClient.post()
            .uri(healthWebhookUrl)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(payload)
            .retrieve()
            .bodyToMono(Void.class)
            .doOnError(e -> log.error("[STARK-DISCORD-FAIL] Error dispatching health alert: {}", e.getMessage()))
            .onErrorResume(e -> Mono.empty());
    }

    public Mono<Void> sendMessage(String text) {
        if (webhookUrl == null || webhookUrl.isEmpty()) return Mono.empty();
        Map<String, Object> payload = Map.of("content", text);
        return webClient.post()
            .uri(webhookUrl)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(payload)
            .retrieve()
            .bodyToMono(Void.class)
            .onErrorResume(e -> Mono.empty());
    }
}
