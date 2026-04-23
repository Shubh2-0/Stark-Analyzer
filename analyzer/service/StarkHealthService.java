package com.stark.analyzer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * STARK Health Service (v43.0)
 * Central diagnostic unit. Maintains live state of API dependencies and triggers alerts on degradation.
 */
@Service
@Slf4j
public class StarkHealthService {

    private final DiscordAlertService discordAlertService;
    private final SimpMessagingTemplate messagingTemplate;
    
    // Thread-safe map to store health status
    private final Map<String, String> systemStatus = new ConcurrentHashMap<>();

    public StarkHealthService(DiscordAlertService discordAlertService, SimpMessagingTemplate messagingTemplate) {
        this.discordAlertService = discordAlertService;
        this.messagingTemplate = messagingTemplate;
        // Initialize core dependencies to OK
        systemStatus.put("Gemini", "OK");
        systemStatus.put("Gemma", "OK");
        systemStatus.put("YahooFinance", "OK");
        systemStatus.put("Alpaca", "OK");
    }

    /**
     * Updates the status map, logs the failure, and dispatches a Red Alert.
     */
    public void reportError(String system, String errorMessage) {
        systemStatus.put(system, "FAIL");
        log.error("[STARK-DIAGNOSTIC-FAIL] {} API down: {}", system, errorMessage);
        
        // Dispatch specialized Red Alert asynchronously
        discordAlertService.sendHealthAlert(system, errorMessage).subscribe();

        // Immediate Telemetry Pulse (Mission 3)
        Map<String, Object> healthUpdate = new HashMap<>();
        healthUpdate.put("systemStatus", systemStatus);
        messagingTemplate.convertAndSend("/topic/telemetry", healthUpdate);
    }

    /**
     * Retrieves the current system status map.
     */
    public Map<String, String> getSystemStatus() {
        return systemStatus;
    }
}
