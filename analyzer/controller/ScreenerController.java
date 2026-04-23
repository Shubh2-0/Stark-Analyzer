package com.stark.analyzer.controller;

import com.stark.analyzer.task.MarketScreenerTask;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.concurrent.CompletableFuture;

/**
 * Controller for managing autonomous market screening operations.
 */
@RestController
@RequestMapping("/api/screener")
@CrossOrigin(origins = "http://localhost:3000")
@RequiredArgsConstructor
@Slf4j
public class ScreenerController {

    private final MarketScreenerTask marketScreenerTask;

    @PostMapping("/force")
    public ResponseEntity<String> triggerForcedScan() {
        log.info("[STARK-API] Gatillo manual detectado. Iniciando barrido de mercado...");
        
        // Ejecutamos en un hilo separado para no bloquear la respuesta del navegador
        CompletableFuture.runAsync(() -> {
            try {
                marketScreenerTask.runForcedScan();
            } catch (Exception e) {
                log.error("[STARK-API-FAIL] Error en escaneo forzado asíncrono: {}", e.getMessage());
            }
        });

        return ResponseEntity.ok("Protocolo Stark Quantum Iniciado. Revisa Discord para telemetría.");
    }
}
