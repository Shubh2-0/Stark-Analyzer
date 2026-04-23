package com.stark.analyzer.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.stark.analyzer.dto.ChartDataPoint;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;

@Service
@Slf4j
@RequiredArgsConstructor
public class StarkDataHydrator {

    private final YahooFinanceService yahooFinanceService;
    private final FundamentalDataService fundamentalDataService;
    private final ObjectMapper objectMapper;

    private static final String DATA_DIR = "backend/src/main/resources/historical_data";

    public void hydrateHistoricalData(List<String> tickers, String range, String interval, boolean forceUpdate) {
        log.info("[STARK-HYDRATOR] Iniciando hidratación de datos para {} tickers. Rango: {}, Intervalo: {}", 
                 tickers.size(), range, interval);

        try {
            // --- DIRECTORY SHIELD (v16.5) ---
            Path path = Paths.get(DATA_DIR);
            if (!Files.exists(path)) {
                Files.createDirectories(path);
                log.info("[STARK-HYDRATOR] Directorio historical_data creado físicamente.");
            }

            for (String ticker : tickers) {
                String fileName = String.format("%s_%s_%s.json", ticker, range, interval);
                File file = new File(DATA_DIR, fileName);
                File fundFile = new File(DATA_DIR, ticker + "_fundamentals.json");

                // Hydrate Chart Data
                if (!file.exists() || forceUpdate) {
                    log.info("[STARK-HYDRATOR] Descargando datos históricos para {}...", ticker);
                    
                    yahooFinanceService.getHistoricalData(ticker, range, interval)
                            .flatMap(data -> {
                                if (data.isEmpty()) {
                                    log.warn("[STARK-HYDRATOR] No se obtuvieron datos para {}.", ticker);
                                    return Mono.empty();
                                }
                                try {
                                    objectMapper.writeValue(file, data);
                                    log.info("[STARK-HYDRATOR] {} guardado exitosamente ({} puntos).", ticker, data.size());
                                } catch (Exception e) {
                                    log.error("[STARK-HYDRATOR] Error guardando JSON para {}: {}", ticker, e.getMessage());
                                }
                                return Mono.empty();
                            })
                            .block(); 
                } else {
                    log.info("[STARK-HYDRATOR] Skipping chart data for {}: Local copy exists.", ticker);
                }

                // --- FUNDAMENTAL LAKE (Patch v18.0) ---
                if (!fundFile.exists() || forceUpdate) {
                    log.info("[STARK-HYDRATOR] Capturando fundamentales para {}...", ticker);
                    try {
                        com.stark.analyzer.dto.FundamentalMetrics metrics = fundamentalDataService.fetchFundamentals(ticker);
                        objectMapper.writeValue(fundFile, metrics);
                        log.info("[STARK-HYDRATOR] Fundamentales de {} guardados exitosamente.", ticker);
                    } catch (Exception e) {
                        log.error("[STARK-HYDRATOR] Error guardando fundamentales para {}: {}", ticker, e.getMessage());
                    }
                } else {
                    log.info("[STARK-HYDRATOR] Skipping fundamentals for {}: Local copy exists.", ticker);
                }

                // --- ANTI-BAN DELAY (v16.5) ---
                log.debug("[STARK-HYDRATOR] Aplicando delay de 1.5s...");
                Thread.sleep(1500);
            }
            log.info("[STARK-HYDRATOR] Protocolo de hidratación finalizado.");

        } catch (Exception e) {
            log.error("[STARK-HYDRATOR] Fallo crítico durante la hidratación: {}", e.getMessage(), e);
        }
    }
}
