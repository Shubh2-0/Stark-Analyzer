package com.stark.analyzer.controller;

import com.stark.analyzer.dto.ChartDataPoint;
import com.stark.analyzer.service.YahooFinanceService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import com.stark.analyzer.repository.MarketScanRepository;
import com.stark.analyzer.repository.StarkReportRepository;

import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.util.List;

@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
@Slf4j
public class MarketDataController {

    private final YahooFinanceService yahooFinanceService;
    private final MarketScanRepository marketScanRepository;
    private final StarkReportRepository starkReportRepository;

    @GetMapping("/v1/analyzer/chart-data/{ticker}")
    public Mono<List<ChartDataPoint>> getChartData(
            @PathVariable String ticker,
            @RequestParam(defaultValue = "1mo") String range) {
        log.info("Endpoint invocado: Obtener datos de mercado para {} con rango {}", ticker, range);
        return yahooFinanceService.getHistoricalData(ticker.toUpperCase(), range);
    }

    @DeleteMapping("/scans/{id}")
    public Mono<Void> deleteScan(@PathVariable String id) {
        log.info("[STARK-API] Intentando eliminar registro con ID: {}", id);
        return marketScanRepository.deleteById(id);
    }

    @DeleteMapping("/scans/all")
    public Mono<Void> purgeRadar() {
        log.info("[STARK-API] PURGE: Limpiando radar de oportunidades por completo.");
        return marketScanRepository.deleteAll();
    }
}
