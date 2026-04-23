package com.stark.analyzer.controller;

import com.stark.analyzer.dto.BacktestRequest;
import com.stark.analyzer.dto.BacktestResponse;
import com.stark.analyzer.service.BacktestService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping("/api/v1/system/backtest")
@RequiredArgsConstructor
@Slf4j
public class BacktestController {

    private final BacktestService backtestService;

    @PostMapping
    public Mono<BacktestResponse> runBacktest(@RequestBody BacktestRequest request) {
        log.info("[STARK-ORACLE] Time travel successful. Analyzing {} context for {} with timeframe {}...", 
                request.getTicker(), request.getDate(), request.getTimeframe());
        return backtestService.simulatePastAnalysis(request.getTicker(), request.getDate(), request.getTimeframe())
                .doOnError(e -> log.error("[STARK-ORACLE-FAIL] Backtest failed for {}: {}", request.getTicker(), e.getMessage()));
    }

    @GetMapping("/stats")
    public Mono<java.util.Map<String, Object>> getBacktestStats() {
        return backtestService.getStats();
    }
    @PostMapping("/reset")
    public Mono<Void> resetStats() {
        log.warn("[STARK-SYSTEM] Request to wipe Oracle history received.");
        return backtestService.resetStats();
    }
}
