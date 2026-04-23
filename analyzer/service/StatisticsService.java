package com.stark.analyzer.service;

import com.stark.analyzer.dto.BacktestResult;
import com.stark.analyzer.repository.BacktestResultRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;

@Service
@RequiredArgsConstructor
@Slf4j
public class StatisticsService {

    private final BacktestResultRepository backtestResultRepository;

    public Mono<Map<String, Object>> getBacktestStatistics() {
        return backtestResultRepository.findAll()
                .collectList()
                .map(results -> {
                    // Mission 2: WinRate = (Successful Executed Trades / Total Executed Trades) * 100
                    List<BacktestResult> executedTrades = results.stream()
                            .filter(r -> "EXECUTED".equals(r.getExecutionStatus()) || r.getExecutionStatus() == null) // null for legacy
                            .toList();

                    long avoidedCount = results.stream()
                            .filter(r -> "AVOIDED".equals(r.getExecutionStatus()))
                            .count();

                    if (executedTrades.isEmpty()) {
                        return Map.of(
                                "winRate", 0.0,
                                "avgAlpha", 0.0,
                                "totalBacktests", results.size(),
                                "executedTrades", 0,
                                "avoidedTrades", avoidedCount
                        );
                    }

                    long successes = executedTrades.stream()
                            .filter(r -> r.getPredictionStatus() != null && r.getPredictionStatus().contains("SUCCESS"))
                            .count();
                    
                    double winRate = (double) successes / executedTrades.size() * 100;
                    double avgAlpha = executedTrades.stream()
                            .mapToDouble(BacktestResult::getActualRoi)
                            .average()
                            .orElse(0.0);

                    log.info("[STARK-STATS] Disciplined Stats: WinRate: {}%, Executed: {}, Avoided: {}", 
                            String.format("%.2f", winRate), executedTrades.size(), avoidedCount);

                    return Map.of(
                            "winRate", winRate,
                            "avgAlpha", avgAlpha,
                            "totalBacktests", results.size(),
                            "executedTrades", executedTrades.size(),
                            "avoidedTrades", avoidedCount
                    );
                });
    }
}
