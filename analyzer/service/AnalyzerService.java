package com.stark.analyzer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.LocalDate;
import java.time.temporal.ChronoUnit;

@Service
@Slf4j
@RequiredArgsConstructor
public class AnalyzerService {

    private final FmpService fmpService;
    private final ScheduledIngestService scheduledIngestService;
    private final EmbeddingService embeddingService;

    /**
     * Mission 2: Intelligent Trigger
     * Checks if memory is outdated and triggers a background update if necessary.
     */
    public Mono<Void> triggerSmartUpdate(String ticker) {
        return fmpService.isMemoryOutdated(ticker)
                .doOnNext(isOutdated -> {
                    if (Boolean.TRUE.equals(isOutdated)) {
                        log.info("[STARK-SMART-VERSIONING] Memory outdated for {}. Triggering background update.", ticker);
                        // Background update - do not block the main flow
                        scheduledIngestService.updateMemoryForTicker(ticker).subscribe();
                    } else {
                        log.info("[STARK-SMART-VERSIONING] Memory is already up to date for {}.", ticker);
                    }
                })
                .onErrorResume(e -> {
                    log.error("[STARK-SMART-VERSIONING] Error during version check for {}: {}", ticker, e.getMessage());
                    return Mono.empty();
                })
                .then();
    }

    /**
     * Mission 3: RAG Age Detection
     * Determines if the institutional memory is older than 3 months.
     */
    public Mono<String> getRagAgeStatus(String ticker) {
        return embeddingService.getLatestStoredDate(ticker)
                .map(date -> {
                    if (date.equals("N/A")) return "NONE";
                    try {
                        // FMP date format is usually YYYY-MM-DD HH:mm:ss
                        String datePart = date.contains(" ") ? date.split(" ")[0] : date;
                        LocalDate ragDate = LocalDate.parse(datePart);
                        long months = ChronoUnit.MONTHS.between(ragDate, LocalDate.now());
                        
                        log.info("[STARK-VERSIONING] RAG Age for {}: {} months (Stored: {})", ticker, months, date);
                        
                        if (months >= 3) {
                            return "OUTDATED_" + months + "_MONTHS";
                        }
                        return "FRESH";
                    } catch (Exception e) {
                        log.warn("[STARK-VERSIONING] Failed to parse RAG date: {}. Error: {}", date, e.getMessage());
                        return "FRESH"; // Assume fresh on error to avoid false flags
                    }
                });
    }
}
