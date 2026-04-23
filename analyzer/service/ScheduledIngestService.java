package com.stark.analyzer.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.Arrays;
import java.util.List;

@Service
@Slf4j
public class ScheduledIngestService {

    private final FmpService fmpService;
    private final EmbeddingService embeddingService;
    private final DiscordAlertService discordAlertService;

    @Value("${stark.screener.tickers}")
    private String radarTickers;

    public ScheduledIngestService(FmpService fmpService, 
                                  EmbeddingService embeddingService, 
                                  DiscordAlertService discordAlertService) {
        this.fmpService = fmpService;
        this.embeddingService = embeddingService;
        this.discordAlertService = discordAlertService;
    }

    @Scheduled(cron = "0 0 0 * * SUN")
    public void runWeeklyIngest() {
        log.info("[STARK-MEMORY] Iniciando ciclo de nutrición autónoma dominical...");
        
        List<String> tickers = Arrays.asList(radarTickers.split(","));
        
        Flux.fromIterable(tickers)
            .flatMap(ticker -> {
                log.info("[STARK-MEMORY] Synchronizing Institutional Memory for {}...", ticker);
                return fmpService.fetchAndChunkLatestTranscripts(ticker)
                    .flatMapMany(Flux::fromIterable)
                    .flatMap(embeddingService::upsertChunk)
                    .then(Mono.just(ticker));
            })
            .collectList()
            .flatMap(list -> discordAlertService.sendMessage("✅ Stark Brain updated with latest Earnings Calls for: " + list))
            .subscribe();
    }

    public Mono<Void> updateMemoryForTicker(String ticker) {
        log.info("[STARK-MEMORY] Targeted update triggered for {}...", ticker);
        return fmpService.fetchAndChunkLatestTranscripts(ticker)
            .flatMapMany(Flux::fromIterable)
            .flatMap(embeddingService::upsertChunk)
            .then()
            .doOnSuccess(v -> log.info("[STARK-MEMORY] Targeted update complete for {}.", ticker))
            .doOnError(e -> log.error("[STARK-MEMORY] Targeted update failed for {}: {}", ticker, e.getMessage()));
    }
}
