package com.stark.analyzer.controller;

import com.stark.analyzer.service.EmbeddingService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping("/api/v1/system")
@Slf4j
public class SystemController {

    private final EmbeddingService embeddingService;

    public SystemController(EmbeddingService embeddingService) {
        this.embeddingService = embeddingService;
    }

    @PostMapping("/memory/prune")
    public Mono<String> pruneMemory() {
        log.info("[STARK-SYS] Iniciando depuración manual de memoria temporal...");
        return embeddingService.pruneOldMemory()
                .then(Mono.just("Pruning task dispatched successfully. Memory pollution cleared."));
    }
}
