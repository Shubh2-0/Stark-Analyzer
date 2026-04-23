package com.stark.analyzer.repository;

import com.stark.analyzer.dto.MarketScan;
import com.google.cloud.spring.data.firestore.FirestoreReactiveRepository;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;

/**
 * Repositorio Reactivo para la colección 'market_scans'.
 */
@Repository
public interface MarketScanRepository extends FirestoreReactiveRepository<MarketScan> {
    /**
     * Recupera detecciones ordenadas por Confidence Score.
     */
    Flux<MarketScan> findAllByOrderByConfidenceScoreDesc();
}
