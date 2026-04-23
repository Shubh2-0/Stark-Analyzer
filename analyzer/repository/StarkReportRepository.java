package com.stark.analyzer.repository;

import com.google.cloud.spring.data.firestore.FirestoreReactiveRepository;
import com.stark.analyzer.dto.StarkReport;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;

/**
 * Repositorio reactivo para 'El Diario Stark'.
 */
@Repository
public interface StarkReportRepository extends FirestoreReactiveRepository<StarkReport> {
    
    /**
     * Recupera el historial de reportes de una acción ordenados por fecha descendente.
     */
    /**
     * Recupera los últimos 10 reportes de la bóveda para el historial global.
     */
    /**
     * Recupera los últimos 10 reportes de la bóveda para el historial global.
     */
    Flux<StarkReport> findTop10ByOrderByTimestampDesc();
}
