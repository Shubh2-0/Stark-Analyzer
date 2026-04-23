package com.stark.analyzer.repository;

import com.google.cloud.spring.data.firestore.FirestoreReactiveRepository;
import com.stark.analyzer.dto.StarkPerformance;
import org.springframework.stereotype.Repository;

/**
 * Repositorio reactivo para la performance global STARK.
 */
@Repository
public interface StarkPerformanceRepository extends FirestoreReactiveRepository<StarkPerformance> {
}
