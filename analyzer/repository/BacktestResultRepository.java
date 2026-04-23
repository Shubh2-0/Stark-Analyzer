package com.stark.analyzer.repository;

import com.google.cloud.spring.data.firestore.FirestoreReactiveRepository;
import com.stark.analyzer.dto.BacktestResult;
import org.springframework.stereotype.Repository;

@Repository
public interface BacktestResultRepository extends FirestoreReactiveRepository<BacktestResult> {
}
