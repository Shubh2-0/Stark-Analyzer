package com.stark.analyzer.repository;

import com.google.cloud.spring.data.firestore.FirestoreReactiveRepository;
import com.stark.analyzer.dto.CompanyOverviewCache;
import org.springframework.stereotype.Repository;

@Repository
public interface OverviewCacheRepository extends FirestoreReactiveRepository<CompanyOverviewCache> {
}
