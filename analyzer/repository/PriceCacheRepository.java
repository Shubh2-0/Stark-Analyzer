package com.stark.analyzer.repository;

import com.google.cloud.spring.data.firestore.FirestoreReactiveRepository;
import com.stark.analyzer.dto.CompanyPriceCache;
import org.springframework.stereotype.Repository;

@Repository
public interface PriceCacheRepository extends FirestoreReactiveRepository<CompanyPriceCache> {
}
