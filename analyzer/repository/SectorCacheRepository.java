package com.stark.analyzer.repository;

import com.google.cloud.spring.data.firestore.FirestoreReactiveRepository;
import com.stark.analyzer.dto.SectorPriceCache;
import reactor.core.publisher.Mono;

public interface SectorCacheRepository extends FirestoreReactiveRepository<SectorPriceCache> {
    Mono<SectorPriceCache> findByTicker(String ticker);
}
