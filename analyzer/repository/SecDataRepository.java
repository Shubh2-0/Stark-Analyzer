package com.stark.analyzer.repository;

import com.google.cloud.spring.data.firestore.FirestoreReactiveRepository;
import com.stark.analyzer.dto.SecDataEntity;
import org.springframework.stereotype.Repository;

@Repository
public interface SecDataRepository extends FirestoreReactiveRepository<SecDataEntity> {
}
