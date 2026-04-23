package com.stark.analyzer.repository;

import com.google.cloud.spring.data.firestore.FirestoreReactiveRepository;
import com.stark.analyzer.dto.AnalysisResult;
import org.springframework.stereotype.Repository;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@Repository
// Le decimos que maneje objetos AnalysisResult y que el ID es de tipo String
public interface AnalysisRepository extends FirestoreReactiveRepository<AnalysisResult> {
    // No tienes que escribir ni una línea de código SQL/NoSQL aquí. 
    // Spring Boot ya sabe cómo guardar, buscar y borrar.

    // Spring Data "escribe" la consulta a Firestore solo leyendo el nombre del método
    Flux<AnalysisResult> findByTickerOrderByCreatedAtDesc(String ticker);
    Mono<AnalysisResult> findTopByTickerOrderByCreatedAtDesc(String ticker);
}
