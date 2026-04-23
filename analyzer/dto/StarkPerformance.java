package com.stark.analyzer.dto;

import com.google.cloud.firestore.annotation.DocumentId;
import com.google.cloud.spring.data.firestore.Document;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * Persistencia de Performance Global del Motor STARK (v40.1)
 * Almacena estadísticas agregadas para el modelo Bayesian Kelly.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Document(collectionName = "stark_performance_vault")
public class StarkPerformance {

    @DocumentId
    private String id; // Ej: "GLOBAL_PERFORMANCE"

    private int wonTrades;
    private int closedTrades;
    private double sumWinPct;
    private double sumLossPct;
    private Instant lastUpdated;
}
