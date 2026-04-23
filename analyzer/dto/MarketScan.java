package com.stark.analyzer.dto;

import com.google.cloud.firestore.annotation.DocumentId;
import com.google.cloud.spring.data.firestore.Document;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.time.Instant;

/**
 * Modelo para las detecciones del Background Screener.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Document(collectionName = "market_scans")
public class MarketScan {

    @DocumentId
    private String ticker; // ID Único por Ticker (Sobrescritura)

    private double currentPrice;
    private double confidenceScore; // v14.1 Integrity
    private double omniScore;       // v14.1 AI Rating
    private double healthScore;
    private double trendScore;
    private double sentimentScore;
    private String verdict;
    private String reportText; // Almacena la narrativa completa de la IA
    private Instant timestamp;
    private String formattedTimestamp; // v42.1 Temporal Mapping
    private Instant expireAt; // TTL de 48 horas
}
