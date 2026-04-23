package com.stark.analyzer.dto;

import com.google.cloud.firestore.annotation.DocumentId;
import com.google.cloud.spring.data.firestore.Document;
import lombok.Data;
import java.time.Instant;

/**
 * Modelo para 'El Diario Stark' - Persistencia de reportes históricos.
 */
@Data
@Document(collectionName = "stark_analysis_vault")
public class StarkReport {
    
    @DocumentId
    private String id; // Ticker como ID único para sobrescritura
    
    private String ticker;
    private double currentPrice;
    private double volumeRatio;
    private double ratingScore; // v4.0 Premium Decimal
    private double confidenceScore;
    private double aiConfidenceScore; // Mission 1: AI Confidence (0-10)
    private String verdict;
    private double sentimentScore; // v7.0 Cache Support
    private Double futureSentimentScore; // v60.0 Forward Support
    private String growthGuidanceEstimate; // v60.0 Forward Support
    private double entryPoint;
    private double stopLoss;
    private double targetPrice;
    private String reportText;
    private Instant timestamp;
    private String formattedTimestamp; // v42.1 Temporal Mapping
    private Instant expireAt; // Campo para TTL (borrado automático en 48h)
}
