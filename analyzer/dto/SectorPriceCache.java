package com.stark.analyzer.dto;

import com.google.cloud.firestore.annotation.DocumentId;
import com.google.cloud.spring.data.firestore.Document;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Document(collectionName = "sector_metrics_cache")
public class SectorPriceCache {

    @DocumentId
    private String ticker; // Ej: XLK, SMH, SPY
    
    private double priceChangePercent;
    private double averagePE;
    private double averageROE;
    private Instant timestamp;
}
