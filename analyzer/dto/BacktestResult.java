package com.stark.analyzer.dto;

import com.google.cloud.firestore.annotation.DocumentId;
import com.google.cloud.spring.data.firestore.Document;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Document(collectionName = "backtest_results")
public class BacktestResult {
    @DocumentId
    private String id;
    private String ticker;
    private String targetDate;
    private double historicalPrice;
    private double futurePrice;
    private double actualRoi;
    private String predictionStatus; // BULL SUCCESS, BEAR SUCCESS, HOLD SUCCESS, FAIL
    private double sentimentScore;
    private String timeframe;
    private Instant timestamp;
    private double recommendedPositionSize;
    private String executionStatus; // EXECUTED, AVOIDED
}
