package com.stark.analyzer.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class BacktestResponse {
    private String ticker;
    private String targetDate;
    private double historicalPrice;
    private double futurePrice;
    private double actualRoi;
    private String predictionStatus;
    private double sentimentScore;
    private double mathScore;
    private double aiScore;
    private String bullThesis;
    private String bearThesis;
    private String judgeVerdict;
    private String timeframe;
    private int exitDay;
    private double recommendedPositionSize;
    private String executionStatus; // EXECUTED, AVOIDED
}
