package com.stark.analyzer.dto;

import lombok.Data;
import java.util.Date; // Using Date instead of LocalDateTime to match AnalysisResult

@Data
public class AnalysisSummary {
    private String id;
    private String ticker;
    private double sentiment_score;
    private Date createdAt;
}
