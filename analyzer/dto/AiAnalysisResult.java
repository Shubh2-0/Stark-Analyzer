package com.stark.analyzer.dto;

public record AiAnalysisResult(
    double sentimentScore, 
    String narrative, 
    String bullThesis, 
    String bearThesis, 
    String judgeVerdict, 
    String recommendedTimeframe,
    Double futureSentimentScore,
    String growthGuidanceEstimate,
    double aiConfidenceScore
) {}
