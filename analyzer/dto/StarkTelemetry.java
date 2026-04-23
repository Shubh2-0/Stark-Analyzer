package com.stark.analyzer.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;
import java.util.Map;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class StarkTelemetry {
    private double totalEquity;
    private double buyingPower;
    private double dailyChange;
    private double dailyChangePct;
    private List<AlpacaPosition> openPositions;
    private Map<String, String> systemStatus;
}
