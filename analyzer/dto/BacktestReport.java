package com.stark.analyzer.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class BacktestReport {
    private String ticker;
    private double initialCapital;
    private double finalCapital;
    private double totalReturnPct;
    private double winRatePct;
    private double maxDrawdownPct;
    private int totalTrades;
    private List<BacktestTrade> trades;
}
