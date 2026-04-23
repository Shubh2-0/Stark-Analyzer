package com.stark.analyzer.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class BacktestTrade {
    private String ticker;
    private String entryDate;
    private double entryPrice;
    private String exitDate;
    private double exitPrice;
    private double profitPct;
    private String exitReason; // TARGET_HIT, STOP_LOSS, END_OF_DATA
    private double entryScore;
    private double targetLevel;
    private double stopLevel;
    private double shares;
    private int entryIndex;
    private boolean scaledOut = false;
    private double T1ProfitPct = 0.0;
}
