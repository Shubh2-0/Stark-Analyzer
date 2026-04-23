package com.stark.analyzer.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class AlpacaPosition {
    private String ticker;
    private double entryPrice;
    private double currentPrice;
    private double profitPct;
    private double profitDollar;
}
