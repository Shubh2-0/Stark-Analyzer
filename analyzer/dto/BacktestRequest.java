package com.stark.analyzer.dto;

import lombok.Data;
import java.time.LocalDate;

@Data
public class BacktestRequest {
    private String ticker;
    @com.fasterxml.jackson.annotation.JsonFormat(pattern = "yyyy-M-d")
    private LocalDate date;
    private String timeframe; // SHORT, MID, LONG
}
