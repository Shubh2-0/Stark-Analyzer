package com.stark.analyzer.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class ChartDataPoint {
    private Long time; // Unix timestamp en segundos
    private Double open;
    private Double high;
    private Double low;
    private Double close;
    private Long value; // Volumen
    private Double sma50; // Media Móvil Simple de 50 días (Backend Calculated)
}
