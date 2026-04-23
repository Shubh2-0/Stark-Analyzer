package com.stark.analyzer.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class StarkContextPayload {
    private String ticker;
    private double currentPrice;
    private double sma50;
    private double sma200;
    private double atr;
    private double entryPoint;     // Nuevo: Punto exacto de entrada
    
    // Niveles Calculados
    private double stopLoss;
    private double targetPrice;
    private double riskRewardRatio;
    private double riskAbs;
    private double profitAbs;
    
    // Inteligencia de Mercado
    private double confidenceScore;
    private double healthScore;    // Nuevo: Salud Fundamental
    private double trendScore;     // Nuevo: Tendencia Técnica
    private double sentimentScore; // Nuevo: Sentimiento/Volumen
    private Double futureSentimentScore; // Nuevo: Sentimiento proyectado (v60.0)
    private String growthGuidanceEstimate; // Nuevo: Estimación de crecimiento (v60.0)
    private double roeRaw;         // Nuevo: Persistencia para Veto (v16.2)
    private double dteRaw;         // Nuevo: Persistencia para Veto (v16.2)
    private double fcfRaw;         // Mission 1: SPDO FCF Veto persistence (v97.0)
    private String verdict;

    private double sectorPE;
    private double sectorROE;
    private boolean sectorDivergence;
    private String benchmarkTicker;
    private double benchmarkChange;
    private boolean bearishDivergence;
    private boolean macroRisk;
    private double macroRate; // Nuevo: Tasa US10Y (v10.0)
    private String macroVix;  // Nuevo: Volatilidad VIX
    private String macroSpyTrend; // Nuevo: Tendencia SPY
    private String nextEarningsDate; // Nuevo: Fecha de reporte
    private boolean earningsRisk;      // Nuevo: Flag de riesgo inminente
    private boolean isAutonomyMode;    // Nuevo: Flag de rescate de precio manual (v14.1)
    private double omniScore;          // Nuevo: Rating final desacoplado (v14.1)
    private boolean isStarkAnomaly;    // Nuevo: Flag de divergencia extrema (v15.0)
    
    // Engine State Persistence (v28.0)
    private double macdLine;
    private double macdSignal;
    private double rsi;
    private java.util.Map<String, String> volumeMetrics;
    
    // Contexto
    private String sector;
    private String overview;
    private String news;
    private String timeframe; // Nuevo: Horizonte de inversión (SHORT, MID, LONG)
    private java.util.List<String> systemLogs; // Telemetría de diagnóstico (v6.0)

    // Alternative Data (Alt-Data v50.0)
    private String netInsiderBalance;
    private String putCallRatio;
    private String institutionalOwnership;

    // Cognitive Memory (v37.0)
    private Double previousSentimentScore;
    private String previousNarrative;
    private String sentimentMomentum;
    private double aiConfidenceScore; // Mission 1: AI Confidence (0-10)
    private boolean isInstitutionalAbsorption; // Mission 3: Wyckoff Bypass Flag
    private boolean isCapitulationMode;        // v99.0: Blood in the Streets Protocol active
    private boolean isDegradedData;            // v102.0: Flag for synthesized/fallback metrics
}
