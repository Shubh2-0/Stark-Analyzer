package com.stark.analyzer.service;

import org.springframework.stereotype.Component;
import java.util.HashMap;
import java.util.Map;

@Component
public class SectorBenchmarkMapper {

    private static final Map<String, String> SECTOR_MAP = new HashMap<>();

    static {
        // Mapeo Institucional basado en SPDR Sector ETFs
        SECTOR_MAP.put("Technology", "XLK");
        SECTOR_MAP.put("Information Technology", "XLK");
        SECTOR_MAP.put("Semiconductors", "SMH");
        SECTOR_MAP.put("Financial Services", "XLF");
        SECTOR_MAP.put("Financials", "XLF");
        SECTOR_MAP.put("Healthcare", "XLV");
        SECTOR_MAP.put("Health Care", "XLV");
        SECTOR_MAP.put("Energy", "XLE");
        SECTOR_MAP.put("Consumer Discretionary", "XLY");
        SECTOR_MAP.put("Consumer Cyclical", "XLY");
        SECTOR_MAP.put("Industrials", "XLI");
        SECTOR_MAP.put("Materials", "XLB");
        SECTOR_MAP.put("Real Estate", "XLRE");
        SECTOR_MAP.put("Utilities", "XLU");
        SECTOR_MAP.put("Communication Services", "XLC");
    }

    public String getBenchmarkTicker(String sector) {
        if (sector == null) return "SPY";
        
        // Manejo especial para Tickers de semiconductores si el sector es ambiguo (ej. NVDA)
        // (Esto se puede expandir si es necesario)
        
        return SECTOR_MAP.getOrDefault(sector, "SPY"); // Fallback institucional SPY
    }
}
