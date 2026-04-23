package com.stark.analyzer.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonSetter;
import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.databind.JsonNode;
import lombok.Data;
import java.util.ArrayList;
import java.util.List;

@Data
@JsonIgnoreProperties(ignoreUnknown = true)
public class FundamentalMetrics {
    private boolean isDegraded; // v102.0: Flag for synthesized/fallback data

    @JsonProperty("PERatio")
    @JsonAlias({"peBasicExclExtraTTM", "peRatioTTM", "trailingPE", "peRatio"})
    private String pe;

    @JsonProperty("PriceToBookRatio")
    @JsonAlias({"pbQuarterly", "priceToBookRatioTTM", "priceToBook"})
    private String pb;

    @JsonProperty("ReturnOnEquityTTM")
    @JsonAlias({"roe", "roeTTM", "returnOnEquityTTM", "returnOnEquity", "returnOnEquityAnnual"})
    private double roe;

    @JsonProperty("ProfitMargin")
    @JsonAlias({"netProfitMarginTTM", "profitMargin"})
    private double profitMargin;

    @JsonProperty("EPS")
    @JsonAlias({"epsExclExtraItemsTTM", "epsTTM", "trailingEps", "eps", "epsBasicExclExtraItemsTTM", "epsActual"})
    private double eps;

    @JsonProperty("DividendYield")
    @JsonAlias({"dividendYield", "dividendYieldTTM", "yield", "dividendYieldIndicatedAnnual"})
    private double dividendYield;

    @JsonProperty("OperatingMarginTTM")
    @JsonAlias({"operatingMarginTTM", "operatingMargin", "ebitMargin"})
    private double operatingMargin;

    // Métricas adicionales solicitadas
    @JsonProperty("DebtToEquity")
    @JsonAlias({"debtEquityTTM", "debtToEquity", "totalDebtToEquity", "debtToEquityTTM", "longTermDebt/equityAnnual", "totalDebt/totalEquityAnnual"})
    private double debtToEquity;

    @JsonProperty("FreeCashFlow")
    @JsonAlias({"freeCashFlowTTM", "freeCashFlow", "operatingCashFlowTTM", "operatingCashFlow", "cashFlowPerShareAnnual"})
    private double freeCashFlow;

    @JsonProperty("Beta")
    @JsonAlias({"beta"})
    private double beta;

    @JsonProperty("PriceToBook")
    @JsonAlias({"priceToBookRatioTTM", "priceToBook", "pbQuarterly"})
    private double priceToBook;

    // --- SERIES HISTÓRICAS (Protocolo v11.0 Deep Pruning) ---
    
    @Data
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class MetricPoint {
        private String period;
        private double v;

        public MetricPoint() {}

        @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
        public MetricPoint(Double v) {
            this.v = v != null ? v : 0.0;
            this.period = "CURRENT";
        }
    }

    @JsonProperty("peTTM")
    @JsonAlias({"peSeries", "peHistory"})
    @JsonFormat(with = JsonFormat.Feature.ACCEPT_SINGLE_VALUE_AS_ARRAY)
    private List<MetricPoint> peSeries;

    @JsonProperty("roeTTM")
    @JsonAlias({"roeSeries", "roeHistory"})
    @JsonFormat(with = JsonFormat.Feature.ACCEPT_SINGLE_VALUE_AS_ARRAY)
    private List<MetricPoint> roeSeries;

    @JsonProperty("pb")
    @JsonAlias({"pbSeries", "pbHistory"})
    @JsonFormat(with = JsonFormat.Feature.ACCEPT_SINGLE_VALUE_AS_ARRAY)
    private List<MetricPoint> pbSeries;

    @JsonProperty("fcf")
    @JsonAlias({"fcfSeries", "fcfHistory"})
    @JsonFormat(with = JsonFormat.Feature.ACCEPT_SINGLE_VALUE_AS_ARRAY)
    private List<MetricPoint> fcfSeries;

    @JsonProperty("debtToEquity")
    @JsonAlias({"dteSeries", "debtToEquityHistory"})
    @JsonFormat(with = JsonFormat.Feature.ACCEPT_SINGLE_VALUE_AS_ARRAY)
    private List<MetricPoint> dteSeries;

    @JsonProperty("longTermDebtTotalAsset")
    @JsonAlias({"longTermDebtTotalAsset", "longtermDebtTotalAsset"})
    @JsonFormat(with = JsonFormat.Feature.ACCEPT_SINGLE_VALUE_AS_ARRAY)
    private List<MetricPoint> longtermDebtTotalAsset;

    @JsonProperty("longTermDebtTotalCapital")
    @JsonAlias({"longTermDebtTotalCapital", "longtermDebtTotalCapital"})
    @JsonFormat(with = JsonFormat.Feature.ACCEPT_SINGLE_VALUE_AS_ARRAY)
    private List<MetricPoint> longtermDebtTotalCapital;

    // --- SETTERS HÍBRIDOS (Resiliencia v12.0) ---

    @JsonSetter("peTTM")
    private void peSeriesMapping(JsonNode node) { this.peSeries = mapNodeToList(node); }

    @JsonSetter("roeTTM")
    private void roeSeriesMapping(JsonNode node) { this.roeSeries = mapNodeToList(node); }

    @JsonSetter("pb")
    private void pbSeriesMapping(JsonNode node) { this.pbSeries = mapNodeToList(node); }

    @JsonSetter("fcf")
    private void fcfSeriesMapping(JsonNode node) { this.fcfSeries = mapNodeToList(node); }

    @JsonSetter("debtToEquity")
    private void dteSeriesMapping(JsonNode node) { this.dteSeries = mapNodeToList(node); }

    @JsonSetter("longTermDebtTotalAsset")
    private void ltdAssetMapping(JsonNode node) { this.longtermDebtTotalAsset = mapNodeToList(node); }

    @JsonSetter("longTermDebtTotalCapital")
    private void ltdCapitalMapping(JsonNode node) { this.longtermDebtTotalCapital = mapNodeToList(node); }

    private List<MetricPoint> mapNodeToList(JsonNode node) {
        List<MetricPoint> list = new ArrayList<>();
        if (node.isArray()) {
            for (JsonNode item : node) {
                MetricPoint p = new MetricPoint();
                p.setPeriod(item.path("period").asText("N/A"));
                p.setV(item.path("v").asDouble(0.0));
                list.add(p);
            }
        } else if (node.isNumber() || node.isTextual()) {
            MetricPoint p = new MetricPoint();
            p.setPeriod("CURRENT");
            p.setV(node.asDouble(0.0));
            list.add(p);
        }
        return list;
    }
}
