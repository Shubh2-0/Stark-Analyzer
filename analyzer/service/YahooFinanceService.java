package com.stark.analyzer.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.stark.analyzer.dto.ChartDataPoint;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Service
@Slf4j
public class YahooFinanceService {
    private final WebClient webClient;
    private final StarkHealthService starkHealthService;

    public YahooFinanceService(WebClient.Builder webClientBuilder, StarkHealthService starkHealthService) {
        this.starkHealthService = starkHealthService;
        this.webClient = webClientBuilder
                .baseUrl("https://query1.finance.yahoo.com")
                .defaultHeader("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36")
                .defaultHeader("Accept", "*/*")
                .defaultHeader("Origin", "https://finance.yahoo.com")
                .defaultHeader("Referer", "https://finance.yahoo.com/")
                .defaultHeader("Accept-Language", "en-US,en;q=0.9")
                .build();
    }

    public Mono<List<ChartDataPoint>> getHistoricalData(String ticker, String range) {
        // Mapear el rango al mejor intervalo para visualización (v4.5)
        String interval = switch (range.toLowerCase()) {
            case "1d" -> "5m";
            case "5d" -> "15m";
            case "1mo" -> "1h"; 
            case "6mo" -> "1d"; 
            case "ytd", "1y" -> "1d";
            default -> "1d";
        };

        return getHistoricalData(ticker, range, interval);
    }

    public Mono<List<ChartDataPoint>> getHistoricalData(String ticker, String range, String interval) {
        log.info("Consultando datos reales en Yahoo: Ticker={}, Range={}, Interval={}", ticker, range, interval);
        String url = "/v8/finance/chart/" + ticker + "?range=" + range + "&interval=" + interval;
        
        return executeChartRequest(url, ticker);
    }

    public Mono<List<ChartDataPoint>> getHistoricalDataByPeriod(String ticker, long period1, long period2, String interval) {
        log.info("[STARK-YAHOO-PERIOD] Ticker={}, Period1={}, Period2={}, Interval={}", ticker, period1, period2, interval);
        String url = String.format("/v8/finance/chart/%s?period1=%d&period2=%d&interval=%s", ticker, period1, period2, interval);
        
        return executeChartRequest(url, ticker);
    }

    private Mono<List<ChartDataPoint>> executeChartRequest(String url, String ticker) {
        return webClient.get()
                .uri(url)
                .retrieve()
                .bodyToMono(JsonNode.class)
                .map(this::mapToChartDataPoints)
                .map(list -> {
                    // Ordenamiento estricto por Long para evitar saltos visuales
                    list.sort(java.util.Comparator.comparingLong(ChartDataPoint::getTime));
                    return list;
                })
                .doOnSuccess(data -> log.info("Datos históricos recuperados para {}: {} puntos", ticker, data.size()))
                .doOnError(error -> {
                    if (error instanceof org.springframework.web.reactive.function.client.WebClientResponseException.NotFound) {
                        log.warn("[STARK-RECOVERY] [WARN] Ticker {} not found on Yahoo Chart API. Attempting fallback or marking as N/A.", ticker);
                    } else {
                        starkHealthService.reportError("YahooFinance", error.getMessage());
                    }
                })
                .onErrorResume(error -> {
                    if (!(error instanceof org.springframework.web.reactive.function.client.WebClientResponseException.NotFound)) {
                        log.error("Error al consultar Yahoo Finance para {}: {}", ticker, error.getMessage());
                    }
                    return Mono.just(new ArrayList<>());
                });
    }

    private List<ChartDataPoint> mapToChartDataPoints(JsonNode root) {
        List<ChartDataPoint> points = new ArrayList<>();
        try {
            JsonNode result = root.path("chart").path("result").get(0);
            if (result == null || result.isMissingNode()) {
                log.warn("Yahoo Finance devolvió result null. Verifica ticker/rango.");
                return points;
            }

            JsonNode timestamps = result.path("timestamp");
            JsonNode indicators = result.path("indicators").path("quote").get(0);
            if (indicators == null || indicators.isMissingNode()) {
                log.warn("Yahoo Finance no devolvió indicadores (quote).");
                return points;
            }

            JsonNode opens = indicators.path("open");
            JsonNode highs = indicators.path("high");
            JsonNode lows = indicators.path("low");
            JsonNode closes = indicators.path("close");
            JsonNode volumes = indicators.path("volume");

            log.info("Total timestamps de Yahoo: {}", timestamps.size());

            for (int i = 0; i < timestamps.size(); i++) {
                // Validacion estricta: omitir CUALQUIER punto con campo nulo
                if (opens.get(i) == null || opens.get(i).isNull()) continue;
                if (highs.get(i) == null || highs.get(i).isNull()) continue;
                if (lows.get(i) == null || lows.get(i).isNull()) continue;
                if (closes.get(i) == null || closes.get(i).isNull()) continue;

                // Yahoo entrega SEGUNDOS Unix (10 digitos). NO multiplicar por 1000.
                long unixSeconds = timestamps.get(i).asLong();


                ChartDataPoint point = new ChartDataPoint(
                        unixSeconds,
                        opens.get(i).asDouble(),
                        highs.get(i).asDouble(),
                        lows.get(i).asDouble(),
                        closes.get(i).asDouble(),
                        volumes.get(i) != null && !volumes.get(i).isNull() ? volumes.get(i).asLong() : 0L,
                        null
                );
                points.add(point);
            }

            log.info("Puntos validos mapeados: {}/{}", points.size(), timestamps.size());

        } catch (Exception e) {
            log.error("Error de mapeo en YahooFinanceService: {}", e.getMessage(), e);
        }
        return points;
    }
    // ==========================================================
    // --- VOLUME PROTOCOL v2.1: Institutional RVOL + Intra-Bar Context ---
    // ==========================================================
    public Map<String, String> calculateVolumeMetrics(List<ChartDataPoint> points) {
        if (points == null || points.size() < 2) {
            return Map.of("volActual", "0", "volBaseline20", "0", "volRatio", "0.0", "volDirection", "NEUTRAL");
        }

        // 1. Current Volume and Bar Details
        ChartDataPoint today = points.get(points.size() - 1);
        long volActual = today.getValue();
        double currentHigh = today.getHigh();
        double currentLow = today.getLow();
        double currentClose = today.getClose();
        
        if (volActual <= 0 && points.size() > 2) {
            volActual = points.get(points.size() - 2).getValue();
        }

        // 2. Extract 20-day window for Median
        int sampleSize = Math.min(20, points.size());
        List<Long> recentVolumes = new java.util.ArrayList<>();
        for (int i = points.size() - sampleSize; i < points.size(); i++) {
            long v = points.get(i).getValue();
            if (v > 0) recentVolumes.add(v);
        }

        // 3. Robust Statistic: The MEDIAN (Immune to single-day block trade spikes)
        long volBaseline20 = 0;
        if (!recentVolumes.isEmpty()) {
            java.util.Collections.sort(recentVolumes);
            int mid = recentVolumes.size() / 2;
            if (recentVolumes.size() % 2 == 0) {
                volBaseline20 = (recentVolumes.get(mid - 1) + recentVolumes.get(mid)) / 2;
            } else {
                volBaseline20 = recentVolumes.get(mid);
            }
        }

        // 4. Calculate RVOL (Relative Volume)
        double volRatio = volBaseline20 > 0 ? (double) volActual / volBaseline20 : 0.0;
        
        // 5. [ORACLE PATCH]: Intra-Bar Directional Conviction (True Wyckoff)
        String volDirection = "NEUTRAL";
        double dailyRange = currentHigh - currentLow;
        if (dailyRange > 0) {
            double closePosition = (currentClose - currentLow) / dailyRange;
            
            if (closePosition > 0.65) {
                volDirection = "BULLISH"; // Closed in upper third (Demand absorbed supply)
            } else if (closePosition < 0.35) {
                volDirection = "BEARISH"; // Closed in lower third (Supply overwhelmed demand)
            }
        }

        return Map.of(
            "volActual", String.valueOf(volActual),
            "volBaseline20", String.valueOf(volBaseline20),
            "volRatio", String.format(java.util.Locale.US, "%.2f", volRatio),
            "volDirection", volDirection
        );
    }

    /**
     * Calcula el Average True Range (ATR) de 14 periodos para el Protocolo Platinum.
     */
    public double calculateATR(List<ChartDataPoint> points) {
        if (points == null || points.size() < 2) return 0.0;
        
        // TR = max(high-low, abs(high-prevClose), abs(low-prevClose))
        int sampleSize = Math.min(14, points.size() - 1);
        double trSum = 0;
        
        for (int i = points.size() - sampleSize; i < points.size(); i++) {
            ChartDataPoint current = points.get(i);
            ChartDataPoint prev = points.get(i - 1);
            
            double hl = current.getHigh() - current.getLow();
            double hpc = Math.abs(current.getHigh() - prev.getClose());
            double lpc = Math.abs(current.getLow() - prev.getClose());
            
            double tr = Math.max(hl, Math.max(hpc, lpc));
            trSum += tr;
        }
        
        return trSum / sampleSize;
    }

    /**
     * Calcula el Relative Strength Index (RSI) de 14 periodos.
     */
    public double calculateRSI(List<ChartDataPoint> points) {
        if (points == null || points.size() < 15) return 50.0; // Neutral por defecto

        double totalGain = 0;
        double totalLoss = 0;

        // Calcular cambios iniciales
        for (int i = points.size() - 14; i < points.size(); i++) {
            double change = points.get(i).getClose() - points.get(i - 1).getClose();
            if (change > 0) totalGain += change;
            else totalLoss += Math.abs(change);
        }

        double avgGain = totalGain / 14;
        double avgLoss = totalLoss / 14;

        if (avgLoss == 0) return 100.0;
        double rs = avgGain / avgLoss;
        return 100.0 - (100.0 / (1.0 + rs));
    }

    /**
     * Calcula la Media Móvil Simple (SMA) para un periodo dado.
     */
    public double calculateSMA(List<ChartDataPoint> points, int period) {
        if (points == null || points.size() < period) {
            return points != null && !points.isEmpty() ? points.get(points.size() - 1).getClose() : 0.0;
        }
        double sum = 0;
        for (int i = points.size() - period; i < points.size(); i++) {
            sum += points.get(i).getClose();
        }
        return sum / period;
    }

    /**
     * Calcula la Media Móvil Exponencial (EMA). (v6.0)
     */
    public double calculateEMA(List<Double> data, int period) {
        if (data == null || data.size() < period) return 0.0;
        
        double multiplier = 2.0 / (period + 1);
        double ema = 0;
        for (int i = 0; i < period; i++) {
            ema += data.get(i);
        }
        ema /= period;
        
        for (int i = period; i < data.size(); i++) {
            ema = (data.get(i) - ema) * multiplier + ema;
        }
        return ema;
    }

    /**
     * Calcula el MACD (12, 26, 9) localmente. (v6.0)
     */
    public Map<String, Double> calculateMACD(List<ChartDataPoint> points) {
        if (points == null || points.size() < 35) {
            return Map.of("macdLine", 0.0, "signalLine", 0.0);
        }

        List<Double> closes = points.stream().map(ChartDataPoint::getClose).toList();
        
        // 1. Línea MACD Actual
        double macdLine = calculateEMA(closes, 12) - calculateEMA(closes, 26);

        // 2. Histórico de MACD para la Señal (EMA 9)
        List<Double> macdHistory = new ArrayList<>();
        // Calculamos los últimos 15 MACD lines para tener buffer para la EMA 9
        for (int i = points.size() - 15; i <= points.size(); i++) {
             if (i < 26) continue;
             List<Double> subCloses = closes.subList(0, i);
             macdHistory.add(calculateEMA(subCloses, 12) - calculateEMA(subCloses, 26));
        }
        
        double signalLine = calculateEMA(macdHistory, 9);
        
        return Map.of("macdLine", macdLine, "signalLine", signalLine);
    }

    /**
     * Calcula la Media Móvil Simple (SMA) filtrando valores nulos o anómalos.
     */
    public double calculateSMAForDoubles(List<Double> closes, int period) {
        if (closes == null || closes.isEmpty()) return 0.0;
        
        // Filtrar nulos y ceros (Halt/Error trading days)
        List<Double> validCloses = closes.stream()
                .filter(c -> c != null && c > 0.0)
                .toList();
        
        if (validCloses.isEmpty()) return 0.0;
        
        int actualPeriod = Math.min(period, validCloses.size());
        double sum = 0;
        for (int i = validCloses.size() - actualPeriod; i < validCloses.size(); i++) {
            sum += validCloses.get(i);
        }
        
        return sum / actualPeriod;
    }

    /**
     * Calcula el Bollinger Bandwidth (20, 2) para detección de Squeezes. (v20.0)
     */
    public double calculateBollingerBandwidth(List<ChartDataPoint> points) {
        if (points == null || points.size() < 20) return 1.0; 

        List<Double> lastCloses = points.stream()
                .map(ChartDataPoint::getClose)
                .toList();
        
        int start = Math.max(0, lastCloses.size() - 20);
        List<Double> sample = lastCloses.subList(start, lastCloses.size());

        double sma20 = calculateSMAForDoubles(sample, 20);
        
        double sumSq = 0;
        for (double c : sample) {
            sumSq += Math.pow(c - sma20, 2);
        }
        double stdDev = Math.sqrt(sumSq / 20);

        double upper = sma20 + (2 * stdDev);
        double lower = sma20 - (2 * stdDev);

        return (upper - lower) / Math.max(0.01, sma20);
    }

    /**
     * Inyecta la SMA50 calculada desde el ancla diaria en los puntos visuales del gráfico. (v4.5)
     */
    public void injectSMA50(List<ChartDataPoint> visualPoints, List<ChartDataPoint> anchorPoints) {
        if (visualPoints == null || anchorPoints == null || anchorPoints.size() < 50) {
            log.warn("[STARK-SMA] Datos insuficientes para inyectar SMA50 (Ancla size: {})", 
                    anchorPoints != null ? anchorPoints.size() : 0);
            return;
        }

        // 1. Pre-calcular SMA50 diaria para todos los puntos del ancla (TreeMap para búsqueda temporal)
        java.util.TreeMap<Long, Double> dailySmaMap = new java.util.TreeMap<>();
        List<Double> closes = anchorPoints.stream().map(ChartDataPoint::getClose).toList();
        
        for (int i = 49; i < anchorPoints.size(); i++) {
            double sum = 0;
            for (int j = i - 49; j <= i; j++) {
                sum += closes.get(j);
            }
            dailySmaMap.put(anchorPoints.get(i).getTime(), sum / 50.0);
        }

        // 2. Inyectar en los puntos visuales (Alineación por Floor Key)
        for (ChartDataPoint vp : visualPoints) {
            Long closestTimestamp = dailySmaMap.floorKey(vp.getTime());
            if (closestTimestamp != null) {
                vp.setSma50(dailySmaMap.get(closestTimestamp));
            } else {
                // Fallback al primer valor disponible si el punto visual es anterior al buffer SMA50
                Double firstSma = dailySmaMap.isEmpty() ? null : dailySmaMap.values().iterator().next();
                vp.setSma50(firstSma);
            }
        }
        log.info("[STARK-SMA] Inyección finalizada: {} puntos actualizados con SMA50 diaria.", visualPoints.size());
    }

    /**
     * Obtiene el RAW JSON desde el endpoint v7/finance/quote.
     * Si falla, activa el "Rescate Autónomo v4.40" calculando SMAs desde el histórico de 1 año.
     */
    public Mono<String> getBasicFundamentals(String ticker) {
        log.info("[STARK-YAHOO-v7] Iniciando protocolo de consulta para: {}", ticker);
        String url = "/v7/finance/quote?symbols=" + ticker;

        return webClient.get()
                .uri(url)
                .retrieve()
                .bodyToMono(String.class)
                .doOnSuccess(d -> log.info("[STARK-YAHOO-v7] Datos quote recuperados para {}", ticker))
                .onErrorResume(error -> {
                    log.warn("[STARK-YAHOO-AUTONOMY] v7 Bloqueada para {}. Iniciando Cálculo Autónomo (1y history)...", ticker);
                    
                    // RESCATE AUTÓNOMO: Petición de 1 año de datos diarios
                    String historyUrl = "/v8/finance/chart/" + ticker + "?range=1y&interval=1d";
                    
                    return webClient.get()
                            .uri(historyUrl)
                            .retrieve()
                            .bodyToMono(JsonNode.class)
                            .map(root -> {
                                try {
                                    JsonNode result = root.path("chart").path("result").get(0);
                                    JsonNode closeNode = result.path("indicators").path("quote").get(0).path("close");
                                    
                                    if (closeNode.isArray() && closeNode.size() > 0) {
                                        List<Double> closes = new ArrayList<>();
                                        for (JsonNode price : closeNode) {
                                            if (!price.isNull()) closes.add(price.asDouble());
                                        }
                                        
                                        // Cálculo local de SMAs
                                        double sma50 = calculateSMAForDoubles(closes, 50);
                                        double sma200 = calculateSMAForDoubles(closes, 200);
                                        
                                        // Extraer el precio actual (último cierre válido)
                                        double currentPrice = closes.stream()
                                                .filter(c -> c > 0)
                                                .reduce((first, second) -> second)
                                                .orElse(0.0);
                                        
                                        log.info("[STARK-YAHOO-SMA] Autonomía exitosa para {}: Price={}, SMA50={}, SMA200={}", 
                                                 ticker, currentPrice, sma50, sma200);
                                        
                                        // Construir JSON v7 sintético ultra-preciso
                                        return String.format(java.util.Locale.US,
                                            "{\"quoteResponse\": {\"result\": [{\"regularMarketPrice\": %.2f, \"fiftyDayAverage\": %.2f, \"twoHundredDayAverage\": %.2f, \"trailingPE\": \"None\", \"priceToBook\": \"None\", \"regularMarketChangePercent\": 0.0, \"sector\": \"Unknown\"}]}}",
                                            currentPrice, sma50, sma200
                                        );
                                    }
                                } catch (Exception ex) {
                                    log.error("[STARK-YAHOO-FATAL] Fallo total en cálculo autónomo para {}: {}", ticker, ex.getMessage());
                                }
                                return "{}";
                            });
                });
    }
}
