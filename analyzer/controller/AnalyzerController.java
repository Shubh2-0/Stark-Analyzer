package com.stark.analyzer.controller;

import com.stark.analyzer.dto.AnalysisResult;
import com.stark.analyzer.dto.AnalysisSummary;
import com.stark.analyzer.dto.CompanyOverviewCache;
import com.stark.analyzer.dto.FundamentalMetrics;
import com.stark.analyzer.dto.StarkContextPayload;
import com.stark.analyzer.dto.StarkReport;
import com.stark.analyzer.repository.AnalysisRepository;
import com.stark.analyzer.service.GeminiService;
import com.stark.analyzer.service.NewsService;
import com.stark.analyzer.service.ValidationService;
import com.stark.analyzer.service.YahooFinanceService;
import com.stark.analyzer.service.StarkLogicEngine;
import com.stark.analyzer.service.SectorCacheService;
import com.stark.analyzer.service.SectorBenchmarkMapper;
import com.stark.analyzer.repository.StarkReportRepository;
import com.stark.analyzer.repository.MarketScanRepository;
import com.stark.analyzer.dto.MarketScan;
import com.stark.analyzer.dto.SectorPriceCache;
import com.stark.analyzer.task.MarketScreenerTask;
import com.stark.analyzer.service.InsiderService;
import com.stark.analyzer.service.OptionsService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.Date;
import java.util.Map;

@RestController
@RequestMapping("/api")
@RequiredArgsConstructor // Lombok crea el constructor automáticamente con las variables "final"
@Slf4j
public class AnalyzerController {

    private final NewsService newsService;
    private final GeminiService geminiService;
    private final ValidationService validationService;
    private final YahooFinanceService yahooFinanceService;
    private final StarkLogicEngine starkLogicEngine;
    private final SectorCacheService sectorCacheService;
    private final SectorBenchmarkMapper benchmarkMapper;
    private final AnalysisRepository analysisRepository;
    private final StarkReportRepository starkReportRepository;
    private final MarketScanRepository marketScanRepository;
    private final InsiderService insiderService;
    private final OptionsService optionsService;

    private final ObjectMapper mapper = new ObjectMapper();
    private final MarketScreenerTask marketScreenerTask;

    @GetMapping(value = "/v1/analyzer/analyze-stream/{ticker}", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> executeFullAnalysisStream(@PathVariable String ticker) {
        log.info("Iniciando análisis full STARK (Stream) para: {}", ticker);
        return executeFullAnalysis(ticker, true, "MID");
    }

    @GetMapping(value = "/stream/{ticker}", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> streamAnalyzer(
            @PathVariable String ticker,
            @org.springframework.web.bind.annotation.RequestParam(name = "force", required = false, defaultValue = "false") boolean force,
            @org.springframework.web.bind.annotation.RequestParam(name = "timeframe", required = false, defaultValue = "MID") String timeframe) {
        log.info("[STARK-CORE] Iniciando protocolo Quantum v3.0 para: {} (Force: {}, Horizon: {})", ticker, force, timeframe);
        
        // --- 0. PROTOCOLO CACHE-FIRST (v1.0 Today's Vault) ---
        if (!force) {
            return starkReportRepository.findById(ticker)
                .flatMapMany(report -> {
                    java.time.Instant todayMidnight = java.time.Instant.now().truncatedTo(java.time.temporal.ChronoUnit.DAYS);
                    if (report.getTimestamp() != null && report.getTimestamp().isAfter(todayMidnight)) {
                        log.info("[STARK-CACHE-FIRST] HIT: Entregando análisis fresco de hoy para {}", ticker);
                        try {
                            java.util.Map<String, Object> meta = new java.util.HashMap<>();
                            meta.put("rating", report.getRatingScore());
                            meta.put("health", report.getRatingScore() * 0.9); // Placeholder health 
                            meta.put("trend", report.getRatingScore() * 1.1); // Placeholder trend
                            meta.put("sentiment", report.getSentimentScore());
                            meta.put("confidence", report.getConfidenceScore());
                            meta.put("entry", report.getEntryPoint());
                            meta.put("stop", report.getStopLoss());
                            meta.put("target", report.getTargetPrice());
                            meta.put("rr", 1.5); // Placeholder rr
                            meta.put("systemLogs", java.util.List.of("[STARK-CACHE] Análisis recuperado de la bóveda (Historial Diario)."));
                            
                            com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
                            String metaStr = "<STARK_METADATA>" + mapper.writeValueAsString(meta) + "</STARK_METADATA>\n";
                            
                            // --- FIX DEL GLITCH SSE (Eliminar '0' o números pegados al inicio) ---
                            String sanitizedReport = report.getReportText() != null ? report.getReportText().trim() : "";
                            if (sanitizedReport.length() > 0 && Character.isDigit(sanitizedReport.charAt(0))) {
                                sanitizedReport = sanitizedReport.replaceFirst("^\\d+", "").trim();
                            }
                            
                            String cachedNarrative = "\n### ANÁLISIS DE FLUJO (STARK-CACHE HIT)\n" + sanitizedReport;
                            
                            // --- EMULACIÓN REACTIVA SINCRONIZADA ---
                            return Flux.concat(
                                Flux.just(metaStr),
                                Flux.just(cachedNarrative),
                                Flux.just("[DONE]")
                            ).delayElements(java.time.Duration.ofMillis(300));
                        } catch (Exception e) {
                            log.warn("[STARK-CACHE-ERROR] Fallo al serializar caché: {}", e.getMessage());
                        }
                    }
                    return Flux.empty();
                })
                .switchIfEmpty(Flux.defer(() -> executeFullAnalysis(ticker, force, timeframe)));
        }

        return executeFullAnalysis(ticker, force, timeframe);
    }

    private Flux<String> executeFullAnalysis(String ticker, boolean force, String timeframe) {
        long globalStart = System.currentTimeMillis();
        return validationService.validateTicker(ticker)
                .then(newsService.getCurrentPrice(ticker)
                        .onErrorReturn(java.util.Map.of("price", "N/A", "changePercent", "0.0", "volRatio", "1.0"))
                        .defaultIfEmpty(java.util.Map.of("price", "N/A", "changePercent", "0.0", "volRatio", "1.0")))
                .<String>flatMapMany(priceData -> {
                    double currentPrice = 0.0;
                    try {
                        String priceStr = priceData.getOrDefault("price", "0.0");
                        if (!"N/A".equals(priceStr)) {
                            currentPrice = Double.parseDouble(priceStr);
                        }
                    } catch (Exception e) {
                        log.warn("[STARK-RESCUE] Error parseando precio para ROE: {}", e.getMessage());
                    }
                    
                    final double finalPrice = currentPrice;
                    
                    return Mono.zip(
                            newsService.getRecentNews(ticker).onErrorReturn("No news available").defaultIfEmpty("No news available"),
                            newsService.getCompanyOverview(ticker, force, finalPrice).onErrorReturn(new CompanyOverviewCache()).defaultIfEmpty(new CompanyOverviewCache()),
                            yahooFinanceService.getHistoricalData(ticker, "1mo").onErrorReturn(java.util.Collections.emptyList()).defaultIfEmpty(java.util.Collections.emptyList()),
                            newsService.getNextEarningsDate(ticker).onErrorReturn("N/A"),
                            yahooFinanceService.getHistoricalData(ticker, "6mo").onErrorReturn(java.util.Collections.emptyList()).defaultIfEmpty(java.util.Collections.emptyList()),
                            starkReportRepository.findById(ticker).onErrorReturn(new StarkReport()).defaultIfEmpty(new StarkReport())
                    ).<String>flatMapMany(tuple -> {
                        String news = tuple.getT1();
                        CompanyOverviewCache overviewCache = tuple.getT2();
                        java.util.List<com.stark.analyzer.dto.ChartDataPoint> histData = tuple.getT3();
                        String earningsDate = tuple.getT4();
                        java.util.List<com.stark.analyzer.dto.ChartDataPoint> anchorData = tuple.getT5();
                        StarkReport previousReport = tuple.getT6();

                        // 1. Mapeo de Sector y Benchmark
                        String sector = (overviewCache != null && overviewCache.getSector() != null) ? overviewCache.getSector() : "Unknown";
                        String benchmarkTicker = benchmarkMapper.getBenchmarkTicker(sector);
                        
                        // 3. Telemetría Pre-Motor (v6.4 Enriquecida)
                        final java.util.List<String> diagnostics = new java.util.ArrayList<>();
                        
                        String processedNews = news;
                        if (news.contains("[STARK-SHIELD-TRIGGER]")) {
                            diagnostics.add("[STARK-SHIELD] Alpha Vantage Limit! -> Activando Protocolo Fallback.");
                            processedNews = news.replace("[STARK-SHIELD-TRIGGER]", "");
                        }
                        final String finalNews = processedNews;

                        if (priceData.containsKey("shield_trigger")) {
                            diagnostics.add("[STARK-SHIELD] Inestabilidad en AV Precio -> Rescate Yahoo v7 Activo.");
                        }

                        // Captura de Contexto de Sentimiento (Compacto v15.5)
                        if (finalNews != null && finalNews.contains("Titular: ")) {
                            try {
                                String[] lines = finalNews.split("\n");
                                String s1 = lines.length > 0 ? lines[0] : "N/A";
                                String s2 = lines.length > 1 ? lines[1] : "N/A";
                                diagnostics.add("[STARK-SENTIMENT-INPUT] " + s1.replace("| Snippet:", "\nSnippet:") + " | " + s2.split("\\|")[0]);
                            } catch (Exception e) {
                                log.warn("[STARK-TELEMETRY] Error al extraer titulares para log.");
                            }
                        }

                        // 2. Orquestación Cognitiva Consolidada (Macro Radar v10.0 + Alt-Data v50.0)
                        return Mono.zip(
                            sectorCacheService.getSectorMetrics(benchmarkTicker),
                            sectorCacheService.getMacroRate(),
                            insiderService.getNetInsiderSentiment(ticker).onErrorReturn(0L),
                            optionsService.getPutCallRatio(ticker).onErrorReturn(0.0),
                            optionsService.getInstitutionalOwnership(ticker).onErrorReturn(0.0)
                        ).flatMapMany(macroTuple -> {
                                SectorPriceCache sectorMetrics = macroTuple.getT1();
                                double macroRate = macroTuple.getT2();
                                long netInsiderBalance = macroTuple.getT3();
                                double putCallRatio = macroTuple.getT4();
                                double institutionalOwnership = macroTuple.getT5();
                                
                                double benchmarkChange = sectorMetrics.getPriceChangePercent();
                                double sectorPE = sectorMetrics.getAveragePE();
                                double sectorROE = sectorMetrics.getAverageROE();
                                
                                long geminiLatency = 0;
                                double aiSentimentScore = 5.0; 

                            // A. Sentiment Confidence (v8.0)
                            int articleCount = 0;
                            if (finalNews != null) {
                                java.util.regex.Matcher matcher = java.util.regex.Pattern.compile("\\[\\d+\\] Titular:").matcher(finalNews);
                                while (matcher.find()) articleCount++;
                            }
                            int confidence = articleCount >= 10 ? 98 : articleCount >= 5 ? 85 : articleCount >= 1 ? 50 : 0;
                            diagnostics.add(String.format("[STARK-SENTIMENT-CONFIDENCE] %d%% (Based on %d recent articles)", confidence, articleCount));

                            // B. Connectivity Heartbeat (v8.0)
                            diagnostics.add(String.format("[STARK-SYS] API Ping - Data: %dms | Gemini: One-Shot Protocol Active", 
                                             (System.currentTimeMillis() - globalStart)));
                            
                            diagnostics.add("[STARK-PERF] Fase Sentimiento (IA) movida a One-Shot.");

                        log.info("[STARK-COGNITIVE] Protocolo One-Shot Iniciado | Benchmark: {}%", benchmarkChange);

                        // 3. Cálculos Técnicos ANCLADOS (Basados en 6mo Daily)
                        double atrValue = yahooFinanceService.calculateATR(anchorData);
                        double rsiValue = yahooFinanceService.calculateRSI(anchorData);
                        Map<String, Double> macdMetrics = yahooFinanceService.calculateMACD(anchorData);
                        Map<String, String> volMetrics = yahooFinanceService.calculateVolumeMetrics(anchorData);
                        
                        // 4. Sincronización de Tendencia Neural (Inyectar SMA50 diaria en puntos visuales)
                        yahooFinanceService.injectSMA50(histData, anchorData);

                        double macdLine = macdMetrics.getOrDefault("macdLine", 0.0);
                        double macdSignal = macdMetrics.getOrDefault("signalLine", 0.0);

                        // 4. Motor Lógico v92.2 - Evaluación Base
                        boolean isAutonomyMode = priceData.containsKey("shield_trigger");
                        double bollingerBW = yahooFinanceService.calculateBollingerBandwidth(anchorData);
                        double sma50 = yahooFinanceService.calculateSMA(anchorData, 50);
                        double sma200 = yahooFinanceService.calculateSMA(anchorData, 200);

                        double evalChangePct = 0.0;
                        try {
                            evalChangePct = Double.parseDouble(priceData.getOrDefault("changePercent", "0.0"));
                        } catch (Exception e) {}

                        FundamentalMetrics metrics = new FundamentalMetrics();
                        try {
                            metrics = mapper.readValue(overviewCache.getOverviewData(), FundamentalMetrics.class);
                        } catch (Exception e) {}

                        double volRatio = 1.0;
                        String volDir = "NEUTRAL";
                        try {
                            volRatio = Double.parseDouble(volMetrics.getOrDefault("volRatio", "1.0"));
                            volDir = volMetrics.getOrDefault("volDirection", "NEUTRAL");
                        } catch (Exception e) {}

                        StarkContextPayload payload = starkLogicEngine.evaluate(
                                ticker,
                                finalPrice,
                                evalChangePct,
                                metrics,
                                sector,
                                volRatio,
                                volDir,
                                atrValue,
                                rsiValue,
                                macdLine,
                                macdSignal,
                                sma50,
                                sma200,
                                aiSentimentScore,
                                benchmarkChange,
                                earningsDate,
                                true,
                                diagnostics,
                                benchmarkTicker,
                                sectorPE,
                                sectorROE,
                                0.15,
                                timeframe,
                                macroRate,
                                isAutonomyMode,
                                false,
                                bollingerBW
                        );

                        payload.setMacroRate(macroRate);
                        payload.setBenchmarkTicker(benchmarkTicker);
                        payload.setSector(sector);
                        payload.setSectorPE(sectorPE);
                        payload.setSectorROE(sectorROE);
                        
                        payload.setNetInsiderBalance(String.valueOf(netInsiderBalance));
                        payload.setPutCallRatio(String.valueOf(putCallRatio));
                        payload.setInstitutionalOwnership(String.valueOf(institutionalOwnership));

                        // --- COGNITIVE MEMORY INJECTION (v37.0) ---
                        if (previousReport != null && previousReport.getTicker() != null) {
                            payload.setPreviousSentimentScore(previousReport.getSentimentScore());
                            payload.setPreviousNarrative(previousReport.getReportText());
                            log.info("[STARK-CORE] Memoria Cognitiva inyectada para {}: Sentiment Prev: {}", ticker, previousReport.getSentimentScore());
                        } else {
                            log.info("[STARK-CORE] Primera vez detectada para {}. Sin memoria previa.", ticker);
                        }

                        // 5. Optimización de Context Window v10.0 (Data Pruning & Trimming)
                        String rawOverview = (overviewCache != null) ? overviewCache.getOverviewData() : "{}";
                        String originalPayloadStr = rawOverview + news;
                        
                        String prunedOverview = pruneOverviewData(rawOverview);
                        String trimmedNews = trimNewsContext(news);
                        
                        payload.setOverview(prunedOverview);
                        payload.setNews(trimmedNews);

                        int originalSize = originalPayloadStr.length();
                        int optimizedSize = (prunedOverview + trimmedNews).length();
                        double reduction = originalSize > 0 ? (1.0 - (double)optimizedSize / originalSize) * 100 : 0;

                        if (payload.getSystemLogs() != null) {
                            payload.getSystemLogs().add(String.format(java.util.Locale.US, "[STARK-SYS] Payload optimizado: %.1fKB (Reducción del %.1f%%)", 
                                             optimizedSize / 1024.0, reduction));
                            payload.getSystemLogs().add("[STARK-FLOW-READY] Payload consolidado para narrativa de IA.");
                            double totalSeconds = (System.currentTimeMillis() - globalStart) / 1000.0;
                            payload.getSystemLogs().add(String.format(java.util.Locale.US, "[STARK-TOTAL-TIME] Operación inicial completada en %.2fs", totalSeconds));
                        }

                        log.info("[STARK-CORE] Métricas base calculadas para {}. Disparando fase cognitiva...", ticker);

                        // --- RE-ORCHESTRATION v9.0: SECUENCIA ESTRICTA ---
                        // Step 2 & 3: Call Gemini and WAIT for result before finalization
                        return geminiService.fetchAnalysisMono(payload)
                                .delayElement(java.time.Duration.ofMillis(2000)) // Throttle para estabilidad UI / Rate Limits
                                .flatMapMany(aiResult -> {
                                    log.info("[STARK-COGNITIVE] IA ha devuelto un sentimiento de: {}. Actualizando payload...", aiResult.sentimentScore());
                                    
                                    // Step 3: Solo después de que la IA responde, recalculamos el score real
                                    starkLogicEngine.recalculateWithSentiment(payload, aiResult.sentimentScore(), aiResult.futureSentimentScore(), aiResult.aiConfidenceScore());
                                    
                                    // Step 4: Emitir resultados consolidados al Frontend
                                    try {
                                        String metadata = "<STARK_METADATA>" + mapper.writeValueAsString(geminiService.buildMetadataMap(payload)) + "</STARK_METADATA>\n";
                                        
                                        // Escapar saltos de línea para compatibilidad SSE y Renderizado Frontend
                                        String safeNarrative = aiResult.narrative().replace("\n", "\\n");
                                        String narrative = "\n### ANÁLISIS DE FLUJO (AI NARRATIVE)\n" + safeNarrative;
                                        
                                        log.info("[STARK-CORE] Protocolo finalizado con éxito para {}. OmniScore: {}", ticker, payload.getOmniScore());
                                        
                                        return Flux.just(metadata, narrative, "[DONE]");
                                    } catch (Exception e) {
                                        log.error("[STARK-CRITICAL] Error al emitir Flux final: {}", e.getMessage());
                                        return Flux.just(">> [ERROR] Fallo crítico en la orquestación final.", "[DONE]");
                                    }
                                });
                            });
                        });
                })
                .onErrorResume(error -> {
                    log.error("[STARK-CRASH] Protocolo interrumpido: {}", error.getMessage(), error);
                    return Flux.just(">> [ERROR_SISTEMA] Anomalía detectada en el stream. Reiniciando núcleo de análisis...");
                });
    }

    private String pruneOverviewData(String rawJson) {
        try {
            com.fasterxml.jackson.databind.JsonNode root = mapper.readTree(rawJson);
            if (!root.isObject()) return rawJson;

            com.fasterxml.jackson.databind.node.ObjectNode prunedNode = mapper.createObjectNode();
            java.util.Iterator<Map.Entry<String, com.fasterxml.jackson.databind.JsonNode>> fields = root.fields();
            
            while (fields.hasNext()) {
                Map.Entry<String, com.fasterxml.jackson.databind.JsonNode> entry = fields.next();
                if (entry.getValue().isArray()) {
                    com.fasterxml.jackson.databind.node.ArrayNode originalArray = (com.fasterxml.jackson.databind.node.ArrayNode) entry.getValue();
                    com.fasterxml.jackson.databind.node.ArrayNode prunedArray = mapper.createArrayNode();
                    
                    int count = 0;
                    // Recorremos desde el final (más reciente)
                    for (int i = originalArray.size() - 1; i >= 0 && count < 8; i--) {
                        com.fasterxml.jackson.databind.JsonNode item = originalArray.get(i);
                        String period = item.path("period").asText("");
                        // Filtro: Solo si es posterior a 2024 o si no tiene campo de fecha (para no romper otras series)
                        if (period.isEmpty() || period.compareTo("2024-01-01") >= 0) {
                            prunedArray.insert(0, item);
                            count++;
                        }
                    }
                    prunedNode.set(entry.getKey(), prunedArray);
                } else {
                    prunedNode.set(entry.getKey(), entry.getValue());
                }
            }
            return mapper.writeValueAsString(prunedNode);
        } catch (Exception e) {
            log.warn("[STARK-PRUNER] Fallo al podar JSON de fundamentales: {}", e.getMessage());
            return rawJson;
        }
    }

    private String trimNewsContext(String news) {
        if (news == null || news.isEmpty()) return news;
        String[] lines = news.split("\n");
        java.util.List<String> trimmedLines = new java.util.ArrayList<>();
        for (String line : lines) {
            if (line.length() > 300) {
                trimmedLines.add(line.substring(0, 297) + "...");
            } else {
                trimmedLines.add(line);
            }
        }
        return String.join("\n", trimmedLines);
    }

    @GetMapping("/v1/analyzer/vault/history")
    public Flux<StarkReport> getVaultHistory() {
        log.info("[STARK-CORE] Consultando historial de la bóveda (Stark Vault)");
        return starkReportRepository.findTop10ByOrderByTimestampDesc();
    }

    @GetMapping("/v1/analyzer/screener/top")
    public Flux<MarketScan> getTopScreenerOpportunities() {
        log.info("[STARK-API] Recuperando Top Oportunidades del Radar...");
        return marketScanRepository.findAllByOrderByConfidenceScoreDesc()
                .take(20)
                .delayElements(Duration.ofMillis(50))
                .doOnError(e -> log.error("[STARK-RADAR-ERROR] Fallo al recuperar oportunidades de Firestore: {}", e.getMessage()))
                .onErrorResume(e -> Flux.empty());
    }

    @GetMapping("/force-scan")
    public Mono<ResponseEntity<String>> forceScan() {
        log.info("[STARK-API] Petición recibida: ESCANEO FORZADO");
        marketScreenerTask.runForcedScan();
        return Mono.just(ResponseEntity.ok(">> [STARK-SYSTEM] Escaneo forzado iniciado. Verifique logs para el progreso."));
    }

    @GetMapping("/v1/analyzer/search/{ticker}")
    public Mono<AnalysisResult> getInitialAnalysis(@PathVariable String ticker) {
        log.info("Buscando análisis inicial para: {}", ticker);
        return analysisRepository.findTopByTickerOrderByCreatedAtDesc(ticker)
                .map(this::convertToResult);
    }

    private AnalysisResult convertToResult(AnalysisResult result) {
        log.info("[STARK-VAULT] Reporte histórico recuperado exitosamente para {}", result.getTicker());
        return result;
    }

    @GetMapping("/v1/analyzer/history/{ticker}")
    public Flux<AnalysisSummary> getTickerHistory(@PathVariable String ticker) {
        log.info("Consultando el historial de análisis para: {}", ticker);

        return analysisRepository.findByTickerOrderByCreatedAtDesc(ticker)
                .map(result -> {
                    // Convertimos el resultado completo a nuestra versión resumida
                    AnalysisSummary summary = new AnalysisSummary();
                    summary.setId(result.getId());
                    summary.setTicker(result.getTicker());
                    summary.setSentiment_score(result.getSentiment_score());
                    summary.setCreatedAt(result.getCreatedAt());
                    return summary;
                });
    }

    @DeleteMapping("/history/{id}")
    public Mono<Void> deleteVaultReport(@PathVariable String id) {
        log.info("[STARK-API] Intentando eliminar registro con ID: {}", id);
        return starkReportRepository.deleteById(id);
    }
}
