package com.stark.analyzer.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import com.stark.analyzer.dto.StarkContextPayload;
import com.stark.analyzer.dto.StarkReport;
import com.stark.analyzer.repository.StarkReportRepository;
import com.stark.analyzer.dto.FundamentalMetrics;
import com.stark.analyzer.dto.AiAnalysisResult;
import com.stark.analyzer.constant.StarkAIConstants;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.LocalDate;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

@Service
@Slf4j
public class GeminiService {

  private final WebClient webClient;
  private final StarkReportRepository starkReportRepository;
  private final StarkLogicEngine starkLogicEngine;
  private final StarkHealthService starkHealthService;
  private final EmbeddingService embeddingService;
  private final VectorService vectorService;
  private final FmpService fmpService;
  private final AnalyzerService analyzerService;
  private final ObjectMapper objectMapper = new ObjectMapper();

  @Value("${gemini.api.key}")
  private String apiKey;

  @Value("${stark.ai.primaryModel:gemini-3.1-flash-lite-preview}")
  private String primaryModel;
 
  @Value("${stark.ai.fallbackModel:gemma-4-31b-it}")
  private String fallbackModel;

  public GeminiService(WebClient.Builder webClientBuilder, 
                       StarkReportRepository starkReportRepository,
                       StarkLogicEngine starkLogicEngine,
                       StarkHealthService starkHealthService,
                       EmbeddingService embeddingService,
                       VectorService vectorService,
                       FmpService fmpService,
                       AnalyzerService analyzerService) {
    this.webClient = webClientBuilder.build();
    this.starkReportRepository = starkReportRepository;
    this.starkLogicEngine = starkLogicEngine;
    this.starkHealthService = starkHealthService;
    this.embeddingService = embeddingService;
    this.vectorService = vectorService;
    this.fmpService = fmpService;
    this.analyzerService = analyzerService;
  }
  public Flux<String> analyzeFinancialData(StarkContextPayload payload, boolean isManualRequest, boolean force) {
    String ticker = payload.getTicker();
    log.info("[STARK-NLG] Iniciando Protocolo One-Shot v7.1 para: {} (Force: {})", ticker, force);

    if (force) {
        return executeOneShotGemini(payload, isManualRequest, true);
    }

    return starkReportRepository.findById(ticker)
        .flatMapMany(cachedReport -> {
            java.time.Instant twoHoursAgo = java.time.Instant.now().minus(2, java.time.temporal.ChronoUnit.HOURS);
            if (cachedReport.getTimestamp() != null && cachedReport.getTimestamp().isAfter(twoHoursAgo)) {
                log.info("[STARK-CACHE] Análisis fresco recuperado de la bóveda para {}. Saltando llamada a IA.", ticker);
                starkLogicEngine.recalculateWithSentiment(payload, cachedReport.getSentimentScore(), cachedReport.getFutureSentimentScore(), cachedReport.getAiConfidenceScore());
                try {
                    Map<String, Object> metaMap = buildMetadataMap(payload);
                    String metadata = "<STARK_METADATA>" + objectMapper.writeValueAsString(metaMap) + "</STARK_METADATA>\n";
                    String narrative = "\n### ANÁLISIS DE FLUJO (STARK-CACHE HIT)\n" + cachedReport.getReportText();
                    return Flux.just(metadata, narrative, "[DONE]");
                } catch (Exception e) {
                    log.error("[STARK-CACHE-ERROR] Error regenerando metadatos: {}", e.getMessage());
                }
            }
            return Flux.empty();
        })
        .switchIfEmpty(Flux.defer(() -> executeOneShotGemini(payload, isManualRequest, false)));
  }

  public Mono<AiAnalysisResult> fetchAnalysisMono(StarkContextPayload payload) {
    String ticker = payload.getTicker();
    
    return analyzerService.triggerSmartUpdate(ticker)
        .then(Mono.zip(
            embeddingService.getInstitutionalMemory(ticker),
            analyzerService.getRagAgeStatus(ticker)
        ))
        .flatMap(tuple -> {
            String memory = tuple.getT1();
            String ragStatus = tuple.getT2();
            
            // --- ALT-DATA LOGGING (Mission 4) ---
            if (payload.getNetInsiderBalance() != null && !payload.getNetInsiderBalance().contains("UNAVAILABLE")) {
                try {
                    long netBalance = Long.parseLong(payload.getNetInsiderBalance());
                    if (netBalance < -50000) {
                        payload.getSystemLogs().add("[WARN] [STARK-INSIDER] Massive Selling detected (" + netBalance + " net shares). Internal pressure detected.");
                    } else if (netBalance > 50000) {
                        payload.getSystemLogs().add("[INFO] [STARK-INSIDER] High conviction buying detected (" + netBalance + " net shares).");
                    }
                } catch (NumberFormatException e) {
                    log.warn("[STARK-INSIDER] Could not parse net insider balance: {}", payload.getNetInsiderBalance());
                }
            }
            
            if (payload.getPutCallRatio() != null && !payload.getPutCallRatio().contains("UNAVAILABLE")) {
                try {
                    double pcr = Double.parseDouble(payload.getPutCallRatio());
                    if (pcr > 1.5) {
                        payload.getSystemLogs().add("[WARN] [STARK-OPTIONS] Extreme Bearish Sentiment detected (Put/Call: " + pcr + ").");
                    }
                } catch (NumberFormatException e) {
                    log.warn("[STARK-OPTIONS] Could not parse put/call ratio: {}", payload.getPutCallRatio());
                }
            }

            String prompt = buildOneShotPrompt(payload, memory, ragStatus);
            String systemInstruction = StarkAIConstants.MANDATORY_DIRECTIVE;
            
            Map<String, Object> requestBody = Map.of(
                "systemInstruction", Map.of("parts", List.of(Map.of("text", systemInstruction))),
                "contents", List.of(Map.of("parts", List.of(Map.of("text", prompt)))),
                // Mission 1: Temperature 0.1 — absolute determinism, no creative variance
                "generationConfig", Map.of("responseMimeType", "application/json", "temperature", 0.1));


            log.info("[STARK-DEBUG] Full Prompt snippet: {}...", prompt.substring(0, Math.min(prompt.length(), 500)));
            log.info("[STARK-NLG] Disparando Mono-Request para {}", payload.getTicker());

            return callAiModelWithFallback(requestBody)
        .map(json -> {
            String rawJson = "N/A";
            try {
                rawJson = json.path("candidates").get(0).path("content").path("parts").get(0).path("text").asText().trim();
                log.info("[STARK-DEBUG] Raw AI Response: {}", rawJson);
                
                // Sanitize: Strip Markdown blocks
                rawJson = rawJson.replace("```json", "").replace("```", "").trim();
                
                if (rawJson.contains("{")) {
                    rawJson = rawJson.substring(rawJson.indexOf("{"), rawJson.lastIndexOf("}") + 1);
                }
                
                JsonNode res = objectMapper.readTree(rawJson);
                
                // Robust Parser (Patch v36.0): Unified Field Extraction
                // Mission 2 + 3: Extract CoT chain-of-thought fields before final score
                String cashflowAnalysis = res.has("cashflow_analysis") ? res.get("cashflow_analysis").asText() : "";
                String macroAlignment = res.has("macro_alignment") ? res.get("macro_alignment").asText() : "";
                if (!cashflowAnalysis.isEmpty() && payload.getSystemLogs() != null) {
                    payload.getSystemLogs().add("[INFO] [STARK-CF] " + cashflowAnalysis);
                }
                if (!macroAlignment.isEmpty() && payload.getSystemLogs() != null) {
                    payload.getSystemLogs().add("[INFO] [STARK-MACRO] " + macroAlignment);
                }

                double sentimentScore = res.has("sentimentScore") ? res.get("sentimentScore").asDouble() : 5.0;
                // Mission 2: Hard Constraint enforcement — weak fundamentals cap sentiment
                if (payload.getHealthScore() < 4.0 && sentimentScore > 6.5) {
                    log.warn("[STARK-VETO] Hard Constraint triggered for {}. HealthScore {:.1f} < 4.0. Capping sentimentScore from {} to 6.5.",
                            payload.getTicker(), payload.getHealthScore(), sentimentScore);
                    sentimentScore = 6.5;
                }
                String narrative = res.has("narrative") ? res.get("narrative").asText() : "Narrativa no disponible.";


                // Nuevo: Tribunal Interno y Chain of Thought Reasoning (Patch v48.0)
                String bull = "";
                if (res.has("bull_thesis")) {
                    bull = res.get("bull_thesis").asText();
                    if (payload.getSystemLogs() != null) {
                        payload.getSystemLogs().add("[INFO] [STARK-BULL] " + bull);
                    }
                }
                String bear = "";
                if (res.has("bear_thesis")) {
                    bear = res.get("bear_thesis").asText();
                    if (payload.getSystemLogs() != null) {
                        payload.getSystemLogs().add("[WARN] [STARK-BEAR] " + bear);
                    }
                }
                String cogito = "";
                if (res.has("internal_reasoning")) {
                    cogito = res.get("internal_reasoning").asText();
                    if (payload.getSystemLogs() != null) {
                        payload.getSystemLogs().add("[INFO] [STARK-JUDGE] " + cogito);
                    }
                }

                // Value Trap Safety Shield (Structured Output Patch v36.0)
                boolean isValueTrap = res.has("isValueTrap") && res.get("isValueTrap").asBoolean();

                String momentum = res.has("sentimentMomentum") ? res.get("sentimentMomentum").asText() : "STATIC";
                payload.setSentimentMomentum(momentum);
                log.info("[STARK-MOMENTUM] AI Sentiment Momentum para {}: {}", payload.getTicker(), momentum);

                if (isValueTrap) {
                    sentimentScore = 5.0;
                    log.warn("[STARK-SAFETY] La IA ha etiquetado a {} como Value Trap en el JSON estructurado. Forzando sentimiento a Neutral 5.0.", payload.getTicker());
                } else if (sentimentScore == 5.0) {
                    log.warn("[STARK-WARNING] AI returned Neutral 5.0 for {}. Verify news source content.", payload.getTicker());
                }
                String recTimeframe = res.has("recommendedTimeframe") ? res.get("recommendedTimeframe").asText() : "MID";
                Double futureSentiment = res.has("futureSentimentScore") && !res.get("futureSentimentScore").isNull() ? res.get("futureSentimentScore").asDouble() : null;
                String growthGuidance = res.has("growthGuidanceEstimate") ? res.get("growthGuidanceEstimate").asText() : "No guidance available.";
                double aiConfidence = res.has("aiConfidenceScore") ? res.get("aiConfidenceScore").asDouble() : 5.0;

                return new AiAnalysisResult(sentimentScore, narrative, bull, bear, cogito, recTimeframe, futureSentiment, growthGuidance, aiConfidence);
            } catch (Exception e) {
                log.error("[STARK-NLG-FAIL] Fallo crítico en parsing de Mono. Raw: {}. Error: {}", rawJson, e.getMessage());
                return new AiAnalysisResult(5.0, ">> [ERROR-PARSER] Fallo al consolidar narración técnica. Revise logs de auditoría.", "", "", "", "MID", null, "N/A", 5.0);
            }
        })
        .doOnError(e -> {
            starkHealthService.reportError("Gemini", e.getMessage());
            if (payload.getSystemLogs() != null) {
                String ts = java.time.LocalTime.now().format(java.time.format.DateTimeFormatter.ofPattern("HH:mm:ss.SSS"));
                payload.getSystemLogs().add("[ERROR] " + ts + " [STARK-IA-FAIL] Gemini connection failed: " + e.getMessage());
            }
        })
        .onErrorResume(e -> {
            log.error("[STARK-FAIL-FAST] AI Cascade failed (Both Gemini and Gemma down): {}", e.getMessage());
            // SENTINEL -1.0 indicates AI_OFFLINE for weighted scoring logic
            return Mono.just(new AiAnalysisResult(-1.0, ">> [STARK-SYS] IA fuera de línea (Global-Failure).", "", "", "", "MID", null, "N/A", 0.0));
        });
        });
  }


  public Mono<AiAnalysisResult> fetchHistoricalAnalysisMono(StarkContextPayload payload, java.time.LocalDate targetDate) {
    String ticker = payload.getTicker();
    
    // No triggerSmartUpdate for backtesting
    return vectorService.getHistoricalRelevantContext(ticker, "Earnings Guidance, Forward Projections, CEO Statements, Next Quarter performance for " + ticker, targetDate)
        .flatMap(memory -> {
            // Force RAG status to reflect historical backtest
            String ragStatus = "HISTORICAL_BACKTEST_LOCKED";
            
            // --- ALT-DATA LOGGING (Mission 4) ---
            if (payload.getNetInsiderBalance() != null && !payload.getNetInsiderBalance().contains("UNAVAILABLE")) {
                try {
                    long netBalance = Long.parseLong(payload.getNetInsiderBalance());
                    if (netBalance < -50000) {
                        payload.getSystemLogs().add("[WARN] [STARK-INSIDER] Massive Selling detected (" + netBalance + " net shares). Internal pressure detected.");
                    } else if (netBalance > 50000) {
                        payload.getSystemLogs().add("[INFO] [STARK-INSIDER] High conviction buying detected (" + netBalance + " net shares).");
                    }
                } catch (NumberFormatException e) {
                    // Ignore parsing errors for Alt-Data logging
                }
            }
            
            if (payload.getPutCallRatio() != null && !payload.getPutCallRatio().contains("UNAVAILABLE")) {
                try {
                    double pcr = Double.parseDouble(payload.getPutCallRatio());
                    if (pcr > 1.5) {
                        payload.getSystemLogs().add("[WARN] [STARK-OPTIONS] Extreme Bearish Sentiment detected (Put/Call: " + pcr + ").");
                    }
                } catch (NumberFormatException e) {
                    // Ignore parsing errors
                }
            }

            String prompt = buildOneShotPrompt(payload, memory, ragStatus);
            String systemInstruction = StarkAIConstants.MANDATORY_DIRECTIVE;
            
            Map<String, Object> requestBody = Map.of(
                "systemInstruction", Map.of("parts", List.of(Map.of("text", systemInstruction))),
                "contents", List.of(Map.of("parts", List.of(Map.of("text", prompt)))),
                // Mission 1: Temperature 0.1 — absolute determinism
                "generationConfig", Map.of("responseMimeType", "application/json", "temperature", 0.1));
            log.info("[STARK-DEBUG] Historical Prompt snippet: {}...", prompt.substring(0, Math.min(prompt.length(), 500)));
            log.info("[STARK-NLG] Disparando Mono-Request Histórico para {}", payload.getTicker());

            return callAiModelWithFallback(requestBody)
        .map(json -> {
            String rawJson = "N/A";
            try {
                rawJson = json.path("candidates").get(0).path("content").path("parts").get(0).path("text").asText().trim();
                
                rawJson = rawJson.replace("```json", "").replace("```", "").trim();
                if (rawJson.contains("{")) {
                    rawJson = rawJson.substring(rawJson.indexOf("{"), rawJson.lastIndexOf("}") + 1);
                }
                
                JsonNode res = objectMapper.readTree(rawJson);
                
                // Mission 2 + 3: Extract CoT fields before final score
                String cashflowAnalysisH = res.has("cashflow_analysis") ? res.get("cashflow_analysis").asText() : "";
                String macroAlignmentH = res.has("macro_alignment") ? res.get("macro_alignment").asText() : "";

                double sentimentScore = res.has("sentimentScore") ? res.get("sentimentScore").asDouble() : 5.0;
                // Mission 2: Hard Constraint — weak fundamentals cap AI sentiment
                if (payload.getHealthScore() < 4.0 && sentimentScore > 6.5) {
                    log.warn("[STARK-VETO] Hard Constraint (historical). HealthScore < 4.0. Capping sentimentScore to 6.5.");
                    sentimentScore = 6.5;
                }
                String narrative = res.has("narrative") ? res.get("narrative").asText() : "Narrativa no disponible.";
                if (!cashflowAnalysisH.isEmpty()) log.info("[STARK-CF-HIST] {}", cashflowAnalysisH);
                if (!macroAlignmentH.isEmpty()) log.info("[STARK-MACRO-HIST] {}", macroAlignmentH);

                String bull = res.has("bull_thesis") ? res.get("bull_thesis").asText() : "";
                String bear = res.has("bear_thesis") ? res.get("bear_thesis").asText() : "";
                String cogito = res.has("internal_reasoning") ? res.get("internal_reasoning").asText() : "";
                String recTimeframe = res.has("recommendedTimeframe") ? res.get("recommendedTimeframe").asText() : "MID";
                Double futureSentiment = res.has("futureSentimentScore") && !res.get("futureSentimentScore").isNull() ? res.get("futureSentimentScore").asDouble() : null;
                String growthGuidance = res.has("growthGuidanceEstimate") ? res.get("growthGuidanceEstimate").asText() : "No guidance available.";
                double aiConfidence = res.has("aiConfidenceScore") ? res.get("aiConfidenceScore").asDouble() : 5.0;

                return new AiAnalysisResult(sentimentScore, narrative, bull, bear, cogito, recTimeframe, futureSentiment, growthGuidance, aiConfidence);
            } catch (Exception e) {
                log.error("[STARK-NLG-FAIL] Fallo crítico en parsing histórico. Error: {}", e.getMessage());
                return new AiAnalysisResult(5.0, ">> [ERROR-PARSER] Fallo al consolidar narración técnica.", "", "", "", "MID", null, "N/A", 5.0);
            }
        })
        .onErrorResume(e -> {
            log.error("[STARK-FAIL-FAST] AI cascade failed for backtest: {}", e.getMessage());
            return Mono.just(new AiAnalysisResult(-1.0, ">> [STARK-SYS] IA fuera de línea.", "", "", "", "MID", null, "N/A", 0.0));
        });
    });
  }

  private String buildOneShotPrompt(StarkContextPayload payload, String institutionalMemory, String ragStatus) {
    String finalNewsContext = payload.getNews();
    if (finalNewsContext == null || finalNewsContext.isEmpty()) {
        finalNewsContext = "Sin noticias recientes disponibles.";
    }

    String roeStr = "N/A";
    String peStr = "N/A";
    String deStr = "N/A";
    String fcfStr = "N/A";
    boolean isBlind = false;
    try {
        if (payload.getOverview() == null || payload.getOverview().isEmpty() || payload.getOverview().equals("N/A")) {
             throw new RuntimeException("Overview data is empty or N/A");
        }
        FundamentalMetrics metrics = objectMapper.readValue(payload.getOverview(), FundamentalMetrics.class);
        FundamentalMetrics cleanMetrics = prepareCleanPayload(metrics);
        roeStr = String.format(java.util.Locale.US, "%.2f", cleanMetrics.getRoe());
        peStr = String.valueOf(cleanMetrics.getPe());
        deStr = String.format(java.util.Locale.US, "%.2f", cleanMetrics.getDebtToEquity());
        fcfStr = String.format(java.util.Locale.US, "%.2f", cleanMetrics.getFreeCashFlow());

        double peVal = 0.0;
        try { peVal = Double.parseDouble(peStr); } catch (Exception ignored) {}

        // Mission: Improved Blindness Detection (v103.0)
        // Only set isBlind if we have NO data at all (not even synthesized)
        if (!payload.isDegradedData()) {
            if (peVal <= 0 && cleanMetrics.getRoe() <= 0 && "N/A".equals(peStr)) {
                isBlind = true;
            }
        } else {
            // In degraded mode, we at least have synthesis — avoid total blindness alert
            isBlind = false;
        }
    } catch (Exception e) {
        log.warn("[STARK-PROMPT] Fallo al extraer métricas para Master Prompt en {}: {}. Usando N/A.", payload.getTicker(), e.getMessage());
        isBlind = !payload.isDegradedData(); // If we have synthesized data, we aren't completely blind
    }

    String blindAlert = isBlind ? String.format(
            "\nSYSTEM ALERT: Fundamental data is null or unavailable for %s. " +
            "Company Sector (from macro context): '%s'. " +
            "Use your internal training knowledge about %s around %s. " +
            "Analyze its historical performance, product cycle, and market sentiment from your own memory to provide the Judge Verdict.\n",
            payload.getTicker(),
            payload.getSector() != null ? payload.getSector() : "Unknown",
            payload.getTicker(),
            payload.getSystemLogs().stream().filter(l -> l.contains("Time Machine")).findFirst().orElse("N/A")) : "";

    // Patch v102.0 Mission 4: Prompt Enrichment for Degraded Data
    if (payload.isDegradedData()) {
        blindAlert += String.format(java.util.Locale.US,
            "\nSYSTEM NOTICE: Primary APIs are restricted. However, STARK has successfully SYNTHESIZED fundamental metrics from SEC raw filings for this period. " +
            "USE THESE VALUES for your analysis: ROE: %s%%, P/E: %s, D/E: %s, FCF: %s. " +
            "Do NOT report 'missing data' for these specific ratios.\n",
            roeStr, peStr, deStr, fcfStr);
    }


    return String.format(java.util.Locale.US, """
        Eres 'Stark-Analyzer', un sistema de inteligencia artificial cuantitativa de grado institucional. Tu trabajo es analizar empresas combinando fundamentales, análisis técnico y sentimiento de mercado, entregando un diagnóstico brutalmente honesto, frío y matemático.

        === CONTEXTO MACROECONÓMICO ===
        - US10Y (Tasas de Interés): %.2f%%
        - VIX (Volatilidad Global): %s
        - Tendencia del Mercado (SPY): %s

        === DATOS DE LA EMPRESA: %s ===
        - Precio Actual: $%.2f
        - Stark Fundamental Score: %.1f/10
        - Stark Technical Score: %.1f/10
        - Ratios Clave: ROE: %s%%, P/E: %s, D/E: %s, FCF: %s
        
        === DATOS ALTERNATIVOS (INSIDER & INSTITUTIONAL) ===
        - Net Insider Balance (90d): %s
        - Put/Call Ratio: %s
        - Institutional Ownership: %s%%

        === FLUJO DE NOTICIAS RECIENTES ===
        %s
        %s

        === INSTITUTIONAL MEMORY ===
        - Status: %s
        %s

        === INSTRUCCIONES ESTRICTAS (TRIBUNAL INTERNO Y CHAIN OF THOUGHT) ===
        Tu tarea es simular un comité de inversión completo. Antes de dar el veredicto final, debes generar un debate interno secuencial:
        1. Asume el rol de 'Toro' (Bull) y defiende la acción.
        2. Asume el rol de 'Oso' (Bear) y ataca la acción buscando su quiebra.
        3. Asume el rol de 'Juez Stark', evalúa ambos argumentos usando la macroeconomía y los fundamentales. Analiza para una temporalidad de %s. Ajusta el peso de las noticias vs fundamentales según este horizonte (SHORT: noticias/técnico domina, LONG: fundamentales/RAG domina). Si la temporalidad es 'AUTO', debes elegir tú mismo entre 'SHORT' (10 días) o 'MID' (30 días). Si detectas catalizadores de volatilidad inmediata o noticias bomba, elige SHORT. Si te basas en solidez fundamental a medio plazo, elige MID. NUNCA elijas LONG en modo AUTO. Compara las noticias y datos actuales con la memoria institucional proporcionada. Busca contradicciones o confirmaciones de la directiva de la empresa en sus reportes pasados y dicta sentencia. Si encuentras información contradictoria entre dos periodos de tiempo, dale prioridad absoluta al registro más reciente.
        
        CRITICAL: Evalúa los timestamps de los fragmentos de contexto proporcionados en 'INSTITUTIONAL MEMORY'. Aplica una penalización severa de Time-Decay. Si el contexto es más antiguo que el reporte de ganancias trimestral más reciente, DEBES bajar el 'aiConfidenceScore' y declarar explícitamente 'Stale Data Warning' en la narrativa.

        CRITICAL RULE (Hard Constraint): Si el 'Fundamental Health Score' proporcionado es MENOR A 4.0, tu 'sentimentScore' NO PUEDE exceder 6.5, sin importar las noticias positivas o el momentum técnico. Los fundamentales débiles son un veto matemático.

        Debes responder ÚNICAMENTE con un objeto JSON válido, sin Markdown extra, usando EXACTAMENTE esta estructura:
        {
          "cashflow_analysis": "Análisis del flujo de caja libre y deuda. ¿Es el balance sostenible? (1 oración).",
          "macro_alignment": "¿El entorno macro (tasas, VIX, SPY) favorece o penaliza esta empresa ahora mismo? (1 oración).",
          "bull_thesis": "Argumento optimista como si fueras un Toro (máximo 2 oraciones).",
          "bear_thesis": "Argumento pesimista como si fueras un Oso (máximo 2 oraciones).",
          "internal_reasoning": "El Juez Stark evalúa. ¿Quién tiene la razón matemática y por qué? (máximo 3 oraciones).",
          "sentimentScore": 8.5,
          "aiConfidenceScore": 9.5,
          "futureSentimentScore": 9.0,
          "growthGuidanceEstimate": "+15%% Revenue",
          "recommendedTimeframe": "SHORT",
          "narrative": "Veredicto final institucional. Tono: Analista de Wall Street."
        }

        === CONSTRAINT: EARNINGS GUIDANCE ===
        - Check 'INSTITUTIONAL MEMORY' carefully.
        - If the Pinecone context does NOT contain forward-looking guidance or clear future projections, you MUST set "futureSentimentScore" to null. DO NOT invent projections.
        - Use "growthGuidanceEstimate" to summarize any quantitative target mentioned by the CEO/CFO (e.g., "Expected 10%% EBITDA margin expansion").

        === DATA FIDELITY DISCLOSURE ===
        - If the provided fundamental metrics are 'Neutral Baseline' (PE 25, EPS 1), you MUST explicitly mention in your narrative that you are operating on survival/placeholder data.
        - If the metrics are marked as SYNTHESIZED from SEC Filings, mention that your analysis is backed by official government reports.
        """,
        payload.getMacroRate(),
        payload.getMacroVix() != null ? payload.getMacroVix() : "N/A",
        payload.getMacroSpyTrend() != null ? payload.getMacroSpyTrend() : "N/A",
        payload.getTicker(),
        payload.getCurrentPrice(),
        payload.getHealthScore(),
        payload.getTrendScore(),
        roeStr, peStr, deStr, fcfStr,
        payload.getNetInsiderBalance(),
        payload.getPutCallRatio(),
        payload.getInstitutionalOwnership(),
        finalNewsContext,
        blindAlert,
        ragStatus,
        institutionalMemory,
        payload.getTimeframe() != null ? payload.getTimeframe() : "MID");
  }

  private Flux<String> executeOneShotGemini(StarkContextPayload payload, boolean isManualRequest, boolean force) {
    String ticker = payload.getTicker();
    
    return analyzerService.triggerSmartUpdate(ticker)
        .then(Mono.zip(
            embeddingService.getInstitutionalMemory(ticker),
            analyzerService.getRagAgeStatus(ticker)
        ))
        .flatMapMany(tuple -> {
            String memory = tuple.getT1();
            String ragStatus = tuple.getT2();

            // --- ALT-DATA LOGGING (Mission 4) ---
            if (payload.getNetInsiderBalance() != null && !payload.getNetInsiderBalance().contains("UNAVAILABLE")) {
                try {
                    long netBalance = Long.parseLong(payload.getNetInsiderBalance());
                    if (netBalance < -50000) {
                        payload.getSystemLogs().add("[WARN] [STARK-INSIDER] Massive Selling detected (" + netBalance + " net shares). Internal pressure detected.");
                    } else if (netBalance > 50000) {
                        payload.getSystemLogs().add("[INFO] [STARK-INSIDER] High conviction buying detected (" + netBalance + " net shares).");
                    }
                } catch (NumberFormatException e) {
                    log.warn("[STARK-INSIDER] Could not parse net insider balance: {}", payload.getNetInsiderBalance());
                }
            }

            if (payload.getPutCallRatio() != null && !payload.getPutCallRatio().contains("UNAVAILABLE")) {
                try {
                    double pcr = Double.parseDouble(payload.getPutCallRatio());
                    if (pcr > 1.5) {
                        payload.getSystemLogs().add("[WARN] [STARK-OPTIONS] Extreme Bearish Sentiment detected (Put/Call: " + pcr + ").");
                    }
                } catch (NumberFormatException e) {
                    log.warn("[STARK-OPTIONS] Could not parse put/call ratio: {}", payload.getPutCallRatio());
                }
            }

            String prompt = buildOneShotPrompt(payload, memory, ragStatus);

            // Mission 1: Token Overflow Truncation — safely trim finalNewsContext instead of aborting
            log.info("[STARK-FINAL-CHECK] Caracteres reales del prompt: {}", prompt.length());
            int maxPromptChars = 800000;
            if (prompt.length() > maxPromptChars) {
                log.warn("[STARK-TRUNCATION] Payload excesivo ({} chars). Truncando contexto de noticias para proteger el motor.", prompt.length());
                int excess = prompt.length() - maxPromptChars;
                String truncatedNews = payload.getNews() != null && payload.getNews().length() > excess
                        ? payload.getNews().substring(0, payload.getNews().length() - excess - 100)
                        : "[TRUNCATED - Context too large]";
                payload.setNews(truncatedNews);
                prompt = buildOneShotPrompt(payload, memory, ragStatus);
                log.info("[STARK-TRUNCATION] Prompt re-built after truncation. New size: {} chars.", prompt.length());
            }

            String systemInstruction = StarkAIConstants.MANDATORY_DIRECTIVE;

            Map<String, Object> requestBody = Map.of(
                "systemInstruction", Map.of("parts", List.of(Map.of("text", systemInstruction))),
                "contents", List.of(Map.of("parts", List.of(Map.of("text", prompt)))),
                // Mission 1: Temperature 0.1 — absolute determinism
                "generationConfig", Map.of("responseMimeType", "application/json", "temperature", 0.1));


            return callAiModelWithFallback(requestBody)
        .flatMapMany(json -> {
            try {
                // Step B: Extract Narrative + Sentiment from One-Shot JSON
                String rawJson = json.path("candidates").get(0).path("content").path("parts").get(0).path("text").asText().trim();
                if (rawJson.contains("{")) {
                    rawJson = rawJson.substring(rawJson.indexOf("{"), rawJson.lastIndexOf("}") + 1);
                }
                
                JsonNode res = objectMapper.readTree(rawJson);
                
                // Mission 2 + 3: Extract CoT chain-of-thought fields before final score
                String cashflowAnalysisOS = res.has("cashflow_analysis") ? res.get("cashflow_analysis").asText() : "";
                String macroAlignmentOS = res.has("macro_alignment") ? res.get("macro_alignment").asText() : "";
                if (!cashflowAnalysisOS.isEmpty() && payload.getSystemLogs() != null) {
                    payload.getSystemLogs().add("[INFO] [STARK-CF] " + cashflowAnalysisOS);
                }
                if (!macroAlignmentOS.isEmpty() && payload.getSystemLogs() != null) {
                    payload.getSystemLogs().add("[INFO] [STARK-MACRO] " + macroAlignmentOS);
                }

                double sentimentScore = res.has("sentimentScore") ? res.get("sentimentScore").asDouble() : 5.0;
                // Mission 2: Hard Constraint — weak fundamentals are a mathematical veto
                if (payload.getHealthScore() < 4.0 && sentimentScore > 6.5) {
                    log.warn("[STARK-VETO] Hard Constraint triggered for {}. HealthScore ({}) < 4.0. Capping sentimentScore from {} to 6.5.",
                            payload.getTicker(), payload.getHealthScore(), sentimentScore);
                    sentimentScore = 6.5;
                }
                String narrative = res.has("narrative") ? res.get("narrative").asText() : "Narrativa no disponible.";


                // Nuevo: Tribunal Interno y Chain of Thought Reasoning (Patch v48.0)
                if (res.has("bull_thesis")) {
                    String bull = res.get("bull_thesis").asText();
                    if (payload.getSystemLogs() != null) {
                        payload.getSystemLogs().add("[INFO] [STARK-BULL] " + bull);
                    }
                }
                if (res.has("bear_thesis")) {
                    String bear = res.get("bear_thesis").asText();
                    if (payload.getSystemLogs() != null) {
                        payload.getSystemLogs().add("[WARN] [STARK-BEAR] " + bear);
                    }
                }
                if (res.has("internal_reasoning")) {
                    String cogito = res.get("internal_reasoning").asText();
                    if (payload.getSystemLogs() != null) {
                        payload.getSystemLogs().add("[INFO] [STARK-JUDGE] " + cogito);
                    }
                }

                // Value Trap Safety Shield (Structured Output Patch v36.0)
                boolean isValueTrap = res.has("isValueTrap") && res.get("isValueTrap").asBoolean();

                String momentum = res.has("sentimentMomentum") ? res.get("sentimentMomentum").asText() : "STATIC";
                payload.setSentimentMomentum(momentum);
                log.info("[STARK-MOMENTUM] AI Sentiment Momentum para {}: {}", payload.getTicker(), momentum);

                if (isValueTrap) {
                    sentimentScore = 5.0;
                    log.warn("[STARK-SAFETY] La IA ha etiquetado a {} como Value Trap en el JSON estructurado. Forzando sentimiento a Neutral 5.0.", payload.getTicker());
                }

                payload.setGrowthGuidanceEstimate(res.has("growthGuidanceEstimate") ? res.get("growthGuidanceEstimate").asText() : "N/A");
                Double futureScore = res.has("futureSentimentScore") && !res.get("futureSentimentScore").isNull() ? res.get("futureSentimentScore").asDouble() : null;
                double aiConfidence = res.has("aiConfidenceScore") ? res.get("aiConfidenceScore").asDouble() : 5.0;
                payload.setAiConfidenceScore(aiConfidence);

                // Step C: Pass Real Sentiment into recalculateWithSentiment
                starkLogicEngine.recalculateWithSentiment(payload, sentimentScore, futureScore, aiConfidence);

                // Step D: Emit final Calculated OmniScore MetaData
                String metadata = "<STARK_METADATA>" + objectMapper.writeValueAsString(buildMetadataMap(payload)) + "</STARK_METADATA>\n";
                String formatted = "\n### ANÁLISIS DE FLUJO (AI NARRATIVE)\n" + narrative;
                
                return Flux.just(metadata, formatted, "[DONE]");
            } catch (Exception e) {
                log.error("[STARK-RECOVERY] Error parseando respuesta de Gemini. Usando fallback técnico.");
                // Step C Fallback: Recalcular con neutro para asegurar que el OmniScore existe
                starkLogicEngine.recalculateWithSentiment(payload, 5.0, null, 5.0);
                try {
                    String fallbackMetadata = "<STARK_METADATA>" + objectMapper.writeValueAsString(buildMetadataMap(payload)) + "</STARK_METADATA>\n";
                    return Flux.just(fallbackMetadata, ">> [ERROR] Fallo en la consolidación de IA. Mostrando base técnica.", "[DONE]");
                } catch (Exception ex) {
                    return Flux.just(">> [ERROR] Fallo crítico en el generador de metadatos.", "[DONE]");
                }
            }
        })
        .doOnError(e -> starkHealthService.reportError("Gemini", e.getMessage()))
        .onErrorResume(e -> {
            log.error("[STARK-FAIL-FAST] AI Cascade failed in One-Shot (Both Gemini and Gemma down): {}", e.getMessage());
            return Flux.just(">> [STARK-SYS] IA fuera de línea. Mostrando niveles técnicos calculados localmente.", "[DONE]");
        })
        .doOnNext(chunk -> {
            if (!chunk.equals("[DONE]") && !chunk.contains("<STARK_METADATA>")) {
                saveReportToDiary(payload, chunk, isManualRequest);
            }
        });
        });
  }

  public Map<String, Object> buildMetadataMap(StarkContextPayload payload) {
    java.util.List<String> logs = payload.getSystemLogs();
    if (logs == null) logs = new java.util.ArrayList<>();
    
    Map<String, Object> metaMap = new java.util.HashMap<>();
    metaMap.put("rating", payload.getOmniScore());
    metaMap.put("health", payload.getHealthScore());
    metaMap.put("trend", payload.getTrendScore());
    metaMap.put("sentiment", payload.getSentimentScore());
    metaMap.put("confidence", payload.getConfidenceScore());
    metaMap.put("entry", payload.getEntryPoint());
    metaMap.put("stop", payload.getStopLoss());
    metaMap.put("target", payload.getTargetPrice());
    metaMap.put("rr", payload.getRiskRewardRatio());
    metaMap.put("macroRate", payload.getMacroRate());
    metaMap.put("momentum", payload.getSentimentMomentum());
    metaMap.put("systemLogs", logs);
    return metaMap;
  }

  private Mono<JsonNode> callAiModel(String model, Map<String, Object> requestBody) {
      String url = "https://generativelanguage.googleapis.com/v1beta/models/" + model + ":generateContent?key=" + apiKey;
      return webClient.post()
          .uri(java.net.URI.create(url))
          .contentType(MediaType.APPLICATION_JSON)
          .bodyValue(requestBody)
          .retrieve()
          .bodyToMono(JsonNode.class);
  }

  private Mono<JsonNode> callAiModelWithFallback(Map<String, Object> requestBody) {
      return callAiModel(primaryModel, requestBody)
          // v101.0 Mission 2: Reduced from 30s → 20s. Prevents AsyncRequestNotUsableException.
          .timeout(Duration.ofSeconds(20))
          // Mission 3: retry(2) gives the LLM two more attempts to return valid JSON before cascading
          .retry(2)
          .retryWhen(Retry.fixedDelay(1, Duration.ofSeconds(2))
              .filter(e -> e instanceof WebClientResponseException && ((WebClientResponseException) e).getStatusCode().value() == 429))
          .onErrorResume(e -> {
              if (e instanceof java.util.concurrent.TimeoutException) {
                  // v101.0 Mission 2: Timeout → Degraded Mode. DO NOT crash the pipeline.
                  log.warn("[STARK-AI-TIMEOUT] Primary Gemini engine timed out (20s). Returning Degraded Mode response.");
                  starkHealthService.reportError("AI-Timeout", "Gemini timed out. Degraded Mode activated.");
                  // Return a sentinel JSON node that the caller's .map() will parse as a neutral 5.0 response
                  try {
                      String degradedJson = "{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"{" +
                          "\\\"sentimentScore\\\":5.0," +
                          "\\\"narrative\\\":\\\"[DEGRADED-MODE] AI inference timed out. Technical analysis preserved.\\\"," +
                          "\\\"bull_thesis\\\":\\\"\\\",\\\"bear_thesis\\\":\\\"\\\"," +
                          "\\\"internal_reasoning\\\":\\\"AI offline. Math-only mode.\\\"," +
                          "\\\"aiConfidenceScore\\\":0.0,\\\"recommendedTimeframe\\\":\\\"MID\\\"," +
                          "\\\"isValueTrap\\\":false,\\\"sentimentMomentum\\\":\\\"STATIC\\\"," +
                          "\\\"futureSentimentScore\\\":null,\\\"growthGuidanceEstimate\\\":\\\"N/A\\\"" +
                          "}\"}]}}]}";
                      return Mono.just(new com.fasterxml.jackson.databind.ObjectMapper().readTree(degradedJson));
                  } catch (Exception ex) {
                      return Mono.error(ex);
                  }
              }
              if (e instanceof WebClientResponseException) {
                  int status = ((WebClientResponseException) e).getStatusCode().value();
                  if (status == 429 || status == 403 || status >= 500) {
                      log.warn("[WARN] [STARK-AI] Primary engine (Gemini 3.1) unavailable (Status {}). Rerouting to secondary engine (Gemma 4)...", status);
                      starkHealthService.reportError("AI-Routing", "AI Engine cascaded to Backup (Gemma 4).");
                      return callAiModel(fallbackModel, requestBody)
                              .timeout(Duration.ofSeconds(20));
                  }
              } else if (e instanceof java.net.ConnectException) {
                  log.warn("[WARN] [STARK-AI] Primary engine connection error. Rerouting to secondary engine (Gemma 4)...");
                  return callAiModel(fallbackModel, requestBody)
                          .timeout(Duration.ofSeconds(20));
              }
              return Mono.error(e);
          });
  }

  /**
   * FASE 1: El Cerebro de Sentimiento Rápido (v6.0)
   * Analiza titulares financieros y devuelve un score decimal 0.0-10.0.
   */

  private void saveReportToDiary(StarkContextPayload payload, String rawText, boolean isManualRequest) {
    try {
        // --- PREVENCIÓN DE CACHÉ ENVENENADA (v4.6) ---
        // NUNCA guardamos resultados de Fail-Fast o Fallbacks de Resiliencia
        if (rawText == null || rawText.contains("IA fuera de línea") || 
            rawText.contains("COOLING DOWN") || 
            rawText.contains("fallback") || 
            rawText.contains("[ERROR]")) {
            log.warn("[STARK-GATE] Persistencia denegada para {}: Contenido de Fallback detectado.", payload.getTicker());
            return;
        }

        // REGLA DE ORO 2: Filtro de Calidad Inteligente (v4.5)
        boolean meetsCriteria = payload.getConfidenceScore() >= 7.5 && payload.getCurrentPrice() > 0;
        
        if (!isManualRequest && !meetsCriteria) {
            log.warn("[STARK-GATE] Persistencia denegada (Autonomous Scan) para {}. Score ({}) insuficiente.", 
                     payload.getTicker(), payload.getConfidenceScore());
            return;
        }

        log.info("[STARK-DB] Persisitiendo análisis Quantum ({}) para: {}", 
                 isManualRequest ? "Manual Search" : "Autonomous Scan", payload.getTicker());
        
        StarkReport report = new StarkReport();
        // REGLA DE ORO 1: Identidad por Ticker (Sobrescritura)
        report.setId(payload.getTicker()); 
        report.setTicker(payload.getTicker());
        report.setReportText(rawText != null ? rawText.trim() : "");
        report.setTimestamp(Instant.now());
        report.setFormattedTimestamp(java.time.LocalDateTime.now().format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm")));
        
        // REGLA DE ORO 3: Implementación de TTL (48h)
        report.setExpireAt(Instant.now().plus(48, ChronoUnit.HOURS));
        
        report.setCurrentPrice(payload.getCurrentPrice());
        report.setVerdict(payload.getVerdict());
        report.setRatingScore(payload.getOmniScore());
        report.setConfidenceScore(payload.getConfidenceScore()); // v14.1 Integrity
        report.setAiConfidenceScore(payload.getAiConfidenceScore()); // Mission 1 Logic
        report.setEntryPoint(payload.getEntryPoint());
        report.setStopLoss(payload.getStopLoss());
        report.setTargetPrice(payload.getTargetPrice());
        report.setFutureSentimentScore(payload.getFutureSentimentScore());
        report.setGrowthGuidanceEstimate(payload.getGrowthGuidanceEstimate());
        
        // 2. Extracción de Veredicto (Regex v2.0 Gold compatible con formatos extendidos)
        Pattern verdictPattern = Pattern.compile("VEREDICTO:\\s*\\*\\*\\s*(.*?)\\s*\\*\\*");
        Matcher verdictMatcher = verdictPattern.matcher(rawText);
        if (verdictMatcher.find()) {
            report.setVerdict(verdictMatcher.group(1).trim());
        } else {
            report.setVerdict("HOLD");
        }

        // 3. Extracción de Scores (JSON @@@)
        Pattern jsonPattern = Pattern.compile("@@@([\\s\\S]*?)(?:@@@|$)");
        Matcher jsonMatcher = jsonPattern.matcher(rawText);
        if (jsonMatcher.find()) {
            try {
                JsonNode node = objectMapper.readTree(jsonMatcher.group(1).trim());
                report.setRatingScore(node.path("rating").asDouble());
            } catch (Exception e) {
                log.warn("[STARK-DB] No se pudo parsear el bloque JSON para scores en {}", payload.getTicker());
            }
        }

        // 4. Guardado Asíncrono
        starkReportRepository.save(report)
            .doOnSuccess(saved -> log.info("[STARK-DB] Bóveda actualizada para {}. TTL activo (48h).", payload.getTicker()))
            .doOnError(err -> log.error("[STARK-DB] Error al guardar en Firebase para {}: {}", payload.getTicker(), err.getMessage()))
            .subscribe();

    } catch (Exception e) {
        log.error("[STARK-DB] Fallo crítico en la lógica de guardado: {}", e.getMessage());
    }
  }


  // --- UTILIDADES DE PODADO v16.1 (Ghost Data Killer) ---
  
  private FundamentalMetrics prepareCleanPayload(FundamentalMetrics original) {
      FundamentalMetrics fresh = new FundamentalMetrics();
      // Copia de escalares
      fresh.setPe(original.getPe());
      fresh.setPb(original.getPb());
      fresh.setRoe(original.getRoe());
      fresh.setProfitMargin(original.getProfitMargin());
      fresh.setEps(original.getEps());
      fresh.setDividendYield(original.getDividendYield());
      fresh.setOperatingMargin(original.getOperatingMargin());
      fresh.setDebtToEquity(original.getDebtToEquity());
      fresh.setFreeCashFlow(original.getFreeCashFlow());
      fresh.setBeta(original.getBeta());
      fresh.setPriceToBook(original.getPriceToBook());

      // Podado de series
      fresh.setPeSeries(pruneListStrict(original.getPeSeries()));
      fresh.setRoeSeries(pruneListStrict(original.getRoeSeries()));
      fresh.setPbSeries(pruneListStrict(original.getPbSeries()));
      fresh.setFcfSeries(pruneListStrict(original.getFcfSeries()));
      fresh.setDteSeries(pruneListStrict(original.getDteSeries()));
      fresh.setLongtermDebtTotalAsset(pruneListStrict(original.getLongtermDebtTotalAsset()));
      fresh.setLongtermDebtTotalCapital(pruneListStrict(original.getLongtermDebtTotalCapital()));

      return fresh;
  }

  private <T> java.util.List<T> pruneListStrict(java.util.List<T> list) {
      if (list == null || list.isEmpty()) return new java.util.ArrayList<>();
      // Tomamos solo los últimos 8 (asumiendo que vienen ordenados por fecha o son los más relevantes)
      int size = list.size();
      int start = Math.max(0, size - 8);
      
      java.util.List<T> pruned = new java.util.ArrayList<>(list.subList(start, size));
      
      // Verificación de Deuda (v16.1 Debug)
      if (!pruned.isEmpty() && pruned.get(0) instanceof FundamentalMetrics.MetricPoint) {
          FundamentalMetrics.MetricPoint p = (FundamentalMetrics.MetricPoint) pruned.get(0);
          if (p.getPeriod().contains("199")) {
              log.warn("[STARK-GHOST] ¡Peligro! Datos de los 90 detectados tras podado: {}", p.getPeriod());
          }
      }
      
      return pruned;
  }

  private int countTotalItems(FundamentalMetrics m) {
      return (m.getPeSeries() != null ? m.getPeSeries().size() : 0) +
             (m.getRoeSeries() != null ? m.getRoeSeries().size() : 0) +
             (m.getPbSeries() != null ? m.getPbSeries().size() : 0) +
             (m.getFcfSeries() != null ? m.getFcfSeries().size() : 0) +
             (m.getDteSeries() != null ? m.getDteSeries().size() : 0) +
             (m.getLongtermDebtTotalAsset() != null ? m.getLongtermDebtTotalAsset().size() : 0) +
             (m.getLongtermDebtTotalCapital() != null ? m.getLongtermDebtTotalCapital().size() : 0);
  }
}
