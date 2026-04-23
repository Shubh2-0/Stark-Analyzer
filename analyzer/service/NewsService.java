package com.stark.analyzer.service;

import com.stark.analyzer.dto.CompanyOverviewCache;
import com.stark.analyzer.dto.CompanyPriceCache;
import com.stark.analyzer.dto.FundamentalMetrics;
import com.stark.analyzer.repository.OverviewCacheRepository;
import com.stark.analyzer.repository.PriceCacheRepository;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import com.fasterxml.jackson.databind.JsonNode;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.Date;
import java.util.HashMap;
import java.util.Map;

@Service
@Slf4j
public class NewsService {

    private final WebClient webClient;
    private final OverviewCacheRepository overviewCacheRepository;
    private final PriceCacheRepository priceCacheRepository;
    private final YahooFinanceService yahooFinanceService;

    @Value("${alphavantage.api.key}")
    private String apiKey;

    @Value("${news.api.key}")
    private String newsApiKey;

    @Value("${finnhub.api.key:}")
    private String finnhubApiKey;

    @Value("${fmp.api.key:}")
    private String fmpApiKey;

    public NewsService(WebClient.Builder webClientBuilder, 
                       OverviewCacheRepository overviewCacheRepository, 
                       PriceCacheRepository priceCacheRepository,
                       YahooFinanceService yahooFinanceService) {
        this.webClient = webClientBuilder
                .baseUrl("https://www.alphavantage.co/query")
                .defaultHeader("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36")
                .build();
        this.overviewCacheRepository = overviewCacheRepository;
        this.priceCacheRepository = priceCacheRepository;
        this.yahooFinanceService = yahooFinanceService;
    }

    public Mono<String> getRecentNews(String ticker) {
        log.info("Obteniendo noticias para: {}", ticker);
        
        return webClient.get()
                .uri(uriBuilder -> uriBuilder
                        .queryParam("function", "NEWS_SENTIMENT")
                        .queryParam("tickers", ticker)
                        .queryParam("limit", 20)
                        .queryParam("apikey", apiKey)
                        .build())
                .retrieve()
                .bodyToMono(JsonNode.class)
                .flatMap(jsonNode -> {
                    if (jsonNode.has("Information") || jsonNode.has("Note")) {
                        return Mono.error(new RuntimeException("Límite de API de Alpha Vantage alcanzado"));
                    }
                    
                    StringBuilder sb = new StringBuilder();
                    if (jsonNode.has("feed") && jsonNode.get("feed").isArray() && jsonNode.get("feed").size() > 0) {
                        int count = 0;
                        for (JsonNode article : jsonNode.get("feed")) {
                            if (count >= 20) break;
                            String headline = article.path("title").asText("");
                            String summary = article.path("summary").asText("");
                            
                            sb.append("[").append(count + 1).append("] Titular: ")
                              .append(headline)
                              .append(" | Snippet: ")
                              .append(summary)
                              .append("\n");
                            count++;
                        }
                    } else {
                        sb.append("No se encontraron titulares relevantes en Alpha Vantage.");
                    }
                    return Mono.just(sb.toString());
                })
                .doOnSuccess(response -> log.info("Noticias consultadas exitosamente para: {}", ticker))
                .onErrorResume(error -> {
                    log.warn("Falla en Alpha Vantage al obtener noticias para {}: {}. Ejecutando Plan B...", ticker, error.getMessage());
                    return getFallbackNews(ticker).map(news -> "[STARK-SHIELD-TRIGGER]" + news);
                });
    }

    private Mono<String> getFallbackNews(String ticker) {
        log.info("Llamando a NewsAPI (Fallback) para: {}", ticker);
        return webClient.get()
                .uri("https://newsapi.org/v2/everything?q=" + ticker + "&domains=bloomberg.com,reuters.com,wsj.com,cnbc.com,marketwatch.com,finance.yahoo.com&pageSize=20&apiKey=" + newsApiKey)
                .retrieve()
                .bodyToMono(JsonNode.class)
                .map(jsonNode -> {
                    StringBuilder sb = new StringBuilder();
                        int count = 0;
                        if (jsonNode.has("articles") && jsonNode.get("articles").isArray()) {
                            for (JsonNode article : jsonNode.get("articles")) {
                                if (count >= 20) break;
                                String headline = article.path("title").asText("");
                                String summary = article.path("description").asText("");

                                sb.append("[").append(count + 1).append("] Titular: ")
                                  .append(headline)
                                  .append(" | Snippet: ")
                                  .append(summary)
                                  .append("\n");
                                count++;
                            }
                        }
                        if (count == 0) {
                            sb.append("No se encontraron titulares relevantes en el Fallback.");
                        }
                    return sb.toString();
                })
                .doOnSuccess(response -> log.info("Noticias rescatadas exitosamente vía NewsAPI para: {}", ticker))
                .doOnError(error -> log.error("Error en Fallback de noticias (NewsAPI) para {}: {}", ticker, error.getMessage()))
                .onErrorReturn("No se pudieron obtener noticias de ninguna fuente para " + ticker);
    }

    /**
     * Protocolo Centinela: Obtención de próxima fecha de earnings vía Finnhub.
     */
    public Mono<String> getNextEarningsDate(String ticker) {
        log.info("[STARK-CENTINELA] Consultando calendario de ganancias Finnhub para {}", ticker);
        
        java.time.LocalDate now = java.time.LocalDate.now();
        java.time.LocalDate future = now.plusDays(45); // Miramos mes y medio a futuro
        
        String finnhubToken = finnhubApiKey.isEmpty() ? "TU_FINNHUB_KEY" : finnhubApiKey;
        String url = String.format("https://finnhub.io/api/v1/calendar/earnings?from=%s&to=%s&symbol=%s&token=%s", 
                now, future, ticker, finnhubToken);

        return webClient.get()
                .uri(java.net.URI.create(url))
                .retrieve()
                .bodyToMono(JsonNode.class)
                .timeout(java.time.Duration.ofMillis(3000))
                .map(json -> {
                    JsonNode calendar = json.path("earningsCalendar");
                    if (calendar.isArray() && !calendar.isEmpty()) {
                        String date = calendar.get(0).path("date").asText("N/A");
                        log.info("[STARK-CENTINELA] Próximo reporte para {}: {}", ticker, date);
                        return date;
                    }
                    return "N/A";
                })
                .onErrorResume(e -> {
                    log.error("[STARK-CENTINELA] Fallo al obtener calendario para {}: {}", ticker, e.getMessage());
                    return Mono.just("N/A");
                });
    }

    public Mono<Map<String, String>> getCurrentPrice(String ticker) {
        log.info("[STARK-SHIELD] Iniciando búsqueda de precio para: {}", ticker);
        
        return checkMicroCache(ticker)
            .switchIfEmpty(Mono.defer(() -> getFallbackAlphaVantagePrice(ticker)))
            .onErrorResume(error -> {
                log.warn("[STARK-SHIELD] Fallo AV en precio para {}. Saltando escudo a Yahoo v7.", ticker);
                return yahooFinanceService.getBasicFundamentals(ticker)
                    .map(rawJson -> {
                        Map<String, String> data = new java.util.HashMap<>();
                        data.put("shield_trigger", "true");
                        try {
                            com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
                            com.fasterxml.jackson.databind.JsonNode rootNode = mapper.readTree(rawJson);
                            com.fasterxml.jackson.databind.JsonNode resultNode = rootNode.path("quoteResponse").path("result").get(0);
                            
                            if (resultNode != null && !resultNode.isMissingNode()) {
                                String price = resultNode.path("regularMarketPrice").asText("N/A");
                                String change = resultNode.path("regularMarketChangePercent").asText("0.0");
                                data.put("price", price);
                                data.put("change", change);
                                log.info("[STARK-SHIELD] Precio rescatado de RAW Yahoo para {}: {}", ticker, price);
                            }
                        } catch (Exception e) {
                            log.error("[STARK-SHIELD] Error fatal parseando precio Yahoo: {}", e.getMessage());
                        }
                        return data;
                    });
            });
    }

    private Mono<Map<String, String>> checkMicroCache(String ticker) {
        return priceCacheRepository.findById(ticker)
                .filter(cache -> cache.getUpdatedAt() != null && cache.getUpdatedAt().after(new Date(System.currentTimeMillis() - 5L * 60L * 1000L)))
                .map(cache -> {
                    log.info("[STARK-CACHE] HIT: Micro-Caché de precio para {}", ticker);
                    return Map.of("price", cache.getPrice(), "change", cache.getChange());
                });
    }

    private Mono<Map<String, String>> getFallbackAlphaVantagePrice(String ticker) {
        log.info("[STARK-SHIELD] Consultando AlphaVantage para precio: {}", ticker);
        return webClient.get()
                .uri(uriBuilder -> uriBuilder
                        .queryParam("function", "GLOBAL_QUOTE")
                        .queryParam("symbol", ticker)
                        .queryParam("apikey", apiKey)
                        .build())
                .retrieve()
                .bodyToMono(JsonNode.class)
                .flatMap(jsonNode -> {
                    if (jsonNode == null || jsonNode.has("Note") || jsonNode.has("Information")) {
                        return Mono.<Map<String, String>>error(new RuntimeException("Rate Limit alcanzado en Alpha Vantage"));
                    }

                    Map<String, String> result = new HashMap<>();
                    if (jsonNode.has("Global Quote") && !jsonNode.get("Global Quote").isEmpty()) {
                        JsonNode quote = jsonNode.get("Global Quote");
                        result.put("price", quote.path("05. price").asText("N/A"));
                        result.put("change", quote.path("10. change percent").asText("0.0"));
                        result.put("volume", quote.path("06. volume").asText("0"));
                    } else {
                        return Mono.<Map<String, String>>error(new RuntimeException("Sin datos en Alpha Vantage"));
                    }
                    
                    CompanyPriceCache newCache = new CompanyPriceCache();
                    newCache.setTicker(ticker);
                    newCache.setPrice(result.get("price"));
                    newCache.setChange(result.get("change"));
                    newCache.setUpdatedAt(new Date());
                    
                    return priceCacheRepository.save(newCache).thenReturn(result);
                });
    }

    /**
     * Sistema de Rescate de Fundamentales (v15.5 Cascade).
     * Secuencia: Finnhub (1.2s timeout) -> FMP -> None.
     */
    public Mono<String> getFundamentalRescue(String ticker, double currentPrice) {
        log.info("[STARK-AUTH] Iniciando rescate de fundamentales para {} con llaves configuradas (Finnhub: {}, FMP: {})", 
                ticker, !finnhubApiKey.isEmpty(), !fmpApiKey.isEmpty());

        String finnhubApiKeyToUse = finnhubApiKey.isEmpty() ? "TU_FINNHUB_KEY" : finnhubApiKey;
        String fmpApiKeyToUse = fmpApiKey.isEmpty() ? "TU_FMP_KEY" : fmpApiKey;

        String finnhubUrl = String.format("https://finnhub.io/api/v1/stock/metric?symbol=%s&metric=all&token=%s", ticker, finnhubApiKeyToUse);
        String fmpUrl = String.format("https://financialmodelingprep.com/api/v3/key-metrics-ttm/%s?limit=1&apikey=%s", ticker, fmpApiKeyToUse);

        // 1. Llamada Primaria: Finnhub
        return webClient.get()
                .uri(java.net.URI.create(finnhubUrl))
                .retrieve()
                .onStatus(status -> status.isError(), response -> {
                    log.error("[STARK-RESCUE] Finnhub error HTTP: {} para {}", response.statusCode(), ticker);
                    return response.createException().flatMap(Mono::error);
                })
                .bodyToMono(JsonNode.class)
                .timeout(java.time.Duration.ofMillis(2500))
                .flatMap(json -> {
                    try {
                        JsonNode metricsNode = json.path("metric");
                        com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
                        FundamentalMetrics metrics = mapper.convertValue(metricsNode, FundamentalMetrics.class);
                        
                        // --- ROE FALLBACK v15.5 ---
                        if (metrics.getRoe() == 0.0 && currentPrice > 0) {
                            double eps = metrics.getEps();
                            double pb = metrics.getPriceToBook();
                            if (pb > 0) {
                                double bookValue = currentPrice / pb;
                                if (bookValue != 0) {
                                    double calcRoe = (eps / bookValue) * 100;
                                    metrics.setRoe(calcRoe);
                                    log.info("[STARK-RESCUE] ROE calculado manualmente para {}: {}% (EPS: {}, Price: {}, P/B: {})", 
                                             ticker, String.format("%.2f", calcRoe), eps, currentPrice, pb);
                                }
                            }
                        }

                        log.info("[STARK-RESCUE] Fundamentales recuperados de Finnhub para {}", ticker);
                        return Mono.just(serializeMetricsToJson(metrics));
                    } catch (Exception e) {
                        log.error("[STARK-RESCUE] Error mapeando Finnhub para {}: {}", ticker, e.getMessage());
                        return Mono.error(e);
                    }
                })
                .onErrorResume(e -> {
                    log.error("[STARK-RESCUE] Finnhub falló para {} (Error: {}). FMP deshabilitado por Error 403.", ticker, e.getMessage());
                    return Mono.just(serializeMetricsToJson(new FundamentalMetrics()));
                });
    }

    private String serializeMetricsToJson(FundamentalMetrics metrics) {
        try {
            return new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(metrics);
        } catch (Exception e) {
            log.error("[STARK-SERIALIZE-ERROR] Error serializando métricas: {}", e.getMessage());
            return "{}";
        }
    }

    public Mono<CompanyOverviewCache> getCompanyOverview(String ticker, boolean force, double currentPrice) {
        if (force) {
            log.info("[STARK-FORCE] Bypass de caché para {}. Consultando APIs...", ticker);
            return fetchAndCacheCompanyOverview(ticker, currentPrice);
        }

        log.info("[STARK-SHIELD] Consultando Escudo 1: Firestore (24h) para {}", ticker);

        return overviewCacheRepository.findById(ticker)
                .filter(cache -> {
                    // Verificación de antigüedad (24 horas)
                    long ttlInMs = 24L * 60L * 60L * 1000L;
                    boolean isFresh = cache.getUpdatedAt() != null && 
                                     cache.getUpdatedAt().after(new Date(System.currentTimeMillis() - ttlInMs));
                    
                    // Verificación de integridad de datos clave
                    boolean hasData = cache.getSma50() != null && !cache.getSma50().equals("Desconocido");
                    
                    return isFresh && hasData;
                })
                .doOnNext(hit -> log.info("[STARK-CACHE] HIT: Fundamentales rescatados de Firestore para {}", ticker))
                .switchIfEmpty(Mono.defer(() -> fetchAndCacheCompanyOverview(ticker, currentPrice)));
    }

    private Mono<CompanyOverviewCache> fetchAndCacheCompanyOverview(String ticker, double currentPrice) {
        log.info("[STARK-SHIELD] Escudo 2: Consultando Alpha Vantage para {}", ticker);
        return webClient.get()
                .uri(uriBuilder -> uriBuilder
                        .queryParam("function", "OVERVIEW")
                        .queryParam("symbol", ticker)
                        .queryParam("apikey", apiKey)
                        .build())
                .retrieve()
                .bodyToMono(String.class)
                .flatMap(responseBody -> {
                    // Blindaje contra Caché Envenenado (v3.6)
                    if (responseBody.contains("Information") || responseBody.contains("Note") || responseBody.contains("Limit")) {
                        log.warn("[STARK-SHIELD] Bloqueando guardado en caché: Respuesta de AV contiene advertencias de límite.");
                        return Mono.error(new RuntimeException("Alpha Vantage Rate Limit Detectado en String"));
                    }

                    try {
                        com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
                        JsonNode jsonNode = mapper.readTree(responseBody);

                        if (jsonNode == null || jsonNode.isEmpty() || jsonNode.has("Note") || jsonNode.has("Information")) {
                            return Mono.error(new RuntimeException("Alpha Vantage Rate Limit en JSON"));
                        }
                        
                        // Mapeo automático vía DTO
                        FundamentalMetrics metrics = mapper.convertValue(jsonNode, FundamentalMetrics.class);

                        // --- ROE FALLBACK v15.5 ---
                        if (metrics.getRoe() == 0.0 && currentPrice > 0) {
                            double eps = metrics.getEps();
                            double pb = metrics.getPriceToBook();
                            if (pb > 0) {
                                double calcRoe = (eps * pb / currentPrice) * 100;
                                metrics.setRoe(calcRoe);
                                log.info("[STARK-RESCUE] ROE (AlphaVantage) calculado manualmente para {}: {}%", ticker, String.format("%.2f", calcRoe));
                            }
                        }

                        String overviewData = serializeMetricsToJson(metrics);

                        CompanyOverviewCache cache = new CompanyOverviewCache();
                        cache.setTicker(ticker);
                        cache.setOverviewData(overviewData);
                        cache.setSma50(jsonNode.hasNonNull("50DayMovingAverage") ? jsonNode.get("50DayMovingAverage").asText() : "Desconocido");
                        cache.setSma200(jsonNode.hasNonNull("200DayMovingAverage") ? jsonNode.get("200DayMovingAverage").asText() : "Desconocido");
                        cache.setSector(jsonNode.hasNonNull("Sector") ? jsonNode.get("Sector").asText() : "Unknown");
                        cache.setUpdatedAt(new Date());
                        
                        return overviewCacheRepository.save(cache);
                    } catch (Exception e) {
                        return Mono.error(e);
                    }
                })
                .doOnSuccess(res -> log.info("[STARK-SHIELD] Escudo 2 (Alpha Vantage) exitoso para {}", ticker))
                .onErrorResume(error -> {
                    log.warn("[STARK-SHIELD] Escudo 2 falló para {}: {}. Saltando al Escudo Final: Yahoo v7/v8 Cascade.", ticker, error.getMessage());
                    return getFallbackYahooOverview(ticker, currentPrice);
                });
    }

    private Mono<CompanyOverviewCache> getFallbackYahooOverview(String ticker, double currentPrice) {
        // En cadencia reactiva recuperamos: Precios/SMAs de Yahoo + Fundamentales en Cascada
        return Mono.zip(
                yahooFinanceService.getBasicFundamentals(ticker),
                getFundamentalRescue(ticker, currentPrice)
        ).flatMap(tuple -> {
            String rawYahooJsonResponse = tuple.getT1();
            String fundamentalJson = tuple.getT2();

            CompanyOverviewCache overviewCache = new CompanyOverviewCache();
            overviewCache.setTicker(ticker);

            try {
                com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
                com.fasterxml.jackson.databind.JsonNode rootNode = mapper.readTree(rawYahooJsonResponse);
                com.fasterxml.jackson.databind.JsonNode resultNode = rootNode.path("quoteResponse").path("result").get(0);

                if (resultNode != null && !resultNode.isMissingNode()) {
                    overviewCache.setSma50(resultNode.path("fiftyDayAverage").asText("0.00"));
                    overviewCache.setSma200(resultNode.path("twoHundredDayAverage").asText("0.00"));
                    overviewCache.setSector(resultNode.path("sector").asText("Unknown"));
                    
                    // Inyectamos el JSON de fundamentales rescatado (Finnhub/FMP)
                    overviewCache.setOverviewData(fundamentalJson);
                    overviewCache.setUpdatedAt(new java.util.Date());
                    log.info("[STARK-SHIELD] Rescate híbrido completado para {}: Yahoo Técnicos + Rescate Cascada Fundamentales.", ticker);
                } else {
                    overviewCache.setSma50("Desconocido");
                    overviewCache.setSma200("Desconocido");
                    overviewCache.setOverviewData(fundamentalJson);
                    overviewCache.setUpdatedAt(new java.util.Date());
                }
            } catch (Exception e) {
                log.error("[STARK-SHIELD] Error crítico en rescate híbrido para {}: {}", ticker, e.getMessage());
                overviewCache.setOverviewData(fundamentalJson);
                overviewCache.setUpdatedAt(new java.util.Date());
            }
            
            return overviewCacheRepository.save(overviewCache);
        });
    }
}
