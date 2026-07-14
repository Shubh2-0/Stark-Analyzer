# Architecture & System Design Documentation

This document describes the architectural layout, patterns, and design trade-offs chosen for the Stark Analyzer backend system.

---

## 1. High-Level Architecture

Stark Analyzer is structured as a **Reactive Microservice Backend** utilizing a non-blocking event-driven loop pattern (Spring WebFlux). This design choice is optimized for handle-heavy network operations (REST polling, WebSocket connections, and external API requests).

```
                      ┌──────────────────────┐
                      │    Client / Client   │
                      └──────────┬───────────┘
                                 │ HTTP / WebSockets
                                 ▼
                      ┌──────────────────────┐
                      │  AnalyzerController  │
                      └──────────┬───────────┘
                                 │
         ┌───────────────────────┼───────────────────────┐
         ▼                       ▼                       ▼
┌──────────────────┐    ┌──────────────────┐    ┌──────────────────┐
│   NewsService    │    │ SectorCacheServ. │    │  GeminiService   │
└────────┬─────────┘    └────────┬─────────┘    └────────┬─────────┘
         │                       │                       │
         ▼                       ▼                       ▼
┌──────────────────┐    ┌──────────────────┐    ┌──────────────────┐
│  Polled API Feeds│    │ PostgreSQL DB    │    │ Gemini LLM API   │
└──────────────────┘    └──────────────────┘    └──────────────────┘
```

---

## 2. Ingestion & Event Processing Flow

1. **Scheduling & Ingestion:** The `NewsService` runs reactive schedules to fetch news summaries from predefined financial sector endpoints.
2. **Analysis & Scoring:** Once a payload is retrieved, it is emitted into a WebFlux reactive pipeline. The pipeline streams data into the `GeminiService` to score the article sentiment (Positive/Neutral/Negative, converted to a -1.0 to 1.0 range).
3. **Database Write:** The results are asynchronously persisted into the PostgreSQL database.
4. **Signal Notification:** The `AnalyzerController` serves as the API gateway to fetch the latest signals or open a live WebSocket connection to stream updates.

---

## 3. Key Design Patterns

### Reactive Pipelines (Project Reactor)
Instead of allocating a thread per incoming feed (which degrades performance under network latency), the application relies on Mono/Flux operators. This allows a CPU core to yield execution while waiting for external APIs, scaling the ingestion pipeline without thread starvation.

### Resilient Fallback Mechanics
LLM APIs can suffer from latency spikes or rate limiting. The `GeminiService` implements a reactive fallback structure (`onErrorResume`) that uses locally cached metadata if the remote LLM API fails to respond within a 3000ms deadline.

---

## 4. Performance Optimizations

### ObjectMapper Singleton Cache
During profiling with visual tools, we detected CPU spikes on high-throughput paths. The cause was inline allocations of `new ObjectMapper()` inside reactive stream map operators. 
Since `ObjectMapper` is thread-safe after setup, instantiating it on every event is an anti-pattern. We resolved this by refactoring Jackson processing to use shared static final instances:

```java
private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
```
This change eliminated GC overhead and smoothed out memory utilization.
