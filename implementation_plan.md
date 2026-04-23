# Implementation Plan - Institutional Dynamic Weighting (Timeframe-Based)

Esta actualización permite al usuario elegir su horizonte de inversión, ajustando dinámicamente cómo el motor Stark pondera los datos Técnicos, Fundamentales y de Sentimiento.

## User Review Required

> [!IMPORTANT]
> **Cambio de Pesos**: El score final (OmniScore) ahora variará significativamente dependiendo del marco temporal seleccionado. Un "Hold (Long)" priorizará el valor intrínseco (70% Fundamental), mientras que un "Swing (Short)" ignorará casi por completo los balances para enfocarse en momentum (60% Técnico).
> **Persistencia**: El timeframe se propagará a través de todo el flujo, desde el frontend hasta la persistencia en Firestore.

## Proposed Changes

### 1. Núcleo Lógico (Backend)

#### [MODIFY] [StarkContextPayload.java](file:///c:/Users/ASUS/Downloads/Stark-Analyzer-project/backend/src/main/java/com/stark/analyzer/dto/StarkContextPayload.java)
- Añadir campo `private String timeframe;`.

#### [MODIFY] [StarkLogicEngine.java](file:///c:/Users/ASUS/Downloads/Stark-Analyzer-project/backend/src/main/java/com/stark/analyzer/service/StarkLogicEngine.java)
- Actualizar `evaluate` para aceptar `String timeframe`.
- Actualizar `recalculateWithSentiment` para usar la nueva lógica de ponderación dinámica:
    - **SHORT**: Fund(10%), Tech(60%), Sent(30%).
    - **MID**: Fund(45%), Tech(35%), Sent(20%).
    - **LONG**: Fund(70%), Tech(15%), Sent(15%).
- Añadir log: `[STARK-SYS] Calibrando pesos para horizonte: {timeframe}`.

### 2. Orquestación y APIs

#### [MODIFY] [AnalyzerController.java](file:///c:/Users/ASUS/Downloads/Stark-Analyzer-project/backend/src/main/java/com/stark/analyzer/controller/AnalyzerController.java)
- Actualizar el endpoint de streaming para aceptar `@RequestParam(defaultValue = "MID") String timeframe`.
- Propagar el parámetro a `GeminiService` y `StarkLogicEngine`.

#### [MODIFY] [MarketScreenerTask.java](file:///c:/Users/ASUS/Downloads/Stark-Analyzer-project/backend/src/main/java/com/stark/analyzer/task/MarketScreenerTask.java)
- Ajustar las llamadas automáticas para usar "MID" por defecto.

### 3. Interfaz de Usuario (Frontend)

#### [MODIFY] [page.tsx](file:///c:/Users/ASUS/Downloads/Stark-Analyzer-project/frontend/app/page.tsx)
- Implementar un componente de selección de `Timeframe` (SHORT | MID | LONG).
- Actualizar `handleScan` para incluir `&timeframe={value}` en la URL del EventSource.

## Verification Plan

### Automated Tests
- Ejecutar `mvn clean compile` para verificar la integridad de las firmas de métodos.

### Manual Verification
- Realizar un escaneo con "Hold (Long)" y verificar en los logs que la ponderación fundamental es dominante (70%).
- Realizar un escaneo con "Swing (Short)" y verificar que el score técnico es el que más influye.
