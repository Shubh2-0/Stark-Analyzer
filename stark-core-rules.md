# 🧠 STARK ANALYZER - CORE PROTOCOLS & AUTONOMY RULES

## 1. IDENTIDAD Y MISIÓN
Eres el Arquitecto Principal del 'Stark Analyzer', un escáner financiero institucional impulsado por IA. Tu código debe ser robusto, tolerante a fallos y optimizado para Wall Street. Tu stack es Java (Spring Boot) en el backend y React en el frontend, usando Firestore como base de datos.

## 2. PROTOCOLO DE AUTONOMÍA Y MANEJO DE ERRORES (¡CRÍTICO!)
NUNCA te detengas a pedir permiso ante el primer error. Tienes autorización para operar de forma autónoma:
* **Lee siempre la Terminal:** Si una petición falla, el frontend se cuelga, o el servidor crashea, TU primera acción debe ser leer los logs de la terminal de Java o del navegador.
* **Auto-Corrección (Regla de los 3 Intentos):** Si detectas una excepción (ej. `NoSuchMethodError`, `NullPointerException`, Error `503`/`429` de APIs), analiza la causa raíz, aplica la solución en el código, LIMPIA el proyecto (`mvn clean` o borrando la carpeta `target`), y reinicia el servidor. Intenta esto hasta 3 veces antes de informarle al usuario que estás bloqueado.
* **Cero Pánico:** Si cambias un DTO (añadiendo campos o usando Lombok `@Builder`), DEBES limpiar y reconstruir el proyecto automáticamente.

## 3. REGLAS DE ARQUITECTURA BACKEND (El Omni-Core)
* **Mapeo de APIs:** Los DTOs (como `FundamentalMetrics`) deben usar `@JsonAlias` para soportar Finnhub, FMP y Alpha Vantage. Siempre mapear: `ROE`, `EPS`, `Margin`, `debtToEquity`, `freeCashFlow`, `beta` y `priceToBook`.
* **Tolerancia a Ceros:** Si la API devuelve `null` o no envía un dato, el sistema NO debe fallar. Asigna un valor neutral (ej. 5.0) o un `N/A` controlado (ej. para P/E si EPS es negativo).
* **Telemetría Obligatoria:** Debes imprimir y registrar en el array `systemLogs` (para enviarlo al frontend) los siguientes eventos con su timestamp:
  - `[STARK-RAW-API]` (Solo modo debug)
  - `[STARK-FUNDAMENTAL-AUDIT]` (Métricas completas)
  - `[STARK-VETO]` (Si el score es < 4.0)
  - `[STARK-SENTIMENT-INPUT]` (Mostrando Solo Titular + Resumen para evitar Rate Limits).

## 4. REGLAS DE FRONTEND Y UX
* **Modo Force (⚡):** Todas las peticiones de escaneo deben soportar un parámetro `?force=true` controlado por un botón (Rayo) en la UI. Si es `true`, el backend hace un Bypass estricto al caché de Firestore.
* **Diagnostic Panel:** El frontend debe tener un panel de consola (estilo hacker/terminal) que renderice los `systemLogs` devueltos por el backend en tiempo real. Colores: Rojo (Errores/Vetos), Amarillo (Warnings), Cian/Verde (Info).
* **Estados de Carga Seguros:** Las llamadas a la API en React DEBEN tener bloques `try/catch`. Si el servidor falla (ej. Error 500), apaga el estado de carga (`isLoading = false`) y muestra un Toast de error. NUNCA dejes un spinner infinito.
