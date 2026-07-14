# Stark Analyzer 📈

Stark Analyzer is a production-inspired backend application built with **Java 21** and **Spring Boot 3 (WebFlux)**. It is designed to ingest financial market news, analyze sentiment in real-time using Large Language Models, and execute strategy signals for quantitative trading.

---

## 🚀 Key Features

* **Reactive Event Pipeline:** Built entirely on top of **Spring WebFlux (Project Reactor)** to handle non-blocking, high-concurrency ingestion of news streams and market data.
* **AI-Assisted Sentiment Ingestion:** Utilizes fallback integrations with LLMs (Gemini API) to score incoming sector news and output numerical trading signals.
* **GC-Overhead Optimizations:** High-frequency JSON processing paths have been optimized to completely avoid dynamic heap allocations by reusing thread-safe, static Jackson `ObjectMapper` instances.
* **Data Persistence:** Relational schema declared in **PostgreSQL** for historical tracking of processed news, sentiment scores, and strategy executions.
* **Container Ready:** Out-of-the-box local developer setup using **Docker** to spin up database and caching instances.

---

## 🏗️ System Architecture

```mermaid
graph TD
    A[Market News APIs / Feeds] -->|Reactive Stream| B[NewsService]
    B -->|Async Request| C[GeminiService Sentiment Analysis]
    C -->|Sentiment Score| D[AnalyzerController / Core Signal Engine]
    D -->|Write Audit Logs| E[(PostgreSQL Database)]
    D -->|Cache Hits| F[(Redis Cache)]
```

---

## 🛠️ Technology Stack

* **Language:** Java 21
* **Framework:** Spring Boot 3.x (WebFlux / Reactive Programming)
* **Database:** PostgreSQL
* **Caching:** Redis (Proposed / In-Memory Cache)
* **Deployment & Containerization:** Docker, Bash scripts

---

## ⚙️ Getting Started

### Prerequisites
* **Java Development Kit (JDK) 21**
* **Maven** (built-in wrapper `./mvnw`)
* **Docker** & **Docker Compose**
* **Gemini API Key** (for news sentiment features)

### Configuration
Configure your database credentials and API keys in `src/main/resources/application.yml` or set them as environment variables:
```yaml
spring:
  datasource:
    url: jdbc:postgresql://localhost:5432/stark_analyzer
    username: your_username
    password: your_password

gemini:
  api:
    key: ${GEMINI_API_KEY}
```

### Installation & Execution
1. Clone the repository and navigate to the project directory:
   ```bash
   git clone https://github.com/nrivera-dev/Stark-Analyzer.git
   cd Stark-Analyzer
   ```
2. Build the project using Maven:
   ```bash
   ./mvnw clean install
   ```
3. Run the application:
   ```bash
   ./mvnw spring-boot:run
   ```
   *(Alternatively, run the provided helper script `run-backend.bat` on Windows).*

---

## 📐 Design Decisions & Trade-offs

### 1. Spring WebFlux over Spring MVC
Since the application continuously polls multiple news feeds, ticker feeds, and interacts with LLM APIs, using a traditional blocking thread-per-request model (Spring MVC) would quickly saturate the connection pool. WebFlux uses a small number of event loop threads to handle high concurrency of I/O bound tasks, significantly reducing CPU context switching.

### 2. ObjectMapper Reuse on High-Frequency Paths
Initial profiling of the reactive pipeline showed periodic CPU spikes and latency jitter. Investigation pointed to the instantiation of `new ObjectMapper()` inside flatMap operators. Since Jackson's `ObjectMapper` is thread-safe after configuration, refactoring this to shared static fields completely resolved the garbage collection overhead on high-frequency paths.
