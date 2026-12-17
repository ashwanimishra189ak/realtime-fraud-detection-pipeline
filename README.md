# Real-Time Fraud Detection Pipeline

**Event-driven hybrid Java and Python fraud intelligence combining Kafka Streams, XGBoost + SHAP, ChromaDB RAG, multi-agent LangChain reasoning, River online learning, and PostgreSQL audit persistence in a self-improving feedback loop.**

[![Java](https://img.shields.io/badge/Java-21-orange?style=flat-square&logo=openjdk)](pom.xml)
[![Python](https://img.shields.io/badge/Python-3.12-3776AB?style=flat-square&logo=python&logoColor=white)](python-ml/requirements.txt)
[![Kafka Streams](https://img.shields.io/badge/Kafka_Streams-4.3-231F20?style=flat-square&logo=apachekafka)](src/main/java/com/agenticfraud/engine/streaming/FraudStreams.java)
[![Docker Compose](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker&logoColor=white)](docker-compose.yml)
[![Kubernetes GKE](https://img.shields.io/badge/Kubernetes-GKE_Autopilot-326CE5?style=flat-square&logo=kubernetes&logoColor=white)](k8s/README.md)
[![License](https://img.shields.io/badge/License-MIT-green?style=flat-square)](#roadmap--notes)

[Overview](#overview) · [Key Highlights](#key-highlights) · [System Architecture](#system-architecture) · [Tech Stack](#tech-stack) · [Quick Start](#quick-start) · [Usage](#usage) · [Results & Metrics](#results--metrics) · [Project Structure](#project-structure)

---

## Overview

This repository implements a distributed, cloud-native, event-driven fraud detection platform across hybrid Java and Python microservices. It pairs stateful stream enrichment in **Apache Kafka Streams** with **XGBoost + SHAP** scoring, **ChromaDB** retrieval-augmented generation (RAG) over confirmed historical fraud cases, a **5-agent LangChain** reasoning pipeline backed by **Groq**, **River** online learning, **PostgreSQL** dual-write compliance auditing, and **FastAPI** endpoints for synchronous transaction inspection and SQL analytics.

Every component runs inside a continuous closed loop—analyst and system decisions flow back through Kafka into ChromaDB, River, and PostgreSQL so detection accuracy and auditability improve automatically without manual retraining cycles. You can run the full 12-service stack locally with `docker compose up -d` or deploy it to **Google Kubernetes Engine (GKE Autopilot)** using [`k8s/deploy.sh`](k8s/deploy.sh).

### Why Streaming Context + RAG?

| Limitation | Static Rule Engines | Isolated LLM Evaluators | This Pipeline (Kafka Streams + RAG) |
| :--- | :--- | :--- | :--- |
| **Adaptability** | Static rules lag weeks behind new fraud vectors | Reasons from general pre-training only | Adapts continuously via ChromaDB RAG and River `SRPClassifier` |
| **Behavioral Baseline** | A `$30` rule fires identically whether a customer averages `$20` or `$2,000` | No customer spending baseline at evaluation time | Joins real-time `customerProfiles` KTable baseline per transaction |
| **Temporal Awareness** | Requires manual `5!` rule combinations across signals | Evaluates every event in isolation with no 5-minute memory | Tracks 5-minute customer velocity windows in RocksDB state stores |
| **Institutional Memory** | Cannot encode nuanced historical case precedent | Zero awareness of previously confirmed fraud in your system | Injects top-3 cosine-similar confirmed fraud cases with chain-of-thought guidance |

> **Concrete Scenario:** On its own, a `$30` online charge appears harmless. Enriched with streaming context—customer average `$244` (`87%` below baseline), `15` transactions within `5` minutes, `BOT-DEVICE-1`, suspicious merchant, and unknown location—the pipeline identifies a **card testing attack at 99.0% confidence** backed by retrieved historical RAG precedent.

### Live Dashboard Preview

![Real-Time Fraud Detection Dashboard Animation](docs/demo_shot_engine_gif.gif)

*Live Streamlit monitor displaying real-time transaction feeds, LLM-assigned fraud patterns, RAG similarity scores, multi-agent consensus, and a ~8% confidence gain panel illustrating the impact of ChromaDB historical case retrieval.*

![Dashboard Snapshot with Fresh Models](docs/agentic_fraud_rag_with_fresh_models.png)

---

## Key Highlights

Six concurrent processing layers operate continuously and feed downstream decisions back upstream:

| Layer | Runtime | Primary Role | Key Mechanics |
| :--- | :--- | :--- | :--- |
| **1. Stream Enrichment & Routing** | Java 21 / Kafka Streams | Real-time context & decision routing | 5-minute velocity windows, `customerProfiles` KTable joins, `enriched-transactions` bridge, `EXACTLY_ONCE_V2` |
| **2. Tabular ML & Explainability** | Python / XGBoost + SHAP | Fast scoring & feature attribution | 19 Polars features, inference-time `StandardScaler`, SHAP `TreeExplainer` top-3 attributions, MLflow tracking |
| **3. Institutional Memory (RAG)** | Python / ChromaDB | Precedent retrieval at inference time | `all-MiniLM-L6-v2` embeddings (`384`-dim), numpy cosine similarity search, chain-of-thought agent guidance |
| **4. Multi-Agent Reasoning** | Python / LangChain + Groq | Collaborative fraud investigation | 5 specialized agents running 10 LLM calls across 3 phases (`1.5–2.7s`), full LangSmith tracing |
| **5. Concept Drift Adaptation** | Python / River | Microsecond incremental learning | `SRPClassifier` consuming `analyst-feedback` via `learn_one()`, rolling `ROCAUC` logged every 100 updates |
| **6. Compliance & Analytics** | PostgreSQL + FastAPI | Polyglot long-term audit & SQL API | Dual-write across 6 normalized tables, SQLAlchemy `QueuePool`, 7 analytics REST endpoints on port `8001` |

- **Polyglot Persistence:** Kafka retains streaming event history for 7 days (`7-day retention`), while PostgreSQL maintains a long-term normalized compliance audit trail (`transactions`, decisions, reviews, model metrics, and drift stats).
- **Cloud-Native Portability:** Runs identically via Docker Compose locally or on GKE Autopilot using Strimzi KRaft Kafka, GCP Secret Manager, Artifact Registry, and a standalone ChromaDB HTTP server.

---

## System Architecture

![System Architecture Diagram](docs/architecture_agentic_fraud_new.png)

### Platform Boundary: Java vs. Python

A strict architectural separation keeps stream processing and AI inference decoupled across Kafka topics:

- **Java (`agentic-fraud-engine`)** owns stateless and stateful stream processing: key repartitioning, 5-minute RocksDB velocity windows, `customerProfiles` KTable joins, output topic routing (`fraud-alerts`, `human-review`, `approved-transactions`), feedback record emission, and REST proxy controllers.
- **Python (`python-ml`)** owns the entire intelligence plane: Polars feature engineering, XGBoost + SHAP inference, ChromaDB RAG retrieval and embedding, 3-phase LangChain agent orchestration, River online learning, PostgreSQL audit persistence, FastAPI endpoints, and the Streamlit dashboard.

### Kafka Topic Topology

| Topic | Direction / Purpose | Producers & Consumers |
| :--- | :--- | :--- |
| `transactions` | Raw transaction ingress | Produced by test/client producers → consumed by `FraudStreams.java` |
| `customerProfiles` | Customer baseline KTable | Produced as customer reference updates → joined in `FraudStreams.java` |
| `enriched-transactions` | Java → Python context bridge | Produced by `FraudStreams.java` (txn + profile + velocity) → consumed by `inference_consumer.py` |
| `ml-predictions` | ML scores, features & RAG metadata | Produced by `inference_consumer.py` → consumed by `dashboard.py` and `feedback_embedder.py` |
| `fraud-decisions` | Python → Java routing bridge | Produced by `inference_consumer.py` → consumed by `FraudStreams.java` |
| `fraud-alerts` | High-confidence fraud output | Routed by `FraudStreams.java` (`isFraudulent && confidenceScore > 0.8`) |
| `human-review` | Uncertain / manual review output | Routed by `FraudStreams.java` (`isFraudulent || requireManualReview`) |
| `approved-transactions` | Auto-approved legitimate output | Routed by `FraudStreams.java` default branch |
| `analyst-feedback` | Closed-loop learning & RAG sink | Auto-published by `FraudStreams.java` → consumed by `online_learner.py` and `feedback_embedder.py` |
| `model-health` | Drift & health monitoring topic | Created in topic setup (`setup-topics.sh` / `docker-compose.yml`) for future drift alerting |

*Internal Kafka Streams state & repartition topics (`KSTREAM-KEY-SELECT-repartition`, `current-velocity-repartition`, `velocity-windows-repartition`, `current-velocity-changelog`, `customerProfiles-STATE-STORE-changelog`) provide RocksDB state backup and fault recovery.*

### Multi-Agent LLM Pipeline (10 LLM Calls / Transaction)

Orchestrated in [`python-ml/agents/agent_coordinator.py`](python-ml/agents/agent_coordinator.py) across three phases using Groq (~`300–400ms` per call, `1.5–2.7s` total wall-clock latency):

1. **Phase 1 — Parallel Specialist Analysis (`ThreadPoolExecutor`, 5 calls):** Mirrors Java `CompletableFuture` to evaluate each transaction simultaneously across five weighted perspectives:

   | Agent | Specialization | Weight |
   | :--- | :--- | :--- |
   | `BehaviorAnalyst` | Velocity + spending deviation | `1.2x` |
   | `PatternDetector` | Known attack signatures | `1.3x` |
   | `RiskAssessor` | Financial risk + customer profile | `1.1x` |
   | `GeographicAnalyst` | Location anomaly + VPN detection | `1.0x` |
   | `TemporalAnalyst` | Timing patterns + bot indicators | `1.0x` |

2. **Phase 2 — Conditional Parallel Collaboration (up to 4 calls):**
   - **Velocity debate (`+2` calls):** `PatternDetector` + `TemporalAnalyst` evaluate whether high velocity aligns with automated attack behavior.
   - **Profile debate (`+2` calls):** `BehaviorAnalyst` + `RiskAssessor` evaluate risk relative to the customer's baseline average and risk tier.
3. **Phase 2c — Consensus Coordinator (`STREAMING_CONSENSUS_COORDINATOR`, `0.8x` weight, `+1` call):** Reads all Phase 1 and Phase 2 outputs alongside RAG historical cases and emits structured `RISK_SCORE`, `REASONING`, `RECOMMENDATION`, and `PATTERN` fields.
4. **Phase 3 — Decision Synthesis (0 LLM calls):** Computes final weighted risk plus streaming bonuses and adopts the consensus coordinator's `RISK_SCORE` directly as `confidenceScore`—allowing the LLM to express its own certainty rather than relying on a hardcoded tier formula.

#### Chain-of-Thought RAG Guidance

When ChromaDB returns confirmed fraud cases, each specialist receives a domain-specific instruction injected into its prompt:

```python
# BehaviorAnalyst — injected when ChromaDB cases are retrieved
"""As a BEHAVIOR ANALYST: if similar confirmed cases show the same velocity spending deviation pattern, 
weigh this heavily in your RISK_SCORE. Confirmed historical cases with matching behavioral signatures are strong 
evidence of the same attack type."""
```

Without this explicit prompt directive, agents cite historical cases in free-text reasoning while leaving their numerical `RISK_SCORE` largely unchanged. With it, agent confidence rises measurably whenever matching precedent exists.

### Python ML, Explainability & Online Learning

- **Polars Feature Engineering ([`python-ml/features/engineer.py`](python-ml/features/engineer.py)):** Extracts 19 deterministic features from `EnrichedTransaction`:
  ```text
  amount_ratio, daily_limit_ratio, is_amount_unusual, velocity_count, velocity_squared, is_high_velocity (>= high_velocity_threshold from config)
  is_unknown_location, is_primary_location, is_different_city, is_online, is_typical_category, is_suspicious_merchant
  hour, is_off_hours, is_weekend, is_high_risk_customer, is_low_risk_customer, is_bot_device, is_rapid_fire
  ```
- **XGBoost + SHAP Inference ([`python-ml/consumers/inference_consumer.py`](python-ml/consumers/inference_consumer.py)):**
  - Applies `StandardScaler` at inference time to prevent training-serving skew.
  - Computes top-3 feature contributions per prediction via SHAP `TreeExplainer`.
  - Tracks training runs in MLflow (file store backend).
  - Emits `MLPrediction` (including `ragContext`) to `ml-predictions` and `FraudDecisionOutput` to `fraud-decisions`, while dual-writing records to PostgreSQL.
- **Online Drift Learning ([`python-ml/training/online_learner.py`](python-ml/training/online_learner.py)):**
  - Uses River's `SRPClassifier` (Streaming Random Patches), designed for concept drift on continuous streams.
  - Invokes `learn_one()` on every `analyst-feedback` message to update in microseconds without batch retraining, tracking rolling `ROCAUC` and logging progress every 100 updates.

### RAG Memory & LLM Pattern Classification

Instead of relying solely on pre-trained LLM knowledge, `inference_consumer.py` retrieves the top-3 most similar confirmed historical fraud cases from ChromaDB before invoking agents and injects them into every agent prompt:

```text
SIMILAR CONFIRMED FRAUD CASES FROM HISTORY:

Case 1 (similarity: 82%, pattern: card_testing, confidence: 1.00, confirmed: 2026-06-28):
  fraud pattern: card_testing
  velocity: 15 transactions in 5 minutes (high velocity attack)
  merchant: suspicious online (atypical category)
  location: unknown/vpn
  device: bot device detected
  outcome: FRAUD CONFIRMED — 10 agents agreed, confidence 1.00

Case 2 (similarity: 79%, pattern: card_testing, confidence: 1.00, confirmed: 2026-06-29):
  ...

Case 3 (similarity: 76%, pattern: vpn_bot_fraud, confidence: 0.85, confirmed: 2026-06-30):
  ...

Use these cases as precedent. Higher similarity = more relevant to current transaction.
```

- **Embedding Pipeline ([`python-ml/agents/feedback_embedder.py`](python-ml/agents/feedback_embedder.py)):**
  - Subscribes to both `ml-predictions` and `analyst-feedback` with a single Kafka consumer and embeds confirmed cases using CPU-local `sentence-transformers` (`all-MiniLM-L6-v2`, `384`-dim).
  - Uses a **pending-buffer pattern** to resolve cross-topic race conditions (`analyst-feedback` routinely arrives before its matching `ml-predictions` record in the same poll cycle).
  - Applies **cold-start filtering** to skip initial timing-lag artifacts (`velocity_count <= 1` and `ml_score < 0.01`) so mislabeled records do not pollute ChromaDB.
  - Enables **self-bootstrapping** within a single attack burst—for example, `TXN #4` retrieves confirmed cases embedded by `TXN #3`.
- **Retrieval Pipeline ([`python-ml/agents/rag_retriever.py`](python-ml/agents/rag_retriever.py)):**
  - Runs a dual-query (customer-specific history prioritized, then general similar cases deduplicated) using pure in-memory **NumPy cosine similarity** to bypass ChromaDB HNSW multi-process corruption issues, filtering matches against the similarity threshold (`0.40` in `rag_retriever.py`; velocity metadata filter removed).
- **LLM-Driven Fraud Pattern Classification:** Replaces the earlier rule-based `_detect_fraud_pattern()` helper (which misclassified early-burst transactions when `is_high_velocity=0` due to KTable lag) with the consensus coordinator's `PATTERN:` output:
  ```text
  LLM: PATTERN: card_testing
  → FraudDecisionOutput.fraudPattern
  → fraud-decisions Kafka topic
  → Java FraudStreams.createFeedbackRecord() → analyst-feedback
  → feedback_embedder embeds case as card_testing in ChromaDB
  → future retrievals return card_testing for similar attacks
  ```

### PostgreSQL Audit Trail & Synchronous APIs

- **Schema ([`postgres/init.sql`](postgres/init.sql)):** PostgreSQL `16-alpine` with 6 normalized tables (`transactions`, `fraud_decisions`, `case_reviews`, `customers`, `model_predictions`, `feature_stats`), 20+ indexes (B-tree and GIN on JSONB), 3 analytics views (`fraud_summary_by_pattern`, `analyst_performance`, `model_performance_comparison`), JSONB storage for ML features and SHAP explanations, foreign keys, `CHECK` constraints, and optimistic locking on `customers`.
- **Synchronous REST & Analytics APIs:**
  - [`python-ml/api/server.py`](python-ml/api/server.py) (`:8000`) provides ad-hoc analysis and conversational Q&A, proxied from Spring Web (`FraudDetectionController.java`, `ConversationalController.java`) via `RestTemplate`.
  - [`python-ml/analytics/analytics_service.py`](python-ml/analytics/analytics_service.py) (`:8001`) exposes 7 read endpoints backed by SQLAlchemy `QueuePool`.

---

## Tech Stack

| Domain | Technologies | Details |
| :--- | :--- | :--- |
| **Stream Processing (Java)** | Java 21, Spring Boot 4.1, Apache Kafka Streams 4.3, Spring Web | Stateful velocity windows, KTable enrichment, decision routing, `RestTemplate` proxies |
| **ML & Online Learning** | Python 3.12, XGBoost 2.0, scikit-learn, SHAP, Polars 0.20, River 0.21, MLflow, `joblib` | 19 Polars features, `StandardScaler`, `TreeExplainer`, `SRPClassifier`, file-store experiment tracking |
| **LLM Agents & RAG** | LangChain, LangChain-Groq, LangSmith, ChromaDB 0.6.3, `sentence-transformers`, `numpy` | 5 agents (10 calls/txn), `all-MiniLM-L6-v2` (384-dim CPU), SQLite/HTTP ChromaDB, numpy cosine search |
| **APIs & Validation** | FastAPI, `uvicorn`, `confluent-kafka` 2.3, Pydantic v2, `structlog`, `httpx` | Sync analysis (`:8000`), SQL analytics (`:8001`), structured logging, Kafka consumers/producers |
| **Database** | PostgreSQL 16-alpine, SQLAlchemy 2.0, `psycopg2-binary` | 6 normalized tables, 20+ indexes (B-tree & GIN), 3 SQL views, JSONB, optimistic locking |
| **UI & Monitoring** | Streamlit 1.59, Plotly, LangSmith | 3-second auto-refresh dashboard (`:8501`), full prompt/token/latency tracing |
| **Local Containers** | Docker, Docker Compose v2 | 12 services (10 long-running + 2 one-shot: `kafka-setup`, `model-trainer`), 5 named volumes (`kafka-data`, `postgres-data`, `chroma-data`, `models-data`, `kafka-streams-data`) |
| **Cloud (GCP)** | GKE Autopilot, Strimzi Operator (KRaft `KafkaNodePool`), Artifact Registry, Secret Manager | Workload Identity secrets, standalone ChromaDB server, Deployments, Jobs, ConfigMaps, PVCs |

---

## Quick Start

### Prerequisites

- **Docker path:** Docker Desktop or Docker Engine + Docker Compose v2, Java 21 (only needed to run `TestDataGenerator` locally)
- **Local non-Docker path:** Java 21, Maven, Python 3.12, Docker (for Kafka and PostgreSQL)
- **API keys:**
  - Free-tier Groq API key from [console.groq.com](https://console.groq.com) (required)
  - Free-tier LangSmith API key from [smith.langchain.com](https://smith.langchain.com) (optional, for end-to-end LLM tracing)

### Option A — Docker Compose (Recommended)

Starts the full 12-service stack with a single command:

```bash
# 1. Clone the repository and configure environment variables
git clone https://github.com/ashwanimishra189ak/realtime-fraud-detection-pipeline.git
cd realtime-fraud-detection-pipeline

cp env.example .env
# Edit .env and add your GROQ_API_KEY (and optionally LANGCHAIN_API_KEY)

# 2. Launch all services
docker compose up -d

# 3. Verify container health and status
docker compose ps
```

#### Local Service Endpoints

| Service | Address | Purpose |
| :--- | :--- | :--- |
| **Streamlit Dashboard** | `http://localhost:8501` | Real-time fraud feed, RAG stats, and charts |
| **FastAPI Sync API** | `http://localhost:8000/docs` | Transaction analysis & investigation chat (Swagger UI) |
| **Analytics API** | `http://localhost:8001/docs` | PostgreSQL fraud patterns & SLA analytics (Swagger UI) |
| **Kafka UI** | `http://localhost:8090` | Topics browser and message inspector |
| **PostgreSQL** | `localhost:5433` *(container port `5432`)* | Audit database (`user`: `fraud_user`, `db`: `fraud_detection`) |

To perform a full reset (removes Kafka, PostgreSQL, ChromaDB, trained models, and state volumes):

```bash
docker compose down -v
docker compose up -d
```

### Option B — Local Development Without Docker (9 Terminals + Infrastructure)

Use this workflow when iterating on Python or Java services without rebuilding container images:

```bash
# Terminal 0 — Start Kafka, Kafka UI, and PostgreSQL, then create topics
docker compose up -d kafka kafka-ui postgres
./setup-topics.sh

# Configure environment variables (one-time)
cp env.example .env
# Edit .env with your GROQ_API_KEY (and optional LANGCHAIN_API_KEY)
export GROQ_API_KEY=your-groq-api-key

# Create Python virtual environment (one-time)
cd python-ml
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
export PYTHONPATH=$(pwd)

# Train XGBoost model (one-time — writes models/fraud_xgb.pkl and models/scaler.pkl)
python -m training.train_xgboost
```

In separate terminals (activate `python-ml/.venv` and set `PYTHONPATH` for Terminals 2–7):

```bash
# Terminal 1 — Kafka Streams engine (Java / Spring Boot)
mvn spring-boot:run

# Terminal 2 — XGBoost + RAG + LangChain agents consumer
cd python-ml && source .venv/bin/activate && python -m consumers.inference_consumer

# Terminal 3 — ChromaDB feedback embedder
cd python-ml && source .venv/bin/activate && python -m agents.feedback_embedder

# Terminal 4 — River online learner
cd python-ml && source .venv/bin/activate && python -m training.online_learner

# Terminal 5 — FastAPI synchronous endpoint (port 8000)
cd python-ml && source .venv/bin/activate && python -m api.server

# Terminal 6 — Analytics API (port 8001)
cd python-ml && source .venv/bin/activate && python -m uvicorn analytics.analytics_service:app --host 0.0.0.0 --port 8001

# Terminal 7 — Streamlit dashboard (port 8501)
cd python-ml && source .venv/bin/activate && streamlit run monitoring/dashboard.py

# Terminal 8 — Test data generator
mvn exec:java \
  -Dexec.mainClass="com.agenticfraud.engine.testing.TestDataGenerator" \
  -Dexec.classpathScope="test"
```

Full reset for local runs:

```bash
docker compose down -v
docker compose up -d kafka kafka-ui postgres
./setup-topics.sh
rm -rf /tmp/kafka-streams/
rm -rf python-ml/chroma_db
# Restart Terminals 1–8
```

### Option C — Google Cloud Deployment (GKE Autopilot)

Deploys the entire stack to **GKE Autopilot** using Strimzi Kafka (KRaft mode), Artifact Registry container images, GCP Secret Manager (Workload Identity), and a standalone ChromaDB client-server deployment via the idempotent [`k8s/deploy.sh`](k8s/deploy.sh) script.

See [`k8s/README.md`](k8s/README.md) for prerequisites, Secret Manager setup, build/push scripts, and GKE-specific architecture details.

---

## Usage

### 1. Generate Streaming Traffic

Run `TestDataGenerator` (works against both Docker Compose and local Kafka) and choose **Scenario 2: High velocity attack** (15 rapid-fire transactions) to exercise every pipeline layer and trigger RAG self-bootstrapping:

```bash
mvn exec:java \
  -Dexec.mainClass="com.agenticfraud.engine.testing.TestDataGenerator" \
  -Dexec.classpathScope="test"
```

*(You can also pass `SCENARIO=2` as an environment variable for non-interactive runs.)*

### 2. Synchronous & Analytics REST Endpoints

| Service & Port | Endpoint | Description |
| :--- | :--- | :--- |
| **FastAPI (`:8000`)** | `POST /analyze` | Full ML + RAG + multi-agent pipeline for ad-hoc transaction scoring |
| **FastAPI (`:8000`)** | `POST /investigation/chat` | Conversational Q&A over system architecture and fraud methodology (LangChain + Groq) |
| **FastAPI (`:8000`)** | `GET /health` | Readiness check for `AgentCoordinator`, `RAGRetriever`, and `ChatGroq` |
| **Spring Boot (`:8080`)** | `POST /api/fraud-detection/analyze` · `POST /api/investigation/chat` | Java `RestTemplate` proxies forwarding to Python FastAPI |
| **Analytics API (`:8001`)** | `GET /fraud-patterns` · `/analyst-performance` · `/model-metrics` · `/transaction-history/{id}` · `/fraud-decisions/recent` · `/stats/summary` · `/health` | 7 PostgreSQL-backed SQL analytics and SLA tracking endpoints |

### 3. Monitor & Trace

- **Streamlit Dashboard (`http://localhost:8501`):** Refreshes every 3 seconds with five panels:
  - Running Services sidebar (Java/Python tags and pipeline Data Flow stages)
  - Color-coded Live Transaction Feed (ML score, RAG cases, similarity, LLM-decided pattern, agent count, confidence, decision)
  - Decision Distribution donut chart (`Fraud` / `Review` / `Approved`)
  - RAG Pattern Distribution bar chart (from ChromaDB LLM-decided patterns)
  - RAG Retrieval Stats (Cold Start vs. Historical Context confidence comparison, `+10.0%` delta, coverage percentage, top pattern)
- **LangSmith (`https://smith.langchain.com`):** Captures every LLM invocation's input prompt, response, latency, and token usage when `LANGCHAIN_TRACING_V2=true` and `LANGCHAIN_API_KEY` are configured.

---

## Results & Metrics

### Measured RAG Impact

| Metric | Cold Start (No RAG) | With Historical Context |
| :--- | :--- | :--- |
| **Avg agent confidence** | `89.2%` | `98.9%` |
| **Transactions evaluated** | `5` | `15` |
| **Avg cosine similarity** | `—` | `80.6%` |
| **Avg cases retrieved** | `—` | `2.7` |
| **RAG coverage** | `—` | `66.7%` |
| **Confidence delta** | `—` | **`+9.7%`** |

Cold-start confidence stays high (`89.2%+`) because agents evaluate raw transaction signals (bot device, VPN/unknown location, suspicious merchant, rapid-fire flag) independently of stale ML scores. When confirmed historical cases exist, chain-of-thought RAG guidance pushes LLM certainty from high to near-certain without any hardcoded scoring formula.

### Architectural Trade-Off: KStream–KTable Join Timing Lag

- **Symptom & Root Cause:** Both the velocity aggregation KTable and Sub-topology 2 consume `transactions` in parallel (fan-out). Because `selectKey()` introduces a repartition boundary (`KSTREAM-KEY-SELECT-0000000015-repartition`) and `COMMIT_INTERVAL_MS` is `100ms` against transactions arriving every `200ms`, Sub-topology 2 reads stale velocity for the first **2–4 transactions** of a rapid-fire burst.
- **Four-Layer Compensation Mechanism:**
  1. **KTable propagation:** Once `TXN #1` commits, subsequent transactions inherit the updated velocity signal.
  2. **Customer profile lookup:** `customerProfiles` uses a direct KTable join with no repartition lag.
  3. **Raw signal inspection:** Agents inspect `merchantId`, `deviceId`, and `rapidFire` directly from each event.
  4. **RAG historical precedent:** Agents identify matching fraud patterns from confirmed ChromaDB history even when XGBoost outputs `0.1%` due to stale velocity.
- **Measured Outcome:** `88.5%` average confidence on cold-start stale-velocity transactions vs. `98.5%` once RAG historical context is available.

### Detection Case Studies

<details>
<summary><strong>Case 1 — High-Confidence Fraud (98.5% confidence, 10 agents) → AUTO-BLOCKED (<code>fraud-alerts</code>)</strong></summary>

- **Customer:** `CUST-001` | Avg `$244` | `HIGH` risk
- **Transaction:** `$30` | `MERCHANT-SUSPICIOUS-7` | `ONLINE` | `Unknown Location`
- **Streaming Context:** `15` transactions in 5 minutes | `BOT-DEVICE-1` | `rapidFire=true`
- **RAG Context:** `3` confirmed `card_testing` cases at `79–82%` similarity

| Agent | Risk | Key Finding |
| :--- | :--- | :--- |
| `BehaviorAnalyst` | `95%` | High velocity + highly unusual small amounts indicate detection avoidance |
| `PatternDetector` | `95%` | Matches card testing: rapid + small + suspicious merchant |
| `RiskAssessor` | `85%` | `HIGH` risk customer; RAG: 3 confirmed cases at `82%` similarity |
| `GeographicAnalyst` | `95%` | Unknown location indicates VPN/proxy confirmed by historical cases |
| `TemporalAnalyst` | `95%` | Sub-second intervals indicate bot automation |
| `Consensus` | `99%` | All signals combined with high similarity to confirmed fraud |

</details>

<details>
<summary><strong>Case 2 — Uncertain / Cold Start (85% confidence, 8 agents) → ANALYST REQUIRED (<code>human-review</code>)</strong></summary>

- **Customer:** `CUST-001` | Avg `$392` | `HIGH` risk
- **Transaction:** `$30` | `MERCHANT-SUSPICIOUS-4` | `ONLINE` | `Unknown Location`
- **Streaming Context:** `1` transaction (`velocity=1`, no accumulation yet)
- **RAG Context:** `0` cases retrieved (cold start)
- **Outcome:** Agents disagree (`RISK_ASSESSOR 32%` due to low dollar impact vs. `GEOGRAPHIC_ANALYST 85%`) with no RAG precedent, so the router safely escalates to `human-review` instead of auto-blocking.

</details>

<details>
<summary><strong>Case 3 — Legitimate Activity (91% confidence, 6 agents) → AUTO-APPROVED (<code>approved-transactions</code>)</strong></summary>

- **Customer:** `CUST-002` | Avg `$178` | `LOW` risk
- **Transaction:** `$48` | `GROCERY-STORE-1` | `IN_STORE` | `Houston` (matches customer baseline)
- **Streaming Context:** `1` transaction, normal velocity, typical merchant category
- **Outcome:** All agents score below the fraud threshold; auto-approved to `approved-transactions` without human intervention.

</details>

---

## Project Structure

```text
realtime-fraud-detection-pipeline/
├── Dockerfile.streams                         # Multi-stage Maven build + Eclipse Temurin 21 runtime
├── Dockerfile.ml                              # Shared Python 3.12 base image for all ML/agent services
├── Dockerfile.testgen                         # Dedicated Maven + src/test image for TestDataGenerator
├── docker-compose.yml                         # 12 services (10 long-running, 2 one-shot), 5 named volumes
├── .dockerignore                              # Excludes venv, chroma_db, and mlruns from build context
├── .gitattributes                             # Enforces LF line endings for shell scripts
├── env.example                                # Template for GROQ_API_KEY and LangSmith variables
├── setup-topics.sh                            # Kafka topic bootstrap script
├── pom.xml                                    # Java 21 / Spring Boot 4.1 / Kafka Streams 4.3 build
├── postgres/
│   └── init.sql                               # 6 normalized tables, 20+ indexes, 3 analytics SQL views
├── k8s/                                       # GKE Autopilot deployment manifests & scripts (see k8s/README.md)
│   ├── deploy.sh                              # Idempotent rollout: GKE cluster, Strimzi, secrets, services
│   ├── build-and-push.sh                      # Builds and pushes linux/amd64 images to Artifact Registry
│   ├── teardown.sh                            # Tears down the fraud-detection namespace
│   └── *.yaml                                 # Namespace, Strimzi Kafka, topics, ChromaDB, Deployments, Jobs
├── docs/                                      # Architecture diagrams, dashboard screenshots, and demo GIFs
├── .devcontainer/                             # GitHub Codespaces setup and devcontainer config
├── src/
│   ├── main/java/com/agenticfraud/engine/
│   │   ├── streaming/FraudStreams.java        # Kafka Streams topology (KTable enrichment + decision routing)
│   │   ├── models/FraudDecision.java          # FraudDecision record with fraudPattern field
│   │   └── controllers/
│   │       ├── FraudDetectionController.java  # Proxies /api/fraud-detection/* to FastAPI
│   │       └── ConversationalController.java  # Proxies /api/investigation/chat to FastAPI
│   └── test/java/com/agenticfraud/engine/
│       └── testing/TestDataGenerator.java     # Interactive & SCENARIO-driven Kafka traffic generator
└── python-ml/
    ├── consumers/inference_consumer.py        # XGBoost + SHAP + RAG + AgentCoordinator + Postgres persistence
    ├── agents/
    │   ├── base_agent.py                      # parse_llm_response(), _rag_instruction(), _build_rag_block()
    │   ├── behavior_analyst.py
    │   ├── pattern_detector.py
    │   ├── risk_assessor.py
    │   ├── geographic_analyst.py
    │   ├── temporal_analyst.py
    │   ├── agent_coordinator.py               # 3-phase orchestration and LLM-driven confidence synthesis
    │   ├── feedback_embedder.py               # LLM-decided fraudPattern → ChromaDB + Postgres case reviews
    │   └── rag_retriever.py                   # Dual-query numpy cosine similarity retrieval
    ├── api/server.py                          # FastAPI sync endpoints (/analyze, /investigation/chat, /health)
    ├── analytics/analytics_service.py         # FastAPI PostgreSQL analytics service (port 8001)
    ├── db/
    │   ├── models.py                          # SQLAlchemy ORM models (6 tables)
    │   └── postgres_client.py                 # Repository pattern with QueuePool connection pooling
    ├── training/
    │   ├── train_xgboost.py                   # XGBoost + StandardScaler + MLflow experiment tracking
    │   └── online_learner.py                  # River SRPClassifier online learner
    ├── features/engineer.py                   # 19 engineered Polars features
    ├── models/schemas.py                      # Pydantic v2 schemas (FraudDecisionOutput, AgentInsightOutput)
    ├── monitoring/dashboard.py                # Real-time Streamlit + Plotly monitoring UI
    ├── utils/pipeline_utils.py                # Shared build_streaming_context(), enriched_to_dict(), Chroma client
    ├── tests/
    │   ├── agents/test_agents.py              # Parametrized pytest suite for agent parsing & behavior
    │   └── api/test_endpoints.py              # FastAPI endpoint integration tests
    └── config.py                              # Pydantic Settings configuration
```

---

## Roadmap & Notes

### Future Enhancements

- **Frontend UI:** Dedicated React/Next.js transaction analyzer and investigation chat interface.
- **Evidently Drift Detection:** Monitor feature distribution shifts on `enriched-transactions` and publish alerts to `model-health`.
- **LSTM Sequence Model:** Add temporal sequence scoring alongside XGBoost.
- **Human Analyst Confirmation Endpoint:** Submit ground-truth `actualFraud=true` confirmations to `analyst-feedback` for verified RAG seeding (FastAPI endpoint scaffolded).

### Architecture Migration Note

The pipeline originally implemented LLM agent orchestration in Java via Spring AI (`AgentCoordinator.java` and five Java agent classes) before migrating the intelligence plane to Python (`python-ml/agents/`) so RAG retrieval, ML inference, and multi-agent reasoning share one process boundary without KTable timing lag.

### License

MIT License.
