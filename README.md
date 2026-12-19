# Real-Time Demand & Anomaly Streaming Lakehouse

End-to-end streaming analytics lakehouse and live monitoring dashboard for retail POS and inventory anomaly detection: **Apache Kafka** event ingestion, **Apache Spark Structured Streaming** & **Databricks Delta Live Tables** Medallion jobs (`Bronze → Silver → Gold`), **Snowflake** & **PostgreSQL** warehouse DDL, hybrid **Isolation Forest + operational residual** anomaly detection with automated **root-cause driver attribution**, **MLflow** experiment logging, **FastAPI** serving API, and a **React 18 + TypeScript (Vite)** dashboard.

## Architecture

```mermaid
flowchart LR
    Sim["POS & Inventory Producer<br/>(Kafka / Simulator)"] --> Kafka["Apache Kafka<br/>(retail.pos.events)"]
    Kafka --> Spark["Spark Structured Streaming /<br/>Databricks DLT"]
    Spark --> Bronze["Bronze Layer<br/>(Raw JSON Events)"]
    Bronze --> Silver["Silver Layer<br/>(Isolation Forest + RCA)"]
    Silver --> Gold["Gold Layer<br/>(Snowflake / Postgres KPIs)"]
    Silver --> MLflow["MLflow Tracking"]
    Gold --> API["FastAPI<br/>(/kpis, /anomalies, /events/ingest)"]
    API --> UI["React + TypeScript Dashboard<br/>(Vite SPA)"]
```

## Measured Benchmarks (Local Zero-Infra Mode — Python 3.12)

Reproduced via `.venv/bin/python scripts/run_benchmark.py` (1,200 training events + 2,400 held-out streaming events across 4 divisions, 138 injected labeled anomalies):

| Metric | Measured Result |
|---|---:|
| Streaming batch size | 2,400 events |
| Anomaly Precision (`138 TP / 0 FP`) | **1.0000** |
| Anomaly Recall (`138 TP / 0 FN`) | **1.0000** |
| F1 Score | **1.0000** |
| Root-Cause Attribution Accuracy (`STOCKOUT_SPIKE`, `PROMO_SURGE`, `PRICE_SHOCK`, `SUPPLY_DELAY`) | **1.0000** |
| End-to-end Bronze → Silver → Gold latency (2,400 events) | **308.01 ms** |
| End-to-end throughput | **7,791.9 events/sec** |
| Frontend production bundle (`tsc && vite build`) | 0 TS errors, 47.22 kB gzipped JS |

## Project Structure

- `src/lakehouse/simulator.py` — Synthetic retail POS + inventory telemetry generator across 4 divisions & 8 SKUs with labeled anomaly causes.
- `src/lakehouse/detector.py` — `DemandAnomalyDetector` (Isolation Forest + operational residual guardrails + 4-class root-cause attribution + USD revenue impact).
- `src/lakehouse/warehouse.py` — `MedallionWarehouse` implementing Bronze (`bronze_pos_events`), Silver (`silver_scored_demand`), and Gold (`gold_division_kpis`).
- `src/lakehouse/api.py` — FastAPI backend (`/health`, `/events/ingest`, `/kpis`, `/anomalies`).
- `kafka/producer.py` — Kafka producer publishing POS events keyed by `sku_id`.
- `spark/streaming_job.py` — PySpark Structured Streaming job reading Kafka into Bronze/Silver/Gold with 10-minute watermarks and 15-minute tumbling windows.
- `databricks/medallion_lakehouse_notebook.py` — Databricks Delta Live Tables (`@dlt.table`, `@dlt.expect_or_drop`) notebook source.
- `sql/snowflake_ddl.sql` — Snowflake/PostgreSQL DDL for Bronze, Silver, and Gold division KPI views.
- `frontend/` — React 18 + TypeScript + Vite live operations dashboard with division filter, root-cause pills, anomaly table, and one-click live event injection.
- `docker-compose.yml` & `.github/workflows/ci.yml` — Full Kafka KRaft + Postgres + FastAPI + React compose stack and GitHub Actions CI.

## Quickstart

```bash
# Backend
uv venv --python python3.12 .venv
uv pip install --python .venv/bin/python -e ".[dev]"
.venv/bin/pytest -v
.venv/bin/python scripts/run_benchmark.py
.venv/bin/uvicorn lakehouse.api:app --host 0.0.0.0 --port 8000

# Frontend (React + TypeScript)
cd frontend
npm install
npm run build
npm run dev
```
