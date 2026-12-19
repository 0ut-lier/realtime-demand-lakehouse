from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

from lakehouse.detector import DemandAnomalyDetector
from lakehouse.simulator import PosEvent, generate_pos_stream
from lakehouse.warehouse import MedallionWarehouse


class PosEventPayload(BaseModel):
    event_id: str
    event_ts: str
    sku_id: str
    division: str
    store_id: str
    units_sold: float
    expected_units: float
    unit_price: float
    baseline_price: float
    promo_discount_pct: float = 0.0
    in_stock_rate: float = 0.95
    supplier_lead_days: float = 3.0


class IngestBatchRequest(BaseModel):
    events: list[PosEventPayload] = Field(..., min_length=1)


def create_app(db_path: Path | str | None = None, seed_demo_data: bool = True) -> FastAPI:
    resolved_db = db_path if db_path is not None else os.getenv("LAKEHOUSE_DB_PATH", "data/lakehouse.db")
    warehouse = MedallionWarehouse(resolved_db)
    detector = DemandAnomalyDetector(contamination=0.06, random_state=42)

    if seed_demo_data and warehouse.counts()["silver"] == 0:
        demo_events = generate_pos_stream(n_events=600, anomaly_rate=0.06, seed=42)
        detector.fit(demo_events)
        scored = detector.score_batch(demo_events)
        warehouse.ingest_bronze(demo_events)
        warehouse.write_silver(scored)

    app = FastAPI(title="Real-Time Demand & Anomaly Lakehouse API", version="0.1.0")
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
    )
    app.state.warehouse = warehouse
    app.state.detector = detector

    @app.get("/health")
    def health() -> dict[str, Any]:
        return {"status": "ok", "layers": warehouse.counts()}

    @app.post("/events/ingest")
    def ingest_events(req: IngestBatchRequest) -> dict[str, Any]:
        events = [PosEvent(**e.model_dump()) for e in req.events]
        warehouse.ingest_bronze(events)
        scored = detector.score_batch(events)
        warehouse.write_silver(scored)
        anomalies = [s for s in scored if s.is_anomaly]
        return {
            "ingested": len(events),
            "anomalies_detected": len(anomalies),
            "layers": warehouse.counts(),
        }

    @app.get("/kpis")
    def kpis() -> dict[str, Any]:
        return {
            "layers": warehouse.counts(),
            "divisions": warehouse.get_division_kpis(),
            "root_causes": warehouse.get_root_cause_breakdown(),
        }

    @app.get("/anomalies")
    def anomalies(division: str | None = Query(default=None), limit: int = Query(default=40, ge=1, le=200)) -> dict[str, Any]:
        return {
            "division": division or "ALL",
            "items": warehouse.get_anomalies(division=division, limit=limit),
        }

    return app


app = create_app()
