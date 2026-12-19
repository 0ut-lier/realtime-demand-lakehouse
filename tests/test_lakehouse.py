from fastapi.testclient import TestClient

from lakehouse.api import create_app
from lakehouse.detector import DemandAnomalyDetector
from lakehouse.simulator import generate_pos_stream


def test_detector_precision_recall_and_rca() -> None:
    train = generate_pos_stream(n_events=800, anomaly_rate=0.06, seed=11)
    test = generate_pos_stream(n_events=1000, anomaly_rate=0.06, seed=22)

    detector = DemandAnomalyDetector(contamination=0.06, random_state=42).fit(train)
    scored = detector.score_batch(test)

    tp = sum(1 for e, s in zip(test, scored) if e.is_injected_anomaly and s.is_anomaly)
    fp = sum(1 for e, s in zip(test, scored) if not e.is_injected_anomaly and s.is_anomaly)
    fn = sum(1 for e, s in zip(test, scored) if e.is_injected_anomaly and not s.is_anomaly)
    rca_hits = sum(1 for e, s in zip(test, scored) if e.is_injected_anomaly and s.is_anomaly and e.injected_root_cause == s.root_cause)

    precision = tp / max(1, tp + fp)
    recall = tp / max(1, tp + fn)
    assert precision >= 0.85
    assert recall >= 0.90
    assert (rca_hits / max(1, tp)) >= 0.90


def test_medallion_api_ingest_kpis_and_filtering() -> None:
    app = create_app(db_path=":memory:", seed_demo_data=True)
    client = TestClient(app)

    h = client.get("/health")
    assert h.status_code == 200
    assert h.json()["layers"]["bronze"] == 600
    assert h.json()["layers"]["silver"] == 600

    k = client.get("/kpis")
    assert k.status_code == 200
    assert len(k.json()["divisions"]) == 4

    # Ingest a clear stockout anomaly event
    batch = {
        "events": [
            {
                "event_id": "evt-live-999",
                "event_ts": "2026-12-20T12:00:00+00:00",
                "sku_id": "SKU-EL-101",
                "division": "Electronics",
                "store_id": "ST-01",
                "units_sold": 8.0,
                "expected_units": 48.0,
                "unit_price": 189.0,
                "baseline_price": 189.0,
                "promo_discount_pct": 0.0,
                "in_stock_rate": 0.25,
                "supplier_lead_days": 3.0,
            }
        ]
    }
    ing = client.post("/events/ingest", json=batch)
    assert ing.status_code == 200
    assert ing.json()["anomalies_detected"] == 1

    an = client.get("/anomalies", params={"division": "Electronics", "limit": 5})
    assert an.status_code == 200
    items = an.json()["items"]
    assert any(item["event_id"] == "evt-live-999" and item["root_cause"] == "STOCKOUT_SPIKE" for item in items)
