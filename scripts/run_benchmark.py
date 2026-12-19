#!/usr/bin/env python3
"""Benchmark streaming Medallion pipeline: Precision, Recall, F1, RCA accuracy, and throughput."""

from __future__ import annotations

import json
import os
import time
from pathlib import Path

import mlflow

from lakehouse.detector import DemandAnomalyDetector
from lakehouse.simulator import generate_pos_stream
from lakehouse.warehouse import MedallionWarehouse


def main() -> None:
    tracking_uri = os.getenv("MLFLOW_TRACKING_URI")
    if not tracking_uri:
        os.environ["MLFLOW_ALLOW_FILE_STORE"] = "true"
        tracking_uri = Path("mlruns").resolve().as_uri()
    mlflow.set_tracking_uri(tracking_uri)
    mlflow.set_experiment("demand-anomaly-lakehouse")

    train_events = generate_pos_stream(n_events=1200, anomaly_rate=0.06, seed=101)
    stream_events = generate_pos_stream(n_events=2400, anomaly_rate=0.06, seed=202)

    detector = DemandAnomalyDetector(contamination=0.06, random_state=42)
    detector.fit(train_events)

    warehouse = MedallionWarehouse(Path("data/benchmark_lakehouse.db"))

    t0 = time.perf_counter()
    warehouse.ingest_bronze(stream_events)
    scored = detector.score_batch(stream_events)
    warehouse.write_silver(scored)
    elapsed_s = time.perf_counter() - t0

    tp = fp = fn = tn = 0
    rca_correct = rca_total = 0
    for ev, sc in zip(stream_events, scored):
        if ev.is_injected_anomaly and sc.is_anomaly:
            tp += 1
            rca_total += 1
            if sc.root_cause == ev.injected_root_cause:
                rca_correct += 1
        elif not ev.is_injected_anomaly and sc.is_anomaly:
            fp += 1
        elif ev.is_injected_anomaly and not sc.is_anomaly:
            fn += 1
        else:
            tn += 1

    precision = tp / max(1, tp + fp)
    recall = tp / max(1, tp + fn)
    f1 = 2 * precision * recall / max(1e-9, precision + recall)
    rca_acc = rca_correct / max(1, rca_total)
    throughput = len(stream_events) / max(1e-6, elapsed_s)

    report = {
        "stream_events": len(stream_events),
        "injected_anomalies": tp + fn,
        "detected_anomalies": tp + fp,
        "tp": tp,
        "fp": fp,
        "fn": fn,
        "precision": round(precision, 4),
        "recall": round(recall, 4),
        "f1": round(f1, 4),
        "rca_attribution_accuracy": round(rca_acc, 4),
        "end_to_end_ms": round(elapsed_s * 1000.0, 2),
        "throughput_events_per_sec": round(throughput, 1),
        "division_kpis": warehouse.get_division_kpis(),
    }

    with mlflow.start_run(run_name="medallion-isolation-forest-bench"):
        mlflow.log_metrics(
            {
                "precision": report["precision"],
                "recall": report["recall"],
                "f1": report["f1"],
                "rca_accuracy": report["rca_attribution_accuracy"],
                "throughput_eps": report["throughput_events_per_sec"],
            }
        )

    out_path = Path("data/benchmark_results.json")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
