from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

from lakehouse.detector import ScoredEvent
from lakehouse.simulator import PosEvent


class MedallionWarehouse:
    """Bronze → Silver → Gold Medallion Lakehouse store (SQLite local runtime; mirrors PostgreSQL & Snowflake DDL)."""

    def __init__(self, db_path: Path | str = ":memory:") -> None:
        self.db_path = str(db_path)
        if self.db_path != ":memory:":
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS bronze_pos_events (
                event_id TEXT PRIMARY KEY,
                ingested_at TEXT DEFAULT CURRENT_TIMESTAMP,
                raw_payload TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS silver_scored_demand (
                event_id TEXT PRIMARY KEY,
                event_ts TEXT NOT NULL,
                sku_id TEXT NOT NULL,
                division TEXT NOT NULL,
                store_id TEXT NOT NULL,
                units_sold REAL NOT NULL,
                expected_units REAL NOT NULL,
                unit_price REAL NOT NULL,
                promo_discount_pct REAL NOT NULL,
                in_stock_rate REAL NOT NULL,
                supplier_lead_days REAL NOT NULL,
                residual_pct REAL NOT NULL,
                anomaly_score REAL NOT NULL,
                is_anomaly INTEGER NOT NULL,
                root_cause TEXT NOT NULL,
                revenue_impact_usd REAL NOT NULL
            );

            CREATE TABLE IF NOT EXISTS gold_division_kpis (
                division TEXT PRIMARY KEY,
                total_events INTEGER NOT NULL,
                anomaly_count INTEGER NOT NULL,
                anomaly_rate_pct REAL NOT NULL,
                wape_pct REAL NOT NULL,
                avg_in_stock_rate REAL NOT NULL,
                net_revenue_impact_usd REAL NOT NULL
            );
            """
        )
        self.conn.commit()

    def ingest_bronze(self, events: list[PosEvent]) -> int:
        rows = [(e.event_id, json.dumps(e.to_dict())) for e in events]
        self.conn.executemany(
            "INSERT OR REPLACE INTO bronze_pos_events (event_id, raw_payload) VALUES (?, ?)",
            rows,
        )
        self.conn.commit()
        return len(rows)

    def write_silver(self, scored: list[ScoredEvent]) -> int:
        rows = [
            (
                s.event_id,
                s.event_ts,
                s.sku_id,
                s.division,
                s.store_id,
                s.units_sold,
                s.expected_units,
                s.unit_price,
                s.promo_discount_pct,
                s.in_stock_rate,
                s.supplier_lead_days,
                s.residual_pct,
                s.anomaly_score,
                int(s.is_anomaly),
                s.root_cause,
                s.revenue_impact_usd,
            )
            for s in scored
        ]
        self.conn.executemany(
            """
            INSERT OR REPLACE INTO silver_scored_demand (
                event_id, event_ts, sku_id, division, store_id, units_sold, expected_units,
                unit_price, promo_discount_pct, in_stock_rate, supplier_lead_days,
                residual_pct, anomaly_score, is_anomaly, root_cause, revenue_impact_usd
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            rows,
        )
        self.conn.commit()
        self.refresh_gold()
        return len(rows)

    def refresh_gold(self) -> None:
        self.conn.execute("DELETE FROM gold_division_kpis")
        self.conn.execute(
            """
            INSERT INTO gold_division_kpis (
                division, total_events, anomaly_count, anomaly_rate_pct,
                wape_pct, avg_in_stock_rate, net_revenue_impact_usd
            )
            SELECT
                division,
                COUNT(*) AS total_events,
                SUM(is_anomaly) AS anomaly_count,
                ROUND(100.0 * SUM(is_anomaly) / COUNT(*), 2) AS anomaly_rate_pct,
                ROUND(100.0 * SUM(ABS(units_sold - expected_units)) / MAX(1.0, SUM(expected_units)), 2) AS wape_pct,
                ROUND(AVG(in_stock_rate), 4) AS avg_in_stock_rate,
                ROUND(SUM(revenue_impact_usd), 2) AS net_revenue_impact_usd
            FROM silver_scored_demand
            GROUP BY division
            """
        )
        self.conn.commit()

    def get_division_kpis(self) -> list[dict[str, Any]]:
        cur = self.conn.execute("SELECT * FROM gold_division_kpis ORDER BY anomaly_count DESC, division ASC")
        return [dict(r) for r in cur.fetchall()]

    def get_anomalies(self, division: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        if division:
            cur = self.conn.execute(
                """
                SELECT * FROM silver_scored_demand
                WHERE is_anomaly = 1 AND division = ?
                ORDER BY event_ts DESC LIMIT ?
                """,
                (division, limit),
            )
        else:
            cur = self.conn.execute(
                """
                SELECT * FROM silver_scored_demand
                WHERE is_anomaly = 1
                ORDER BY event_ts DESC LIMIT ?
                """,
                (limit,),
            )
        return [dict(r) for r in cur.fetchall()]

    def get_root_cause_breakdown(self) -> list[dict[str, Any]]:
        cur = self.conn.execute(
            """
            SELECT root_cause, COUNT(*) AS count, ROUND(SUM(revenue_impact_usd), 2) AS revenue_impact_usd
            FROM silver_scored_demand
            WHERE is_anomaly = 1
            GROUP BY root_cause
            ORDER BY count DESC
            """
        )
        return [dict(r) for r in cur.fetchall()]

    def counts(self) -> dict[str, int]:
        bronze = self.conn.execute("SELECT COUNT(*) FROM bronze_pos_events").fetchone()[0]
        silver = self.conn.execute("SELECT COUNT(*) FROM silver_scored_demand").fetchone()[0]
        anomalies = self.conn.execute("SELECT COUNT(*) FROM silver_scored_demand WHERE is_anomaly = 1").fetchone()[0]
        return {"bronze": int(bronze), "silver": int(silver), "anomalies": int(anomalies)}
