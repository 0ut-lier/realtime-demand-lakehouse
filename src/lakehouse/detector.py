from __future__ import annotations

from dataclasses import dataclass

import numpy as np
from sklearn.ensemble import IsolationForest

from lakehouse.simulator import PosEvent


@dataclass
class ScoredEvent:
    event_id: str
    event_ts: str
    sku_id: str
    division: str
    store_id: str
    units_sold: float
    expected_units: float
    unit_price: float
    baseline_price: float
    promo_discount_pct: float
    in_stock_rate: float
    supplier_lead_days: float
    residual_pct: float
    anomaly_score: float
    is_anomaly: bool
    root_cause: str
    revenue_impact_usd: float


class DemandAnomalyDetector:
    """Hybrid Isolation Forest + domain residual anomaly detector with root-cause driver attribution."""

    def __init__(self, contamination: float = 0.06, random_state: int = 42) -> None:
        self.model = IsolationForest(
            n_estimators=120,
            contamination=contamination,
            random_state=random_state,
        )
        self._fitted = False

    @staticmethod
    def _feature_row(ev: PosEvent) -> list[float]:
        residual_ratio = (ev.units_sold - ev.expected_units) / max(1.0, ev.expected_units)
        price_ratio = ev.unit_price / max(0.01, ev.baseline_price)
        return [
            residual_ratio,
            abs(residual_ratio),
            price_ratio,
            ev.promo_discount_pct,
            ev.in_stock_rate,
            ev.supplier_lead_days,
        ]

    def fit(self, events: list[PosEvent]) -> "DemandAnomalyDetector":
        X = np.array([self._feature_row(e) for e in events], dtype=np.float64)
        self.model.fit(X)
        self._fitted = True
        return self

    @staticmethod
    def attribute_root_cause(ev: PosEvent, residual_ratio: float) -> str:
        price_ratio = ev.unit_price / max(0.01, ev.baseline_price)
        if ev.supplier_lead_days >= 8.0:
            return "SUPPLY_DELAY"
        if ev.in_stock_rate < 0.65:
            return "STOCKOUT_SPIKE"
        if price_ratio >= 1.20 and residual_ratio < -0.25:
            return "PRICE_SHOCK"
        if ev.promo_discount_pct >= 0.25 and residual_ratio > 0.45:
            return "PROMO_SURGE"
        if residual_ratio < -0.30:
            return "STOCKOUT_SPIKE"
        if residual_ratio > 0.45:
            return "PROMO_SURGE"
        return "NORMAL"

    def score_batch(self, events: list[PosEvent]) -> list[ScoredEvent]:
        if not events:
            return []
        if not self._fitted:
            self.fit(events)

        X = np.array([self._feature_row(e) for e in events], dtype=np.float64)
        # decision_function > 0 is normal, < 0 is anomalous; invert so higher = more anomalous
        raw_scores = -self.model.decision_function(X)
        preds = self.model.predict(X)

        scored: list[ScoredEvent] = []
        for ev, raw_score, pred in zip(events, raw_scores, preds):
            residual_ratio = (ev.units_sold - ev.expected_units) / max(1.0, ev.expected_units)
            residual_pct = round(residual_ratio * 100.0, 2)
            # Combine IsolationForest decision with operational guardrails to cut false positives
            is_anom = bool((pred == -1 and abs(residual_ratio) >= 0.28) or abs(residual_ratio) >= 0.48)
            root_cause = self.attribute_root_cause(ev, residual_ratio) if is_anom else "NORMAL"
            rev_impact = round((ev.units_sold - ev.expected_units) * ev.unit_price, 2)

            scored.append(
                ScoredEvent(
                    event_id=ev.event_id,
                    event_ts=ev.event_ts,
                    sku_id=ev.sku_id,
                    division=ev.division,
                    store_id=ev.store_id,
                    units_sold=ev.units_sold,
                    expected_units=ev.expected_units,
                    unit_price=ev.unit_price,
                    baseline_price=ev.baseline_price,
                    promo_discount_pct=ev.promo_discount_pct,
                    in_stock_rate=ev.in_stock_rate,
                    supplier_lead_days=ev.supplier_lead_days,
                    residual_pct=residual_pct,
                    anomaly_score=round(float(raw_score), 4),
                    is_anomaly=is_anom,
                    root_cause=root_cause,
                    revenue_impact_usd=rev_impact,
                )
            )
        return scored
