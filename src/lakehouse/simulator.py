from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from typing import Literal

import numpy as np

Division = Literal["Electronics", "Apparel", "Grocery", "Home"]
RootCause = Literal["NORMAL", "STOCKOUT_SPIKE", "PROMO_SURGE", "PRICE_SHOCK", "SUPPLY_DELAY"]

DIVISIONS: tuple[Division, ...] = ("Electronics", "Apparel", "Grocery", "Home")
SKU_CATALOG = [
    ("SKU-EL-101", "Electronics", 189.0, 42.0),
    ("SKU-EL-104", "Electronics", 299.0, 28.0),
    ("SKU-AP-201", "Apparel", 54.0, 85.0),
    ("SKU-AP-208", "Apparel", 78.0, 62.0),
    ("SKU-GR-301", "Grocery", 12.5, 210.0),
    ("SKU-GR-312", "Grocery", 8.0, 280.0),
    ("SKU-HM-401", "Home", 115.0, 50.0),
    ("SKU-HM-409", "Home", 64.0, 74.0),
]


@dataclass
class PosEvent:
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
    is_injected_anomaly: bool = False
    injected_root_cause: str = "NORMAL"

    def to_dict(self) -> dict[str, object]:
        return asdict(self)


def generate_pos_stream(n_events: int = 2400, anomaly_rate: float = 0.06, seed: int = 42) -> list[PosEvent]:
    """Generate realistic streaming retail POS + inventory telemetry with labeled ground-truth anomalies."""
    rng = np.random.default_rng(seed)
    base_ts = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    events: list[PosEvent] = []

    for i in range(n_events):
        sku_id, division, base_price, base_demand = SKU_CATALOG[i % len(SKU_CATALOG)]
        store_id = f"ST-{(i % 12) + 1:02d}"
        ts = (base_ts + timedelta(minutes=i * 2)).isoformat()

        hour = (8 + (i * 2) // 60) % 24
        diurnal = 1.0 + 0.18 * np.sin(2.0 * np.pi * hour / 24.0)
        promo = float(rng.choice([0.0, 0.05, 0.10, 0.15], p=[0.65, 0.15, 0.12, 0.08]))
        in_stock = float(np.clip(rng.normal(0.95, 0.025), 0.84, 1.0))
        lead_days = float(np.clip(rng.normal(3.2, 0.5), 1.5, 5.5))
        price = round(base_price * (1.0 - promo), 2)

        expected = round(base_demand * diurnal * (1.0 + 1.4 * promo), 2)
        units = float(max(0.0, expected * rng.normal(1.0, 0.08)))

        is_anom = bool(rng.random() < anomaly_rate)
        cause: RootCause = "NORMAL"
        if is_anom:
            cause = str(rng.choice(["STOCKOUT_SPIKE", "PROMO_SURGE", "PRICE_SHOCK", "SUPPLY_DELAY"]))  # type: ignore[assignment]
            if cause == "STOCKOUT_SPIKE":
                in_stock = float(rng.uniform(0.18, 0.48))
                units = float(expected * rng.uniform(0.15, 0.42))
            elif cause == "PROMO_SURGE":
                promo = float(rng.uniform(0.35, 0.55))
                price = round(base_price * (1.0 - promo), 2)
                units = float(expected * rng.uniform(2.1, 3.2))
            elif cause == "PRICE_SHOCK":
                price = round(base_price * float(rng.uniform(1.30, 1.55)), 2)
                promo = 0.0
                units = float(expected * rng.uniform(0.25, 0.48))
            elif cause == "SUPPLY_DELAY":
                lead_days = float(rng.uniform(9.5, 16.0))
                in_stock = float(rng.uniform(0.50, 0.68))
                units = float(expected * rng.uniform(0.45, 0.62))

        events.append(
            PosEvent(
                event_id=f"evt-{i:06d}",
                event_ts=ts,
                sku_id=sku_id,
                division=division,
                store_id=store_id,
                units_sold=round(units, 2),
                expected_units=expected,
                unit_price=price,
                baseline_price=base_price,
                promo_discount_pct=round(promo, 3),
                in_stock_rate=round(in_stock, 3),
                supplier_lead_days=round(lead_days, 2),
                is_injected_anomaly=is_anom,
                injected_root_cause=cause,
            )
        )
    return events
