import { useCallback, useEffect, useState } from "react";

interface DivisionKpi {
  division: string;
  total_events: number;
  anomaly_count: number;
  anomaly_rate_pct: number;
  wape_pct: number;
  avg_in_stock_rate: number;
  net_revenue_impact_usd: number;
}

interface RootCauseSummary {
  root_cause: string;
  count: number;
  revenue_impact_usd: number;
}

interface AnomalyItem {
  event_id: string;
  event_ts: string;
  sku_id: string;
  division: string;
  store_id: string;
  units_sold: number;
  expected_units: number;
  residual_pct: number;
  in_stock_rate: number;
  root_cause: string;
  revenue_impact_usd: number;
}

interface KpiResponse {
  layers: { bronze: number; silver: number; anomalies: number };
  divisions: DivisionKpi[];
  root_causes: RootCauseSummary[];
}

const API_BASE = import.meta.env.VITE_API_BASE_URL ?? "http://localhost:8000";

export default function App() {
  const [kpis, setKpis] = useState<KpiResponse | null>(null);
  const [anomalies, setAnomalies] = useState<AnomalyItem[]>([]);
  const [selectedDivision, setSelectedDivision] = useState<string>("ALL");
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState<boolean>(true);

  const loadData = useCallback(async (division: string) => {
    try {
      setError(null);
      const q = division === "ALL" ? "" : `?division=${encodeURIComponent(division)}`;
      const [kpiRes, anomRes] = await Promise.all([
        fetch(`${API_BASE}/kpis`),
        fetch(`${API_BASE}/anomalies${q}`),
      ]);
      if (!kpiRes.ok || !anomRes.ok) {
        throw new Error("API request failed");
      }
      const kpiJson: KpiResponse = await kpiRes.json();
      const anomJson: { items: AnomalyItem[] } = await anomRes.json();
      setKpis(kpiJson);
      setAnomalies(anomJson.items);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to connect to Lakehouse API");
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadData(selectedDivision);
  }, [selectedDivision, loadData]);

  const simulateStockout = async () => {
    const id = `evt-ui-${Date.now()}`;
    await fetch(`${API_BASE}/events/ingest`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        events: [
          {
            event_id: id,
            event_ts: new Date().toISOString(),
            sku_id: "SKU-EL-101",
            division: "Electronics",
            store_id: "ST-03",
            units_sold: 7.0,
            expected_units: 45.0,
            unit_price: 189.0,
            baseline_price: 189.0,
            promo_discount_pct: 0.0,
            in_stock_rate: 0.22,
            supplier_lead_days: 3.1,
          },
        ],
      }),
    });
    await loadData(selectedDivision);
  };

  return (
    <div className="container">
      <header className="header">
        <div>
          <h1>Real-Time Demand &amp; Anomaly Lakehouse</h1>
          <p className="subtitle">Bronze → Silver → Gold Medallion Telemetry &amp; Root-Cause Attribution</p>
        </div>
        <div className="actions">
          <select value={selectedDivision} onChange={(e) => setSelectedDivision(e.target.value)}>
            <option value="ALL">All Divisions</option>
            <option value="Electronics">Electronics</option>
            <option value="Apparel">Apparel</option>
            <option value="Grocery">Grocery</option>
            <option value="Home">Home</option>
          </select>
          <button onClick={simulateStockout}>Inject Stockout Event</button>
        </div>
      </header>

      {error && <div className="banner error">{error} (Start API on {API_BASE})</div>}
      {loading && <div className="banner">Loading Gold KPIs...</div>}

      {kpis && (
        <>
          <section className="grid">
            {kpis.divisions.map((d) => (
              <div key={d.division} className="card">
                <h3>{d.division}</h3>
                <div className="metric">{d.anomaly_count} anomalies</div>
                <div className="meta">
                  WAPE: {d.wape_pct.toFixed(2)}% · In-Stock: {(d.avg_in_stock_rate * 100).toFixed(1)}%
                </div>
                <div className="meta">
                  Net Rev Impact: ${d.net_revenue_impact_usd.toLocaleString()}
                </div>
              </div>
            ))}
          </section>

          <section className="panel">
            <h2>Root-Cause Driver Breakdown</h2>
            <div className="pills">
              {kpis.root_causes.map((r) => (
                <span key={r.root_cause} className="pill">
                  <strong>{r.root_cause}</strong>: {r.count} (${r.revenue_impact_usd.toLocaleString()})
                </span>
              ))}
            </div>
          </section>
        </>
      )}

      <section className="panel">
        <h2>Recent Anomaly Feed ({selectedDivision})</h2>
        <table>
          <thead>
            <tr>
              <th>Event ID</th>
              <th>SKU</th>
              <th>Division</th>
              <th>Units / Exp</th>
              <th>Residual</th>
              <th>In-Stock</th>
              <th>Root Cause</th>
              <th>Rev Impact</th>
            </tr>
          </thead>
          <tbody>
            {anomalies.map((a) => (
              <tr key={a.event_id}>
                <td>{a.event_id}</td>
                <td>{a.sku_id}</td>
                <td>{a.division}</td>
                <td>
                  {a.units_sold.toFixed(1)} / {a.expected_units.toFixed(1)}
                </td>
                <td>{a.residual_pct > 0 ? `+${a.residual_pct}%` : `${a.residual_pct}%`}</td>
                <td>{(a.in_stock_rate * 100).toFixed(0)}%</td>
                <td>
                  <span className="badge">{a.root_cause}</span>
                </td>
                <td>${a.revenue_impact_usd.toLocaleString()}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </section>
    </div>
  );
}
