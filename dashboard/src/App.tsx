import {
  CartesianGrid,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { useLiveWebSocket } from "./hooks/useLiveWebSocket";

export default function App() {
  const { connected, metrics, alerts, messageRate } = useLiveWebSocket();

  const chartData = metrics.map((m, i) => ({
    index: i,
    time: new Date(m.window_end_ms).toLocaleTimeString(),
    temperature: Number(m.value.toFixed(2)),
  }));

  return (
    <>
      <header>
        <h1>Telemetry Live Dashboard</h1>
        <div>
          <span className={`status-dot ${connected ? "connected" : "disconnected"}`} />
          {connected ? "Connected" : "Reconnecting…"}
        </div>
      </header>

      <div className="stats">
        <span>Messages/s: {messageRate}</span>
        <span>Global temp samples: {chartData.length}</span>
        <span>Alerts: {alerts.length}</span>
      </div>

      <div className="grid" style={{ marginTop: "1rem" }}>
        <div className="panel">
          <h2>Global avg temperature (10s windows)</h2>
          <ResponsiveContainer width="100%" height={300}>
            <LineChart data={chartData}>
              <CartesianGrid strokeDasharray="3 3" stroke="#2d3a4f" />
              <XAxis dataKey="time" stroke="#94a3b8" tick={{ fontSize: 11 }} />
              <YAxis stroke="#94a3b8" domain={["auto", "auto"]} />
              <Tooltip
                contentStyle={{ background: "#1a2332", border: "1px solid #2d3a4f" }}
              />
              <Line
                type="monotone"
                dataKey="temperature"
                stroke="#60a5fa"
                dot={false}
                strokeWidth={2}
              />
            </LineChart>
          </ResponsiveContainer>
        </div>

        <div className="panel">
          <h2>Anomaly alerts</h2>
          <div className="alerts">
            {alerts.length === 0 && (
              <p style={{ color: "#64748b", fontSize: "0.875rem" }}>No alerts yet</p>
            )}
            {alerts.map((a, i) => (
              <div key={`${a.device_id}-${a.detected_at_ms}-${i}`} className="alert-item">
                <strong>{a.device_id}</strong>
                <br />
                {a.metric}: {a.value.toFixed(1)} (threshold {a.threshold})
                <br />
                <small>{new Date(a.detected_at_ms).toLocaleString()}</small>
              </div>
            ))}
          </div>
        </div>
      </div>

      <div className="panel" style={{ marginTop: "1rem" }}>
        <h2>Recent metrics</h2>
        {metrics
          .slice(-5)
          .reverse()
          .map((m, i) => (
            <div key={i} className="metric-item">
              {m.metric}: {m.value.toFixed(2)}
              {m.device_id ? ` (${m.device_id})` : " (global)"}
            </div>
          ))}
      </div>
    </>
  );
}
