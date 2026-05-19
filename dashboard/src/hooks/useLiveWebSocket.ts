import { useCallback, useEffect, useRef, useState } from "react";

export interface MetricMessage {
  type: "metric";
  metric: string;
  value: number;
  device_id?: string | null;
  window_start_ms: number;
  window_end_ms: number;
}

export interface AlertMessage {
  type: "alert";
  device_id: string;
  metric: string;
  value: number;
  threshold: number;
  detected_at_ms: number;
}

export type LiveMessage = MetricMessage | AlertMessage;

const WS_URL =
  import.meta.env.VITE_WS_URL ??
  `${window.location.protocol === "https:" ? "wss" : "ws"}://${window.location.hostname}:8000/ws/live`;

export function useLiveWebSocket() {
  const [connected, setConnected] = useState(false);
  const [metrics, setMetrics] = useState<MetricMessage[]>([]);
  const [alerts, setAlerts] = useState<AlertMessage[]>([]);
  const [messageRate, setMessageRate] = useState(0);
  const countRef = useRef(0);
  const wsRef = useRef<WebSocket | null>(null);

  const connect = useCallback(() => {
    const ws = new WebSocket(WS_URL);
    wsRef.current = ws;

    ws.onopen = () => setConnected(true);
    ws.onclose = () => {
      setConnected(false);
      setTimeout(connect, 3000);
    };
    ws.onerror = () => ws.close();

    ws.onmessage = (event) => {
      try {
        const data = JSON.parse(event.data) as LiveMessage;
        countRef.current += 1;
        if (data.type === "metric") {
          if (data.metric === "avg_temperature" && !data.device_id) {
            setMetrics((prev) => [...prev.slice(-49), data]);
          }
        } else if (data.type === "alert") {
          setAlerts((prev) => [data, ...prev.slice(0, 99)]);
        }
      } catch {
        // ignore malformed
      }
    };
  }, []);

  useEffect(() => {
    connect();
    const interval = setInterval(() => {
      setMessageRate(countRef.current);
      countRef.current = 0;
    }, 1000);
    return () => {
      clearInterval(interval);
      wsRef.current?.close();
    };
  }, [connect]);

  return { connected, metrics, alerts, messageRate };
}
