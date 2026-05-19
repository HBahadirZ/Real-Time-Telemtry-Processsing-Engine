from common.schemas import TelemetryEventSchema
from worker.aggregation import WindowAggregator


def _event(device_id: str, ts_ms: int, temp: float = 25.0) -> TelemetryEventSchema:
    return TelemetryEventSchema(
        device_id=device_id,
        timestamp_ms=ts_ms,
        temperature=temp,
        vibration_amplitude=1.0,
        status_code=200,
    )


def test_window_closes_on_boundary():
    agg = WindowAggregator(window_seconds=10)
    # Window 0-10s: timestamps 1000-9000 ms in same window if we use 5000ms base
    base = 10_000
    agg.ingest(_event("d1", base + 1000, 20.0))
    agg.ingest(_event("d1", base + 2000, 30.0))
    closed = agg.ingest(_event("d1", base + 11_000, 40.0))
    temp_updates = [u for u in closed if u.metric == "avg_temperature" and u.device_id == "d1"]
    assert len(temp_updates) >= 1
    assert temp_updates[0].value == 25.0


def test_global_aggregate():
    agg = WindowAggregator(window_seconds=10)
    base = 20_000
    agg.ingest(_event("d1", base + 1000, 10.0))
    closed = agg.ingest(_event("d2", base + 11_000, 30.0))
    global_updates = [u for u in closed if u.device_id is None and u.metric == "avg_temperature"]
    assert any(u.value == 10.0 for u in global_updates)


def test_anomaly_threshold_logic():
    from worker.anomaly import check_temperature_anomaly

    event = _event("hot-device", 1_000_000, temp=90.0)
    alert = check_temperature_anomaly(event, threshold=85.0)
    assert alert is not None
    assert alert.device_id == "hot-device"

    normal = check_temperature_anomaly(_event("cool", 1_000_000, temp=20.0), threshold=85.0)
    assert normal is None
