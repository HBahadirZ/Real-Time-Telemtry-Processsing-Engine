from datetime import UTC, datetime

from common.schemas import LiveAlertUpdate, TelemetryEventSchema


def check_temperature_anomaly(
    event: TelemetryEventSchema,
    threshold: float,
) -> LiveAlertUpdate | None:
    if event.temperature > threshold:
        return LiveAlertUpdate(
            device_id=event.device_id,
            metric="temperature",
            value=event.temperature,
            threshold=threshold,
            detected_at_ms=event.timestamp_ms,
        )
    return None


def alert_detected_at(alert: LiveAlertUpdate) -> datetime:
    return datetime.fromtimestamp(alert.detected_at_ms / 1000.0, tz=UTC)
