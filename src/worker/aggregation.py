from dataclasses import dataclass, field
from datetime import UTC, datetime

from common.schemas import LiveMetricUpdate, TelemetryEventSchema


@dataclass
class _WindowBucket:
    temperatures: list[float] = field(default_factory=list)
    vibrations: list[float] = field(default_factory=list)
    window_start_ms: int = 0
    window_end_ms: int = 0


class WindowAggregator:
    """10-second tumbling windows per device and globally."""

    def __init__(self, window_seconds: int = 10) -> None:
        self.window_seconds = window_seconds
        self._device_buckets: dict[str, _WindowBucket] = {}
        self._global_bucket = _WindowBucket()

    def _window_bounds_ms(self, timestamp_ms: int) -> tuple[int, int]:
        window_ms = self.window_seconds * 1000
        start = (timestamp_ms // window_ms) * window_ms
        return start, start + window_ms

    def ingest(self, event: TelemetryEventSchema) -> list[LiveMetricUpdate]:
        closed: list[LiveMetricUpdate] = []
        closed.extend(self._ingest_bucket(event, self._device_buckets, event.device_id))
        closed.extend(self._ingest_bucket(event, {"__global__": self._global_bucket}, None))
        return closed

    def _ingest_bucket(
        self,
        event: TelemetryEventSchema,
        buckets: dict[str, _WindowBucket],
        device_id: str | None,
    ) -> list[LiveMetricUpdate]:
        key = device_id if device_id else "__global__"
        if key not in buckets and device_id:
            buckets[key] = _WindowBucket()
        bucket = buckets[key] if device_id else self._global_bucket

        start_ms, end_ms = self._window_bounds_ms(event.timestamp_ms)
        closed: list[LiveMetricUpdate] = []

        if bucket.window_start_ms and start_ms != bucket.window_start_ms and bucket.temperatures:
            closed.extend(self._close_bucket(bucket, device_id))

        if not bucket.window_start_ms:
            bucket.window_start_ms = start_ms
            bucket.window_end_ms = end_ms

        bucket.temperatures.append(event.temperature)
        bucket.vibrations.append(event.vibration_amplitude)
        return closed

    def _close_bucket(self, bucket: _WindowBucket, device_id: str | None) -> list[LiveMetricUpdate]:
        updates: list[LiveMetricUpdate] = []
        if bucket.temperatures:
            avg_temp = sum(bucket.temperatures) / len(bucket.temperatures)
            updates.append(
                LiveMetricUpdate(
                    metric="avg_temperature",
                    value=avg_temp,
                    device_id=device_id,
                    window_start_ms=bucket.window_start_ms,
                    window_end_ms=bucket.window_end_ms,
                )
            )
        if bucket.vibrations:
            avg_vib = sum(bucket.vibrations) / len(bucket.vibrations)
            updates.append(
                LiveMetricUpdate(
                    metric="avg_vibration",
                    value=avg_vib,
                    device_id=device_id,
                    window_start_ms=bucket.window_start_ms,
                    window_end_ms=bucket.window_end_ms,
                )
            )
        bucket.temperatures.clear()
        bucket.vibrations.clear()
        bucket.window_start_ms = 0
        bucket.window_end_ms = 0
        return updates

    def flush_all(self) -> list[LiveMetricUpdate]:
        updates: list[LiveMetricUpdate] = []
        for device_id, bucket in list(self._device_buckets.items()):
            if bucket.temperatures:
                updates.extend(self._close_bucket(bucket, device_id=device_id))
        if self._global_bucket.temperatures:
            updates.extend(self._close_bucket(self._global_bucket, device_id=None))
        return updates


def window_datetimes(start_ms: int, end_ms: int) -> tuple[datetime, datetime]:
    return (
        datetime.fromtimestamp(start_ms / 1000.0, tz=UTC),
        datetime.fromtimestamp(end_ms / 1000.0, tz=UTC),
    )
