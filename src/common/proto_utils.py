from datetime import UTC, datetime

from common.proto import telemetry_pb2
from common.schemas import TelemetryBatchSchema, TelemetryEventSchema


def batch_from_proto(data: bytes) -> TelemetryBatchSchema:
    batch = telemetry_pb2.TelemetryBatch()
    batch.ParseFromString(data)
    events = [
        TelemetryEventSchema(
            device_id=e.device_id,
            timestamp_ms=e.timestamp_ms,
            temperature=e.temperature,
            vibration_amplitude=e.vibration_amplitude,
            status_code=e.status_code,
        )
        for e in batch.events
    ]
    return TelemetryBatchSchema(events=events)


def batch_to_proto(batch: TelemetryBatchSchema) -> bytes:
    proto_batch = telemetry_pb2.TelemetryBatch()
    for event in batch.events:
        proto_batch.events.append(
            telemetry_pb2.TelemetryEvent(
                device_id=event.device_id,
                timestamp_ms=event.timestamp_ms,
                temperature=event.temperature,
                vibration_amplitude=event.vibration_amplitude,
                status_code=event.status_code,
            )
        )
    return proto_batch.SerializeToString()


def make_sample_batch(device_id: str = "device-001", count: int = 1) -> TelemetryBatchSchema:
    now_ms = int(datetime.now(tz=UTC).timestamp() * 1000)
    events = [
        TelemetryEventSchema(
            device_id=device_id,
            timestamp_ms=now_ms + i,
            temperature=22.5 + i * 0.1,
            vibration_amplitude=0.5,
            status_code=200,
        )
        for i in range(count)
    ]
    return TelemetryBatchSchema(events=events)
