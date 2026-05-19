import pytest
from pydantic import ValidationError

from common.proto_utils import batch_from_proto, batch_to_proto, make_sample_batch
from common.schemas import TelemetryBatchSchema, TelemetryEventSchema


def test_valid_event():
    event = TelemetryEventSchema(
        device_id="d1",
        timestamp_ms=1_700_000_000_000,
        temperature=25.0,
        vibration_amplitude=1.2,
        status_code=200,
    )
    assert event.device_id == "d1"


def test_invalid_temperature():
    with pytest.raises(ValidationError):
        TelemetryEventSchema(
            device_id="d1",
            timestamp_ms=1_700_000_000_000,
            temperature=500.0,
            vibration_amplitude=1.2,
            status_code=200,
        )


def test_proto_round_trip():
    batch = make_sample_batch(device_id="device-42", count=3)
    encoded = batch_to_proto(batch)
    decoded = batch_from_proto(encoded)
    assert len(decoded.events) == 3
    assert decoded.events[0].device_id == "device-42"


def test_empty_batch_rejected():
    with pytest.raises(ValidationError):
        TelemetryBatchSchema(events=[])
