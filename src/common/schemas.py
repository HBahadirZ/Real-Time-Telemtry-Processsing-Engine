from datetime import UTC, datetime

from pydantic import BaseModel, Field, field_validator


class TelemetryEventSchema(BaseModel):
    device_id: str = Field(min_length=1, max_length=128)
    timestamp_ms: int = Field(gt=0)
    temperature: float = Field(ge=-100.0, le=200.0)
    vibration_amplitude: float = Field(ge=0.0, le=1000.0)
    status_code: int = Field(ge=0, le=599)

    @property
    def timestamp(self) -> datetime:
        return datetime.fromtimestamp(self.timestamp_ms / 1000.0, tz=UTC)

    @field_validator("device_id")
    @classmethod
    def strip_device_id(cls, v: str) -> str:
        return v.strip()


class TelemetryBatchSchema(BaseModel):
    events: list[TelemetryEventSchema] = Field(min_length=1, max_length=1000)


class LiveMetricUpdate(BaseModel):
    type: str = "metric"
    metric: str
    value: float
    device_id: str | None = None
    window_start_ms: int
    window_end_ms: int


class LiveAlertUpdate(BaseModel):
    type: str = "alert"
    device_id: str
    metric: str
    value: float
    threshold: float
    detected_at_ms: int
