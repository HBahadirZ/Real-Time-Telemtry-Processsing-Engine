from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    redis_url: str = Field(default="redis://localhost:6379/0", alias="REDIS_URL")
    database_url: str = Field(
        default="postgresql://telemetry:telemetry@localhost:5432/telemetry",
        alias="DATABASE_URL",
    )
    stream_name: str = Field(default="telemetry:stream", alias="STREAM_NAME")
    live_channel: str = Field(default="telemetry:live", alias="LIVE_CHANNEL")
    consumer_group: str = Field(default="telemetry-workers", alias="CONSUMER_GROUP")

    batch_size: int = Field(default=500, alias="BATCH_SIZE")
    flush_interval_sec: float = Field(default=1.0, alias="FLUSH_INTERVAL_SEC")
    temp_alert_c: float = Field(default=85.0, alias="TEMP_ALERT_C")
    window_seconds: int = Field(default=10, alias="WINDOW_SECONDS")

    max_buffer_size: int = Field(default=10000, alias="MAX_BUFFER_SIZE")
    stream_length_warn: int = Field(default=50000, alias="STREAM_LENGTH_WARN")
    read_count: int = Field(default=100, alias="READ_COUNT")
    read_block_ms: int = Field(default=2000, alias="READ_BLOCK_MS")

    ingestion_host: str = Field(default="0.0.0.0", alias="INGESTION_HOST")
    ingestion_port: int = Field(default=8000, alias="INGESTION_PORT")


@lru_cache
def get_settings() -> Settings:
    return Settings()
