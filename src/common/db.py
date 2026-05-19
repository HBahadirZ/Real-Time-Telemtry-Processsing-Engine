from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime

import asyncpg

from common.config import Settings, get_settings
from common.schemas import TelemetryEventSchema

_pool: asyncpg.Pool | None = None

INSERT_RAW_SQL = """
INSERT INTO telemetry_raw (device_id, timestamp, temperature, vibration_amplitude, status_code)
VALUES ($1, $2, $3, $4, $5)
"""

INSERT_AGGREGATE_SQL = """
INSERT INTO telemetry_aggregates (window_start, window_end, metric_name, value, device_id)
VALUES ($1, $2, $3, $4, $5)
"""

INSERT_ANOMALY_SQL = """
INSERT INTO anomaly_events (device_id, metric, value, threshold, detected_at)
VALUES ($1, $2, $3, $4, $5)
"""


async def create_pool(settings: Settings | None = None) -> asyncpg.Pool:
    global _pool
    if _pool is not None:
        return _pool
    cfg = settings or get_settings()
    _pool = await asyncpg.create_pool(
        dsn=cfg.database_url,
        min_size=2,
        max_size=10,
        command_timeout=30,
    )
    return _pool


async def close_pool() -> None:
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None


@asynccontextmanager
async def acquire_connection(pool: asyncpg.Pool | None = None) -> AsyncIterator[asyncpg.Connection]:
    p = pool or await create_pool()
    async with p.acquire() as conn:
        yield conn


async def batch_insert_raw(
    events: list[TelemetryEventSchema],
    pool: asyncpg.Pool | None = None,
) -> int:
    if not events:
        return 0
    p = pool or await create_pool()
    records = [
        (
            e.device_id,
            e.timestamp,
            e.temperature,
            e.vibration_amplitude,
            e.status_code,
        )
        for e in events
    ]
    async with p.acquire() as conn:
        async with conn.transaction():
            await conn.executemany(INSERT_RAW_SQL, records)
    return len(records)


async def insert_aggregate(
    window_start: datetime,
    window_end: datetime,
    metric_name: str,
    value: float,
    device_id: str | None = None,
    pool: asyncpg.Pool | None = None,
) -> None:
    p = pool or await create_pool()
    async with p.acquire() as conn:
        await conn.execute(
            INSERT_AGGREGATE_SQL,
            window_start,
            window_end,
            metric_name,
            value,
            device_id,
        )


async def insert_anomaly(
    device_id: str,
    metric: str,
    value: float,
    threshold: float,
    detected_at: datetime,
    pool: asyncpg.Pool | None = None,
) -> None:
    p = pool or await create_pool()
    async with p.acquire() as conn:
        await conn.execute(
            INSERT_ANOMALY_SQL,
            device_id,
            metric,
            value,
            threshold,
            detected_at,
        )
