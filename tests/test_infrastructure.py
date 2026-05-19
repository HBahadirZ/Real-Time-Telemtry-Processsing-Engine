import pytest
import redis.asyncio as redis

from common.config import Settings, get_settings

pytestmark = pytest.mark.integration


@pytest.mark.asyncio
async def test_settings_loads_defaults():
    get_settings.cache_clear()
    settings = Settings()
    assert settings.stream_name == "telemetry:stream"
    assert settings.batch_size == 500


@pytest.mark.asyncio
async def test_redis_ping(skip_without_redis, redis_url: str):
    client = redis.from_url(redis_url, decode_responses=True)
    try:
        assert await client.ping() is True
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_database_connect(skip_without_db, database_url: str):
    import asyncpg

    conn = await asyncpg.connect(database_url)
    try:
        version = await conn.fetchval("SELECT version()")
        assert "PostgreSQL" in version
    finally:
        await conn.close()
