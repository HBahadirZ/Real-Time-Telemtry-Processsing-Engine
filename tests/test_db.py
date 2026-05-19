import pytest

from common.db import batch_insert_raw, close_pool, create_pool
from common.proto_utils import make_sample_batch

pytestmark = pytest.mark.integration


@pytest.mark.asyncio
async def test_batch_insert_raw(skip_without_db, database_url: str, monkeypatch):
    monkeypatch.setenv("DATABASE_URL", database_url)
    from common.config import get_settings

    get_settings.cache_clear()

    pool = await create_pool()
    try:
        batch = make_sample_batch(device_id="test-device-db", count=2)
        count = await batch_insert_raw(batch.events, pool=pool)
        assert count == 2

        row_count = await pool.fetchval(
            "SELECT COUNT(*) FROM telemetry_raw WHERE device_id = $1",
            "test-device-db",
        )
        assert row_count >= 2
    finally:
        await close_pool()
