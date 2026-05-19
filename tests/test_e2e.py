"""End-to-end: ingest via API fixture path, process via worker, verify DB."""

import asyncio
import uuid

import pytest
import redis.asyncio as redis

from common.config import get_settings
from common.db import close_pool, create_pool
from common.proto_utils import batch_to_proto, make_sample_batch

pytestmark = pytest.mark.integration


@pytest.mark.asyncio
async def test_full_pipeline_ingest_to_database(
    skip_without_redis,
    skip_without_db,
    redis_url: str,
    database_url: str,
    monkeypatch,
):
    run_id = uuid.uuid4().hex[:8]
    stream = f"telemetry:stream:e2e-{run_id}"
    group = f"telemetry-workers-e2e-{run_id}"
    device_id = f"e2e-device-{run_id}"

    monkeypatch.setenv("REDIS_URL", redis_url)
    monkeypatch.setenv("DATABASE_URL", database_url)
    monkeypatch.setenv("STREAM_NAME", stream)
    monkeypatch.setenv("CONSUMER_GROUP", group)
    monkeypatch.setenv("BATCH_SIZE", "5")
    get_settings.cache_clear()

    settings = get_settings()

    from httpx import ASGITransport, AsyncClient

    from ingestion.main import app, lifespan
    from worker.main import StreamWorker

    batch = make_sample_batch(device_id=device_id, count=5)
    payload = batch_to_proto(batch)

    async with lifespan(app):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.post(
                "/telemetry",
                content=payload,
                headers={"Content-Type": "application/x-protobuf"},
            )
            assert resp.status_code == 202

    worker = StreamWorker(settings)
    await worker.setup()

    processed = False
    for _ in range(30):
        messages = await worker.redis.xreadgroup(
            groupname=group,
            consumername=worker.consumer_name,
            streams={stream: ">"},
            count=10,
            block=500,
        )
        if messages:
            from common.proto_utils import batch_from_proto

            for _s, entries in messages:
                for msg_id, fields in entries:
                    parsed = batch_from_proto(fields[b"payload"])
                    worker.buffer.extend(parsed.events)
                    worker.pending_ids.append(msg_id)
            await worker._maybe_flush(force=True)
            processed = True
            break
        await asyncio.sleep(0.1)

    await worker.teardown()

    assert processed, "Worker did not consume stream message"

    pool = await create_pool(settings)
    try:
        count = await pool.fetchval(
            "SELECT COUNT(*) FROM telemetry_raw WHERE device_id = $1",
            device_id,
        )
        assert count == 5
    finally:
        await close_pool()

    r = redis.from_url(redis_url, decode_responses=False)
    try:
        await r.delete(stream)
    finally:
        await r.aclose()
