import asyncio

import pytest
import redis.asyncio as redis

from common.config import get_settings
from common.db import close_pool, create_pool
from common.proto_utils import batch_to_proto, make_sample_batch

pytestmark = pytest.mark.integration


@pytest.mark.asyncio
async def test_worker_consumes_stream_to_db(
    skip_without_redis,
    skip_without_db,
    redis_url: str,
    database_url: str,
    monkeypatch,
):
    monkeypatch.setenv("REDIS_URL", redis_url)
    monkeypatch.setenv("DATABASE_URL", database_url)
    monkeypatch.setenv("BATCH_SIZE", "2")
    monkeypatch.setenv("READ_BLOCK_MS", "500")
    get_settings.cache_clear()

    settings = get_settings()
    stream = f"{settings.stream_name}:test"
    group = f"{settings.consumer_group}:test"
    monkeypatch.setenv("STREAM_NAME", stream)
    monkeypatch.setenv("CONSUMER_GROUP", group)
    get_settings.cache_clear()
    settings = get_settings()

    r = redis.from_url(redis_url, decode_responses=False)
    try:
        try:
            await r.xgroup_create(stream, group, id="0", mkstream=True)
        except redis.ResponseError:
            pass

        batch = make_sample_batch(device_id="worker-int-test", count=2)
        payload = batch_to_proto(batch)
        await r.xadd(stream, {"payload": payload, "event_count": b"2"})

        from worker.main import StreamWorker

        worker = StreamWorker(settings)
        worker.settings.stream_name = stream
        worker.settings.consumer_group = group
        await worker.setup()

        for _ in range(20):
            messages = await worker.redis.xreadgroup(
                groupname=group,
                consumername=worker.consumer_name,
                streams={stream: ">"},
                count=10,
                block=500,
            )
            if messages:
                for _s, entries in messages:
                    for msg_id, fields in entries:
                        from common.proto_utils import batch_from_proto

                        batch_parsed = batch_from_proto(fields[b"payload"])
                        worker.buffer.extend(batch_parsed.events)
                        worker.pending_ids.append(msg_id)
                await worker._maybe_flush(force=True)
                break
            await asyncio.sleep(0.2)

        pool = await create_pool(settings)
        count = await pool.fetchval(
            "SELECT COUNT(*) FROM telemetry_raw WHERE device_id = $1",
            "worker-int-test",
        )
        await worker.teardown()
        assert count >= 2
    finally:
        await r.aclose()
        await close_pool()
