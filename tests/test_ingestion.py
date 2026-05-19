import pytest
import redis.asyncio as redis
from httpx import ASGITransport, AsyncClient

from common.config import get_settings
from common.proto_utils import batch_to_proto, make_sample_batch

pytestmark = pytest.mark.integration


@pytest.fixture
async def api_client(skip_without_redis, redis_url: str, monkeypatch):
    monkeypatch.setenv("REDIS_URL", redis_url)
    get_settings.cache_clear()
    from ingestion.main import app

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


@pytest.mark.asyncio
async def test_health(api_client: AsyncClient):
    resp = await api_client.get("/health")
    assert resp.status_code == 200
    assert resp.json()["redis"] == "ok"


@pytest.mark.asyncio
async def test_ingest_returns_202_and_stream_entry(
    api_client: AsyncClient,
    redis_url: str,
):
    settings = get_settings()
    batch = make_sample_batch(device_id="ingest-test", count=2)
    payload = batch_to_proto(batch)

    resp = await api_client.post(
        "/telemetry",
        content=payload,
        headers={"Content-Type": "application/x-protobuf"},
    )
    assert resp.status_code == 202
    assert resp.json()["events"] == "2"

    client = redis.from_url(redis_url, decode_responses=False)
    try:
        entries = await client.xrevrange(settings.stream_name, count=1)
        assert len(entries) >= 1
        _msg_id, fields = entries[0]
        assert fields[b"event_count"] == b"2"
    finally:
        await client.aclose()
