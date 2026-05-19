import pytest
import redis.asyncio as redis
from httpx import ASGITransport, AsyncClient

from common.config import get_settings
from common.proto_utils import batch_to_proto, make_sample_batch

pytestmark = pytest.mark.integration


@pytest.fixture
async def api_client(skip_without_redis, redis_url: str, monkeypatch):
    monkeypatch.setenv("REDIS_URL", redis_url)
    from ingestion.main import app, lifespan

    async with lifespan(app):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            yield client


@pytest.mark.asyncio
async def test_health(api_client: AsyncClient):
    resp = await api_client.get("/health")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ok"
    assert body["redis"] == "ok"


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
        entries = await client.xrevrange(settings.stream_name, count=100)
        counts = [fields.get(b"event_count") for _mid, fields in entries]
        assert b"2" in counts, "Expected batch with 2 events in stream"
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_ingest_invalid_protobuf_returns_error(api_client: AsyncClient):
    resp = await api_client.post(
        "/telemetry",
        content=b"not-valid-protobuf",
        headers={"Content-Type": "application/x-protobuf"},
    )
    assert resp.status_code == 400
    assert "Invalid Protobuf" in resp.json()["detail"]


@pytest.mark.asyncio
async def test_ingest_latency_under_threshold(api_client: AsyncClient):
    import time

    batch = make_sample_batch(device_id="latency-test", count=5)
    payload = batch_to_proto(batch)
    samples: list[float] = []
    for _ in range(10):
        start = time.perf_counter()
        resp = await api_client.post(
            "/telemetry",
            content=payload,
            headers={"Content-Type": "application/x-protobuf"},
        )
        elapsed_ms = (time.perf_counter() - start) * 1000
        assert resp.status_code == 202
        samples.append(elapsed_ms)
    median_ms = sorted(samples)[len(samples) // 2]
    assert median_ms < 500, f"Median ingest latency {median_ms:.1f}ms exceeds 500ms"
