from contextlib import asynccontextmanager

import redis.asyncio as redis
from fastapi import FastAPI, Request, Response, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from google.protobuf.message import DecodeError

from common.config import Settings, get_settings
from common.logging import setup_logging
from common.proto_utils import batch_from_proto
from ingestion.websocket import router as ws_router
from ingestion.websocket import start_pubsub_bridge, stop_pubsub_bridge

logger = setup_logging("ingestion")


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    app.state.settings = settings
    app.state.redis = redis.from_url(settings.redis_url, decode_responses=False)
    await start_pubsub_bridge(app)
    logger.info("Ingestion service started")
    yield
    await stop_pubsub_bridge(app)
    await app.state.redis.aclose()
    logger.info("Ingestion service stopped")


app = FastAPI(title="Telemetry Ingestion API", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.include_router(ws_router)


@app.exception_handler(DecodeError)
async def protobuf_decode_error_handler(_request: Request, _exc: DecodeError):
    return JSONResponse(
        status_code=status.HTTP_400_BAD_REQUEST,
        content={"detail": "Invalid Protobuf payload"},
    )


@app.post("/telemetry", status_code=status.HTTP_202_ACCEPTED)
async def ingest_telemetry(request: Request) -> dict[str, str]:
    body = await request.body()
    batch = batch_from_proto(body)
    settings: Settings = request.app.state.settings
    redis_client: redis.Redis = request.app.state.redis

    await redis_client.xadd(
        settings.stream_name,
        {"payload": body, "event_count": str(len(batch.events))},
    )
    logger.debug("Accepted batch with %d events", len(batch.events))
    return {"status": "accepted", "events": str(len(batch.events))}


@app.get("/health")
async def health(request: Request) -> dict[str, str]:
    redis_client: redis.Redis = request.app.state.redis
    try:
        pong = await redis_client.ping()
        redis_status = "ok" if pong else "error"
    except Exception as exc:
        logger.warning("Redis health check failed: %s", exc)
        redis_status = "error"
        return Response(
            content='{"status":"degraded","redis":"error"}',
            status_code=503,
            media_type="application/json",
        )
    return {"status": "ok", "redis": redis_status}


def run() -> None:
    import uvicorn

    settings = get_settings()
    uvicorn.run(
        "ingestion.main:app",
        host=settings.ingestion_host,
        port=settings.ingestion_port,
        reload=False,
    )


if __name__ == "__main__":
    run()
