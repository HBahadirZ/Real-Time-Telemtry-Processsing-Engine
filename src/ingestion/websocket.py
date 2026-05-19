import asyncio
import json

import redis.asyncio as redis
from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from common.logging import setup_logging

logger = setup_logging("ingestion.ws")

router = APIRouter()

_connections: set[WebSocket] = set()
_pubsub_task: asyncio.Task | None = None


async def _broadcast(message: str) -> None:
    dead: list[WebSocket] = []
    for ws in list(_connections):
        try:
            await ws.send_text(message)
        except Exception:
            dead.append(ws)
    for ws in dead:
        _connections.discard(ws)


async def _pubsub_listener(app) -> None:
    settings = app.state.settings
    client = redis.from_url(settings.redis_url, decode_responses=True)
    pubsub = client.pubsub()
    await pubsub.subscribe(settings.live_channel)
    logger.info("Subscribed to %s", settings.live_channel)
    try:
        async for message in pubsub.listen():
            if message["type"] != "message":
                continue
            data = message["data"]
            if isinstance(data, dict):
                data = json.dumps(data)
            await _broadcast(data)
    except asyncio.CancelledError:
        pass
    finally:
        await pubsub.unsubscribe(settings.live_channel)
        await pubsub.aclose()
        await client.aclose()


async def start_pubsub_bridge(app) -> None:
    global _pubsub_task
    if _pubsub_task is None or _pubsub_task.done():
        _pubsub_task = asyncio.create_task(_pubsub_listener(app))


async def stop_pubsub_bridge(app) -> None:
    global _pubsub_task
    if _pubsub_task and not _pubsub_task.done():
        _pubsub_task.cancel()
        try:
            await _pubsub_task
        except asyncio.CancelledError:
            pass
    _pubsub_task = None


@router.websocket("/ws/live")
async def websocket_live(websocket: WebSocket) -> None:
    await websocket.accept()
    _connections.add(websocket)
    logger.info("WebSocket client connected (%d total)", len(_connections))
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        _connections.discard(websocket)
        logger.info("WebSocket client disconnected (%d total)", len(_connections))
