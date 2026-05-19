import asyncio
import os
import socket
import time

import redis.asyncio as redis

from common.config import Settings, get_settings
from common.db import (
    batch_insert_raw,
    close_pool,
    create_pool,
    insert_aggregate,
    insert_anomaly,
)
from common.logging import setup_logging
from common.proto_utils import batch_from_proto
from common.schemas import TelemetryEventSchema
from worker.aggregation import WindowAggregator, window_datetimes
from worker.anomaly import alert_detected_at, check_temperature_anomaly
from worker.live import publish_live_update

logger = setup_logging("worker")


class StreamWorker:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.redis: redis.Redis | None = None
        self.pool = None
        self.buffer: list[TelemetryEventSchema] = []
        self.pending_ids: list[bytes] = []
        self.aggregator = WindowAggregator(window_seconds=settings.window_seconds)
        self._last_flush = time.monotonic()
        self._read_count = settings.read_count
        self._backoff_sec = 0.0

    @property
    def consumer_name(self) -> str:
        host = socket.gethostname()
        return f"{host}-{os.getpid()}"

    async def setup(self) -> None:
        self.redis = redis.from_url(self.settings.redis_url, decode_responses=False)
        self.pool = await create_pool(self.settings)
        try:
            await self.redis.xgroup_create(
                self.settings.stream_name,
                self.settings.consumer_group,
                id="0",
                mkstream=True,
            )
            logger.info("Created consumer group %s", self.settings.consumer_group)
        except redis.ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise
            logger.info("Consumer group %s already exists", self.settings.consumer_group)

    async def teardown(self) -> None:
        if self.redis:
            await self.redis.aclose()
        await close_pool()

    async def run(self) -> None:
        await self.setup()
        logger.info("Worker %s started", self.consumer_name)
        try:
            while True:
                await self._check_stream_length()
                if self._backoff_sec > 0:
                    await asyncio.sleep(self._backoff_sec)

                if len(self.buffer) >= self.settings.max_buffer_size:
                    logger.warning(
                        "Buffer at max capacity (%d), applying backpressure",
                        self.settings.max_buffer_size,
                    )
                    await asyncio.sleep(1.0)
                    continue

                messages = await self.redis.xreadgroup(
                    groupname=self.settings.consumer_group,
                    consumername=self.consumer_name,
                    streams={self.settings.stream_name: ">"},
                    count=self._read_count,
                    block=self.settings.read_block_ms,
                )

                if not messages:
                    await self._maybe_flush(force_time=True)
                    continue

                for _stream, entries in messages:
                    for msg_id, fields in entries:
                        payload = fields.get(b"payload")
                        if not payload:
                            await self.redis.xack(
                                self.settings.stream_name,
                                self.settings.consumer_group,
                                msg_id,
                            )
                            continue
                        try:
                            batch = batch_from_proto(payload)
                            self.buffer.extend(batch.events)
                            self.pending_ids.append(msg_id)
                            for event in batch.events:
                                await self._process_event(event)
                        except Exception as exc:
                            logger.error("Failed to process message %s: %s", msg_id, exc)
                            continue

                await self._maybe_flush()

        finally:
            await self._maybe_flush(force=True)
            await self.teardown()

    async def _process_event(self, event: TelemetryEventSchema) -> None:
        metric_updates = self.aggregator.ingest(event)
        for update in metric_updates:
            await self._persist_and_publish_metric(update)

        alert = check_temperature_anomaly(event, self.settings.temp_alert_c)
        if alert:
            await insert_anomaly(
                device_id=alert.device_id,
                metric=alert.metric,
                value=alert.value,
                threshold=alert.threshold,
                detected_at=alert_detected_at(alert),
                pool=self.pool,
            )
            await publish_live_update(self.redis, self.settings, alert)
            logger.info(
                "Anomaly: device=%s temp=%.1f threshold=%.1f",
                alert.device_id,
                alert.value,
                alert.threshold,
            )

    async def _persist_and_publish_metric(self, update) -> None:
        start_dt, end_dt = window_datetimes(update.window_start_ms, update.window_end_ms)
        await insert_aggregate(
            window_start=start_dt,
            window_end=end_dt,
            metric_name=update.metric,
            value=update.value,
            device_id=update.device_id,
            pool=self.pool,
        )
        await publish_live_update(self.redis, self.settings, update)

    async def _maybe_flush(self, force: bool = False, force_time: bool = False) -> None:
        now = time.monotonic()
        should_flush = (
            force
            or len(self.buffer) >= self.settings.batch_size
            or (
                force_time
                and self.buffer
                and (now - self._last_flush) >= self.settings.flush_interval_sec
            )
            or (
                self.buffer
                and (now - self._last_flush) >= self.settings.flush_interval_sec
            )
        )
        if not should_flush or not self.buffer:
            return

        events = self.buffer
        ids = list(self.pending_ids)
        self.buffer = []
        self.pending_ids = []

        try:
            await batch_insert_raw(events, pool=self.pool)
            if ids:
                await self.redis.xack(
                    self.settings.stream_name,
                    self.settings.consumer_group,
                    *ids,
                )
            self._backoff_sec = 0.0
            self._read_count = self.settings.read_count
            self._last_flush = now
            logger.debug("Flushed %d events to database", len(events))
        except Exception as exc:
            logger.error("DB flush failed, applying backpressure: %s", exc)
            self.buffer = events + self.buffer
            self.pending_ids = ids + self.pending_ids
            self._backoff_sec = min(self._backoff_sec * 2 + 0.5, 30.0) if self._backoff_sec else 0.5
            self._read_count = max(10, self._read_count // 2)

    async def _check_stream_length(self) -> None:
        length = await self.redis.xlen(self.settings.stream_name)
        if length > self.settings.stream_length_warn:
            logger.warning(
                "Stream length %d exceeds watermark %d",
                length,
                self.settings.stream_length_warn,
            )


async def run_async() -> None:
    settings = get_settings()
    worker = StreamWorker(settings)
    await worker.run()


def run() -> None:
    asyncio.run(run_async())


if __name__ == "__main__":
    run()
