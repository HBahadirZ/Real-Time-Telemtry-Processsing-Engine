import argparse
import asyncio
import random
from datetime import UTC, datetime

import aiohttp

from common.logging import setup_logging
from common.proto_utils import batch_to_proto
from common.schemas import TelemetryBatchSchema, TelemetryEventSchema

logger = setup_logging("generator")


def _build_batch(device_id: str, batch_size: int) -> TelemetryBatchSchema:
    now_ms = int(datetime.now(tz=UTC).timestamp() * 1000)
    events = [
        TelemetryEventSchema(
            device_id=device_id,
            timestamp_ms=now_ms,
            temperature=random.uniform(18.0, 95.0),
            vibration_amplitude=random.uniform(0.0, 10.0),
            status_code=random.choice([200, 200, 200, 503]),
        )
        for _ in range(batch_size)
    ]
    return TelemetryBatchSchema(events=events)


async def _device_loop(
    session: aiohttp.ClientSession,
    api_url: str,
    device_id: str,
    rate: float,
    batch_size: int,
    semaphore: asyncio.Semaphore,
) -> None:
    interval = 1.0 / rate if rate > 0 else 1.0
    headers = {"Content-Type": "application/x-protobuf"}
    while True:
        batch = _build_batch(device_id, batch_size)
        payload = batch_to_proto(batch)
        async with semaphore:
            try:
                async with session.post(api_url, data=payload, headers=headers) as resp:
                    if resp.status != 202:
                        text = await resp.text()
                        logger.warning("Device %s got %s: %s", device_id, resp.status, text)
            except aiohttp.ClientError as exc:
                logger.warning("Device %s request failed: %s", device_id, exc)
        await asyncio.sleep(interval)


async def _stats_reporter(counters: dict[str, int], interval: float = 5.0) -> None:
    while True:
        await asyncio.sleep(interval)
        elapsed = interval
        rps = counters.get("requests", 0) / elapsed if elapsed else 0
        logger.info(
            "Stats: requests=%d (%.1f/s) errors=%d",
            counters.get("requests", 0),
            rps,
            counters.get("errors", 0),
        )
        counters["requests"] = 0
        counters["errors"] = 0


async def run_generator(
    devices: int,
    rate: float,
    batch_size: int,
    api_url: str,
    max_inflight: int,
) -> None:
    semaphore = asyncio.Semaphore(max_inflight)
    connector = aiohttp.TCPConnector(limit=max_inflight, limit_per_host=max_inflight)
    timeout = aiohttp.ClientTimeout(total=10)

    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        tasks = [
            asyncio.create_task(
                _device_loop(
                    session,
                    api_url,
                    f"device-{i:05d}",
                    rate,
                    batch_size,
                    semaphore,
                )
            )
            for i in range(devices)
        ]
        logger.info(
            "Started %d devices at %.2f req/s each, batch_size=%d, url=%s",
            devices,
            rate,
            batch_size,
            api_url,
        )
        try:
            await asyncio.gather(*tasks)
        except asyncio.CancelledError:
            for t in tasks:
                t.cancel()


def main() -> None:
    parser = argparse.ArgumentParser(description="Telemetry mock data generator")
    parser.add_argument("--devices", type=int, default=100, help="Number of simulated devices")
    parser.add_argument("--rate", type=float, default=1.0, help="Requests per second per device")
    parser.add_argument("--batch-size", type=int, default=1, help="Events per request")
    parser.add_argument(
        "--api-url",
        type=str,
        default="http://localhost:8000/telemetry",
        help="Ingestion API URL",
    )
    parser.add_argument(
        "--max-inflight",
        type=int,
        default=500,
        help="Max concurrent HTTP requests",
    )
    parser.add_argument(
        "--duration",
        type=int,
        default=0,
        help="Run duration in seconds (0=forever)",
    )
    args = parser.parse_args()

    async def _run() -> None:
        if args.duration > 0:
            task = asyncio.create_task(
                run_generator(
                    args.devices,
                    args.rate,
                    args.batch_size,
                    args.api_url,
                    args.max_inflight,
                )
            )
            try:
                await asyncio.wait_for(task, timeout=args.duration)
            except TimeoutError:
                task.cancel()
                logger.info("Generator stopped after %ds", args.duration)
        else:
            await run_generator(
                args.devices,
                args.rate,
                args.batch_size,
                args.api_url,
                args.max_inflight,
            )

    try:
        asyncio.run(_run())
    except KeyboardInterrupt:
        logger.info("Generator interrupted")


if __name__ == "__main__":
    main()
