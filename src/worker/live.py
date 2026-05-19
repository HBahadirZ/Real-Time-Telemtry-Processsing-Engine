import json

import redis.asyncio as redis

from common.config import Settings
from common.schemas import LiveAlertUpdate, LiveMetricUpdate


async def publish_live_update(
    client: redis.Redis,
    settings: Settings,
    update: LiveMetricUpdate | LiveAlertUpdate,
) -> None:
    await client.publish(settings.live_channel, json.dumps(update.model_dump()))
