import json
import redis.asyncio as aioredis
import redis as syncredis
from app.config import settings

_async_redis: aioredis.Redis | None = None
_sync_redis: syncredis.Redis | None = None


def get_sync_redis() -> syncredis.Redis:
    global _sync_redis
    if _sync_redis is None:
        _sync_redis = syncredis.from_url(settings.REDIS_URL, decode_responses=True)
    return _sync_redis


async def get_async_redis() -> aioredis.Redis:
    global _async_redis
    if _async_redis is None:
        _async_redis = aioredis.from_url(settings.REDIS_URL, decode_responses=True)
    return _async_redis


def publish_progress_sync(job_id: str, event: str, progress: int, message: str, stage: str):
    r = get_sync_redis()
    payload = json.dumps({
        "job_id": job_id,
        "event": event,
        "progress": progress,
        "message": message,
        "stage": stage,
    })
    r.publish(f"job_progress:{job_id}", payload)
    # Also store latest status in Redis for polling
    r.setex(f"job_status:{job_id}", 3600, payload)


async def get_job_status_from_cache(job_id: str) -> dict | None:
    r = await get_async_redis()
    raw = await r.get(f"job_status:{job_id}")
    if raw:
        return json.loads(raw)
    return None
