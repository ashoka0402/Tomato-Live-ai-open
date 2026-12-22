"""Builds the shared context; used by both the API process and the standalone worker."""

from app.config import Settings, get_settings
from app.context import Context
from app.db import Database
from app.dispatch.queue import JobQueue
from app.redis_client import create_redis
from app.riders.locations import LocationStore


async def build_context(settings: Settings | None = None) -> Context:
    s = settings or get_settings()
    db = await Database.connect(s.database_url, s.db_pool_max)
    await db.migrate()
    r = create_redis(s.redis_url, s.redis_max_connections)
    await r.ping()
    return Context(settings=s, db=db, redis=r, locations=LocationStore(r, s.rider_offline_seconds),
                   queue=JobQueue(r))


async def close_context(ctx: Context) -> None:
    await ctx.redis.aclose()
    await ctx.db.close()
