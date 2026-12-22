from dataclasses import dataclass
from typing import TYPE_CHECKING, Annotated

import redis.asyncio as redis
from fastapi import Depends, Request

from app.config import Settings
from app.db import Database

if TYPE_CHECKING:
    from app.dispatch.queue import JobQueue
    from app.riders.locations import LocationStore
    from app.tracking.hub import EventHub


@dataclass
class Context:
    """Everything a service needs; built once at startup and injected into routes."""

    settings: Settings
    db: Database
    redis: redis.Redis
    locations: "LocationStore"
    queue: "JobQueue | None" = None
    hub: "EventHub | None" = None


# async so FastAPI calls it inline instead of hopping through the thread pool
async def get_ctx(request: Request) -> Context:
    return request.app.state.ctx


Ctx = Annotated[Context, Depends(get_ctx)]
