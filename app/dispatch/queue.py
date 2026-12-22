"""A small job queue on Redis Streams (at-least-once) plus a ZSET for delayed jobs.

Handlers are idempotent because Postgres is the source of truth: a job that runs
twice, late, or after a restart re-reads state under a lock and does nothing wrong.
"""

import json
import os
import socket
import time

import redis.asyncio as redis
from redis.exceptions import ResponseError

from app.ids import new_id

STREAM = "queue:dispatch"
DELAYED = "queue:delayed"
GROUP = "dispatchers"

# Move due delayed jobs onto the stream atomically, so two schedulers never duplicate one.
_PROMOTE = """
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 500)
for _, job in ipairs(due) do
  redis.call('ZREM', KEYS[1], job)
  redis.call('XADD', KEYS[2], 'MAXLEN', '~', 100000, '*', 'job', job)
end
return #due
"""


class JobQueue:
    def __init__(self, client: redis.Redis):
        self.redis = client
        self.consumer = f"{socket.gethostname()}-{os.getpid()}-{new_id('w')[-6:]}"
        self._promote = client.register_script(_PROMOTE)

    @staticmethod
    def _encode(job: dict) -> str:
        return json.dumps(job, sort_keys=True, separators=(",", ":"))

    async def enqueue(self, job: dict, delay: float = 0) -> None:
        if delay <= 0:
            await self.redis.xadd(STREAM, {"job": self._encode(job)}, maxlen=100_000, approximate=True)
        else:
            # LT keeps the earliest schedule when the same job is already waiting.
            await self.redis.zadd(DELAYED, {self._encode(job): time.time() + delay}, lt=True)

    async def promote_due(self) -> int:
        return await self._promote(keys=[DELAYED, STREAM], args=[time.time()])

    async def ensure_group(self) -> None:
        try:
            await self.redis.xgroup_create(STREAM, GROUP, id="0", mkstream=True)
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def read(self, count: int, block_ms: int = 1000) -> list[tuple[str, dict]]:
        try:
            response = await self.redis.xreadgroup(
                GROUP, self.consumer, {STREAM: ">"}, count=count, block=block_ms
            )
        except ResponseError as exc:
            if "NOGROUP" in str(exc):  # Redis was restarted
                await self.ensure_group()
                return []
            raise
        return [(mid, json.loads(f["job"])) for _, messages in response or [] for mid, f in messages]

    async def reclaim(self, min_idle_ms: int = 30_000) -> list[tuple[str, dict]]:
        """Take over jobs a crashed consumer never acknowledged."""
        result = await self.redis.xautoclaim(
            STREAM, GROUP, self.consumer, min_idle_time=min_idle_ms, start_id="0-0", count=50
        )
        return [(mid, json.loads(f["job"])) for mid, f in result[1] if f]

    async def ack(self, message_id: str) -> None:
        pipe = self.redis.pipeline(transaction=False)
        pipe.xack(STREAM, GROUP, message_id)
        pipe.xdel(STREAM, message_id)
        await pipe.execute()

    async def depth(self) -> dict:
        return {"ready": await self.redis.xlen(STREAM), "delayed": await self.redis.zcard(DELAYED)}
