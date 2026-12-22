"""Rider location store on Redis.

Keys:
  riders:geo            GEO set of online riders (nearest-rider queries)
  riders:seen           ZSET rider -> last ping time (offline detection)
  rider:{id}:loc        HASH last known position (kept 24 h, for tracking/ETA)
  rider:{id}:orders     SET of orders the rider is currently carrying

A ping is a single pipelined round trip and never touches Postgres.
"""

import time

import redis.asyncio as redis

GEO_KEY = "riders:geo"
SEEN_KEY = "riders:seen"

# Atomic, so a rider who pings while we prune is never removed by mistake.
_PRUNE = """
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', '(' .. ARGV[1], 'LIMIT', 0, 1000)
for _, id in ipairs(ids) do
  redis.call('ZREM', KEYS[1], id)
  redis.call('ZREM', KEYS[2], id)
end
return ids
"""


def loc_key(rider_id: str) -> str:
    return f"rider:{rider_id}:loc"


def orders_key(rider_id: str) -> str:
    return f"rider:{rider_id}:orders"


class LocationStore:
    def __init__(self, client: redis.Redis, offline_after_seconds: float):
        self.redis = client
        self.offline_after = offline_after_seconds
        self._prune = client.register_script(_PRUNE)

    async def record_ping(self, rider_id: str, lat: float, lng: float,
                          speed_kmph: float | None = None) -> tuple[bool, set[str]]:
        """Store a ping. Returns (rider_just_came_online, orders_being_carried)."""
        now = time.time()
        pipe = self.redis.pipeline(transaction=False)
        pipe.geoadd(GEO_KEY, (lng, lat, rider_id))
        pipe.zadd(SEEN_KEY, {rider_id: now})
        pipe.hset(loc_key(rider_id), mapping={"lat": lat, "lng": lng, "ts": now,
                                              "speed": speed_kmph if speed_kmph is not None else ""})
        pipe.expire(loc_key(rider_id), 86400)
        pipe.smembers(orders_key(rider_id))
        _, added, _, _, orders = await pipe.execute()
        return added == 1, set(orders)

    async def nearby(self, lat: float, lng: float, radius_km: float,
                     limit: int = 200) -> list[tuple[str, float]]:
        """Online riders within the radius, nearest first, as (rider_id, km)."""
        hits = await self.redis.geosearch(
            GEO_KEY, longitude=lng, latitude=lat, radius=radius_km, unit="km",
            sort="ASC", count=limit, withdist=True,
        )
        if not hits:
            return []
        seen = await self.redis.zmscore(SEEN_KEY, [h[0] for h in hits])
        cutoff = time.time() - self.offline_after
        return [(m, float(d)) for (m, d), s in zip(hits, seen, strict=True) if s is not None and s >= cutoff]

    async def last_location(self, rider_id: str) -> dict | None:
        data = await self.redis.hgetall(loc_key(rider_id))
        if not data:
            return None
        return {"lat": float(data["lat"]), "lng": float(data["lng"]), "ts": float(data["ts"])}

    def is_fresh(self, ts: float | None) -> bool:
        return ts is not None and ts >= time.time() - self.offline_after

    async def is_online(self, rider_id: str) -> bool:
        return self.is_fresh(await self.redis.zscore(SEEN_KEY, rider_id))

    async def online_count(self) -> int:
        return await self.redis.zcount(SEEN_KEY, time.time() - self.offline_after, "+inf")

    async def prune_offline(self) -> list[str]:
        return await self._prune(keys=[SEEN_KEY, GEO_KEY], args=[time.time() - self.offline_after])

    async def add_order(self, rider_id: str, order_id: str) -> None:
        await self.redis.sadd(orders_key(rider_id), order_id)

    async def remove_order(self, rider_id: str, order_id: str) -> None:
        await self.redis.srem(orders_key(rider_id), order_id)
