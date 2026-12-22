"""Rider location store on Redis.

Keys:
  riders:geo            GEO set of online riders (nearest-rider queries)
  riders:seen           ZSET rider -> last ping time (offline detection)
  rider:{id}:loc        HASH last known position (kept 24 h, for tracking/ETA)
  rider:{id}:orders     SET of orders the rider is currently carrying

A ping is a single atomic Lua round trip and never touches Postgres.
"""

import time

import redis.asyncio as redis

GEO_KEY = "riders:geo"
SEEN_KEY = "riders:seen"

# Redis owns the timestamp. Updating the geo index, heartbeat and latest
# position is one atomic operation, including against the offline sweeper.
_PING = """
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local previous = redis.call('ZSCORE', KEYS[2], ARGV[1])
redis.call('GEOADD', KEYS[1], ARGV[3], ARGV[2], ARGV[1])
redis.call('ZADD', KEYS[2], now, ARGV[1])
redis.call('HSET', KEYS[3], 'lat', ARGV[2], 'lng', ARGV[3], 'ts', tostring(now), 'speed', ARGV[4])
local prev_seq = tonumber(redis.call('HGET', KEYS[3], 'seq') or '0')
local seq = string.format('%.0f', math.max(prev_seq + 1, tonumber(t[1]) * 1000000 + tonumber(t[2])))
redis.call('HSET', KEYS[3], 'seq', seq)
redis.call('EXPIRE', KEYS[3], 86400)
local orders = redis.call('SMEMBERS', KEYS[4])
local online = (not previous or tonumber(previous) < now - tonumber(ARGV[5])) and 1 or 0
return {online, orders, seq}
"""

# Atomic, so a rider who pings while we prune is never removed by mistake.
_PRUNE = """
local t = redis.call('TIME')
local cutoff = tonumber(t[1]) + tonumber(t[2]) / 1000000 - tonumber(ARGV[1])
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', '(' .. tostring(cutoff), 'LIMIT', 0, 1000)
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
        self._ping = client.register_script(_PING)

    async def record_ping(self, rider_id: str, lat: float, lng: float,
                          speed_kmph: float | None = None) -> tuple[bool, set[str], int]:
        """Store a ping. Returns (came_online, active_orders, ping_sequence)."""
        added, orders, seq = await self._ping(
            keys=[GEO_KEY, SEEN_KEY, loc_key(rider_id), orders_key(rider_id)],
            args=[rider_id, lat, lng, speed_kmph if speed_kmph is not None else "", self.offline_after],
        )
        return bool(added), set(orders), int(seq)

    async def nearby(self, lat: float, lng: float, radius_km: float,
                     limit: int | None = 200) -> list[tuple[str, float]]:
        hits, _ = await self.nearby_page(lat, lng, radius_km, limit)
        return hits

    async def nearby_page(self, lat: float, lng: float, radius_km: float,
                          limit: int | None) -> tuple[list[tuple[str, float]], bool]:
        """Online riders in distance order, plus whether the raw spatial result may be truncated."""
        hits = await self.redis.geosearch(
            GEO_KEY, longitude=lng, latitude=lat, radius=radius_km, unit="km",
            sort="ASC", count=limit, withdist=True,
        )
        if not hits:
            return [], False
        seen = await self.redis.zmscore(SEEN_KEY, [h[0] for h in hits])
        cutoff = time.time() - self.offline_after
        return ([(m, float(d)) for (m, d), s in zip(hits, seen, strict=True) if s is not None and s >= cutoff],
                limit is not None and len(hits) == limit)

    async def last_location(self, rider_id: str) -> dict | None:
        data = await self.redis.hgetall(loc_key(rider_id))
        if not data:
            return None
        return {"lat": float(data["lat"]), "lng": float(data["lng"]), "ts": float(data["ts"]), "seq": int(data.get("seq", 0))}

    def is_fresh(self, ts: float | None) -> bool:
        return ts is not None and ts >= time.time() - self.offline_after

    async def is_online(self, rider_id: str) -> bool:
        return self.is_fresh(await self.redis.zscore(SEEN_KEY, rider_id))

    async def online_count(self) -> int:
        return await self.redis.zcount(SEEN_KEY, time.time() - self.offline_after, "+inf")

    async def prune_offline(self) -> list[str]:
        return await self._prune(keys=[SEEN_KEY, GEO_KEY], args=[self.offline_after])

    async def add_order(self, rider_id: str, order_id: str) -> None:
        await self.redis.sadd(orders_key(rider_id), order_id)

    async def remove_order(self, rider_id: str, order_id: str) -> None:
        await self.redis.srem(orders_key(rider_id), order_id)
