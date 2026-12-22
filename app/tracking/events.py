"""Publishing tracking events. A small per-order cache in Redis lets a location
ping compute ETAs without touching Postgres."""

import json
from datetime import UTC, datetime

from app.context import Context
from app.riders.locations import loc_key
from app.orders.state_machine import PICKED_UP, READY, TERMINAL
from app.tracking.eta import (
    RouteOrder,
    SpeedModel,
    eta_from_route,
    eta_without_rider,
    plan_route,
)

TRACK_TTL = 86400
FINISHED_TRACK_TTL = 300  # keep Redis small (free tier: 25 MB)

# A committed order version fences late API/worker side effects. Membership,
# state and TTL change together; no stale assignment can re-add a cancelled order.
_CACHE = """
local current = tonumber(redis.call('HGET', KEYS[1], 'version') or '-1')
local incoming = tonumber(ARGV[1])
if incoming < current then return 0 end
local old = redis.call('HGET', KEYS[1], 'rider_id')
local rider, active, oid = ARGV[2], ARGV[3], ARGV[4]
if old and old ~= '' and (old ~= rider or active == '0') then
  redis.call('SREM', 'rider:' .. old .. ':orders', oid)
end
if rider ~= '' then
  if active == '1' then redis.call('SADD', 'rider:' .. rider .. ':orders', oid)
  else redis.call('SREM', 'rider:' .. rider .. ':orders', oid) end
end
redis.call('HSET', KEYS[1], unpack(ARGV, 6))
redis.call('EXPIRE', KEYS[1], tonumber(ARGV[5]))
return 1
"""
_PUBLISH = """
if redis.call('HGET', KEYS[1], 'version') ~= ARGV[1] then return 0 end
return redis.call('PUBLISH', KEYS[2], ARGV[2])
"""

_LOCATION_PUBLISH = """
if redis.call('HGET', KEYS[1], 'version') ~= ARGV[1] then return 0 end
if redis.call('HGET', KEYS[3], 'seq') ~= ARGV[3] then return 0 end
return redis.call('PUBLISH', KEYS[2], ARGV[2])
"""


def channel(order_id: str) -> str:
    return f"events:order:{order_id}"


def track_key(order_id: str) -> str:
    return f"order:{order_id}:track"


def speed_model(ctx: Context) -> SpeedModel:
    s = ctx.settings
    return SpeedModel(s.avg_speed_kmph, s.road_factor, s.prep_minutes)


def _track_fields(o) -> dict:
    return {
        "id": o["id"],
        "version": o["version"],
        "status": o["status"],
        "rider_id": o["rider_id"] or "",
        "pickup_lat": o["pickup_lat"],
        "pickup_lng": o["pickup_lng"],
        "drop_lat": o["drop_lat"],
        "drop_lng": o["drop_lng"],
        "accepted_at": o["accepted_at"].timestamp() if o["accepted_at"] else "",
    }


async def cache_order(ctx: Context, order) -> bool:
    fields = _track_fields(order)
    args = [order["version"], fields["rider_id"],
            int(order["status"] in (READY, PICKED_UP)), order["id"],
            FINISHED_TRACK_TTL if order["status"] in TERMINAL else TRACK_TTL]
    for key, value in fields.items():
        args.extend((key, value))
    return bool(await ctx.redis.register_script(_CACHE)(keys=[track_key(order["id"])], args=args))


async def load_tracks(ctx: Context, order_ids: list[str]) -> list[dict]:
    if not order_ids:
        return []
    pipe = ctx.redis.pipeline(transaction=False)
    for order_id in order_ids:
        pipe.hgetall(track_key(order_id))
    tracks = await pipe.execute()
    missing = [oid for oid, t in zip(order_ids, tracks, strict=True) if not t]
    if missing:  # cache expired or Redis restarted
        rows = await ctx.db.fetch("SELECT * FROM orders WHERE id = ANY($1::text[])", missing)
        for row in rows:
            await cache_order(ctx, row)
        pipe = ctx.redis.pipeline(transaction=False)
        for row in rows:
            pipe.hgetall(track_key(row["id"]))
        tracks = [t for t in tracks if t] + (await pipe.execute() if rows else [])
    return [t for t in tracks if t]


def _route_order(t: dict) -> RouteOrder:
    return RouteOrder(t["id"], t["status"], (float(t["pickup_lat"]), float(t["pickup_lng"])),
                      (float(t["drop_lat"]), float(t["drop_lng"])))


async def rider_route(ctx: Context, rider_id: str, position: tuple[float, float]):
    order_ids = sorted(await ctx.redis.smembers(f"rider:{rider_id}:orders"))
    tracks = await load_tracks(ctx, order_ids)
    active = [_route_order(t) for t in tracks
              if t["status"] in (READY, PICKED_UP) and t["rider_id"] == rider_id]
    return plan_route(position, active, speed_model(ctx))


async def eta_for(ctx: Context, order) -> dict | None:
    """Current ETA for an order row."""
    if order["rider_id"] and order["status"] in (READY, PICKED_UP):
        loc = await ctx.locations.last_location(order["rider_id"])
        if loc and ctx.locations.is_fresh(loc["ts"]):
            route = await rider_route(ctx, order["rider_id"], (loc["lat"], loc["lng"]))
            eta = eta_from_route(route, order["id"])
            if eta:
                return eta
        else:
            return None  # a stale GPS signal cannot support a live ETA
    return eta_without_rider(
        order["status"],
        (order["pickup_lat"], order["pickup_lng"]),
        (order["drop_lat"], order["drop_lng"]),
        order["accepted_at"].timestamp() if order["accepted_at"] else None,
        speed_model(ctx),
    )


def _message(order_id: str, type_: str, data: dict) -> str:
    return json.dumps({"type": type_, "order_id": order_id,
                       "at": datetime.now(UTC).isoformat().replace("+00:00", "Z"), **data})


async def publish(ctx: Context, order_id: str, type_: str, **data) -> None:
    await ctx.redis.publish(channel(order_id), _message(order_id, type_, data))


async def publish_order(ctx: Context, order, type_: str = "status") -> None:
    """Status/assignment event, carrying the rider position and a fresh ETA."""
    if not await cache_order(ctx, order):
        return  # a newer committed state already reached Redis
    rider_location = None
    rider_online = None
    location_seq = None
    if order["rider_id"]:
        loc = await ctx.locations.last_location(order["rider_id"])
        rider_online = bool(loc and ctx.locations.is_fresh(loc["ts"]))
        if loc:
            location_seq = loc["seq"]
            rider_location = {"lat": loc["lat"], "lng": loc["lng"]}
    eta = await eta_for(ctx, order)
    payload = _message(order["id"], type_, {
        "version": order["version"], "status": order["status"],
        "payment_status": order["payment_status"], "rider_id": order["rider_id"],
        "rider_location": rider_location, "location_seq": location_seq, "rider_online": rider_online, "eta": eta,
        "eta_seconds": eta["seconds"] if eta else None,
    })
    await ctx.redis.register_script(_PUBLISH)(
        keys=[track_key(order["id"]), channel(order["id"])], args=[order["version"], payload])


async def publish_rider_location(ctx: Context, rider_id: str, lat: float, lng: float,
                                 order_ids: set[str], seq: int) -> int:
    """Fan a ping out to every order the rider carries, each with its own ETA."""
    if not order_ids:
        return 0
    tracks = await load_tracks(ctx, sorted(order_ids))
    active = [t for t in tracks if t["status"] in (READY, PICKED_UP) and t["rider_id"] == rider_id]
    if not active:
        return 0
    route = plan_route((lat, lng), [_route_order(t) for t in active], speed_model(ctx))
    pipe = ctx.redis.pipeline(transaction=False)
    for t in active:
        eta = eta_from_route(route, t["id"])
        payload = _message(t["id"], "location", {
            "version": int(t.get("version", 0)), "location_seq": seq,
            "status": t["status"], "rider_id": rider_id, "lat": lat, "lng": lng,
            "rider_location": {"lat": lat, "lng": lng}, "rider_online": True, "eta": eta,
            "eta_seconds": eta["seconds"] if eta else None,
        })
        pipe.eval(_LOCATION_PUBLISH, 3, track_key(t["id"]), channel(t["id"]), loc_key(rider_id),
                  t.get("version", "0"), payload, seq)
    await pipe.execute()
    return len(active)
