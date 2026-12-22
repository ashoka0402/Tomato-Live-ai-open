"""Publishing tracking events. A small per-order cache in Redis lets a location
ping compute ETAs without touching Postgres."""

import json
from datetime import UTC, datetime

from app.context import Context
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
        "status": o["status"],
        "rider_id": o["rider_id"] or "",
        "pickup_lat": o["pickup_lat"],
        "pickup_lng": o["pickup_lng"],
        "drop_lat": o["drop_lat"],
        "drop_lng": o["drop_lng"],
        "accepted_at": o["accepted_at"].timestamp() if o["accepted_at"] else "",
    }


async def cache_order(ctx: Context, order) -> None:
    pipe = ctx.redis.pipeline(transaction=False)
    pipe.hset(track_key(order["id"]), mapping=_track_fields(order))
    pipe.expire(track_key(order["id"]), FINISHED_TRACK_TTL if order["status"] in TERMINAL else TRACK_TTL)
    await pipe.execute()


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
        tracks = [t for t in tracks if t] + [{k: str(v) for k, v in _track_fields(r).items()} for r in rows]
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
        if loc:
            route = await rider_route(ctx, order["rider_id"], (loc["lat"], loc["lng"]))
            eta = eta_from_route(route, order["id"])
            if eta:
                return eta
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
    await cache_order(ctx, order)
    rider_location = None
    if order["rider_id"]:
        loc = await ctx.locations.last_location(order["rider_id"])
        if loc:
            rider_location = {"lat": loc["lat"], "lng": loc["lng"]}
    eta = await eta_for(ctx, order)
    await publish(ctx, order["id"], type_, status=order["status"], rider_id=order["rider_id"],
                  rider_location=rider_location, eta=eta, eta_seconds=eta["seconds"] if eta else None)


async def publish_rider_location(ctx: Context, rider_id: str, lat: float, lng: float,
                                 order_ids: set[str]) -> int:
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
        pipe.publish(channel(t["id"]), _message(t["id"], "location", {
            "status": t["status"], "rider_id": rider_id, "lat": lat, "lng": lng,
            "rider_location": {"lat": lat, "lng": lng}, "eta": eta,
            "eta_seconds": eta["seconds"] if eta else None,
        }))
    await pipe.execute()
    return len(active)
