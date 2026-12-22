"""Dispatch: offer a READY order to the nearest free rider, and resolve offers.

Safety rules, each enforced in the database, not just in code:
  * one rider per order   -> orders.rider_id is one column, set only while the order row is locked;
                             a unique index allows at most one PENDING and one ACCEPTED offer
  * capacity              -> riders CHECK (active_load + reserved <= capacity); a slot is reserved
                             with a conditional UPDATE when the offer is made
  * late accepts          -> expiry is compared with clock_timestamp() while holding the offer lock

Lock order is always order row first, then rider row, and each transaction touches
at most one of each, so transactions cannot deadlock.
"""

import logging
from dataclasses import dataclass

from app.context import Context
from app.errors import AppError
from app.geo import haversine_km
from app.ids import new_id
from app.orders.state_machine import READY
from app.tracking import events

log = logging.getLogger("tomato.dispatch")

WAITING_KEY = "dispatch:waiting"  # READY orders with no free rider, oldest first
MAX_RESERVE_ATTEMPTS = 25
SURGE_MIN_WAITING = 5


@dataclass
class Candidate:
    rider_id: str
    distance_km: float
    batched: bool = False


def dispatch_job(order_id: str) -> dict:
    return {"type": "dispatch", "order_id": order_id}


def timeout_job(offer_id: str) -> dict:
    return {"type": "offer_timeout", "offer_id": offer_id}


async def request_dispatch(ctx: Context, order_id: str, delay: float = 0) -> None:
    await ctx.queue.enqueue(dispatch_job(order_id), delay)


async def handle_job(ctx: Context, job: dict) -> None:
    if job["type"] == "dispatch":
        await dispatch_order(ctx, job["order_id"])
    elif job["type"] == "offer_timeout":
        await expire_offer(ctx, job["offer_id"])
    else:
        log.warning("unknown job %s", job)


async def kick_waiting(ctx: Context, limit: int = 3) -> None:
    """A slot just freed up: retry the longest-waiting orders right away."""
    for order_id in await ctx.redis.zrange(WAITING_KEY, 0, limit - 1):
        await request_dispatch(ctx, order_id)


# --- choosing a rider ---------------------------------------------------------------


async def _free_riders(ctx: Context, order, radius_km: float, excluded: set[str]) -> list[Candidate]:
    nearby = await ctx.locations.nearby(order["pickup_lat"], order["pickup_lng"], radius_km)
    ids = [rider_id for rider_id, _ in nearby if rider_id not in excluded]
    if not ids:
        return []
    rows = await ctx.db.fetch(
        "SELECT id FROM riders WHERE id = ANY($1::text[]) AND active_load + reserved < capacity", ids
    )
    free = {r["id"] for r in rows}
    return [Candidate(rider_id, km) for rider_id, km in nearby if rider_id in free]


async def _prefer_batch(ctx: Context, order, candidates: list[Candidate], surge: bool) -> list[Candidate]:
    """Bonus: give the order to a rider already collecting from the same kitchen whose
    drop-off is close, if that rider is nearly as close as the nearest one."""
    s = ctx.settings
    if not s.batching_enabled or not candidates:
        return candidates
    ids = [c.rider_id for c in candidates]
    rows = await ctx.db.fetch(
        "SELECT rider_id, drop_lat, drop_lng FROM orders "
        "WHERE rider_id = ANY($1::text[]) AND status = 'READY' AND restaurant_id = $2 "
        "UNION ALL "
        "SELECT f.rider_id, o.drop_lat, o.drop_lng FROM offers f JOIN orders o ON o.id = f.order_id "
        "WHERE f.status = 'PENDING' AND f.rider_id = ANY($1::text[]) AND o.restaurant_id = $2",
        ids, order["restaurant_id"],
    )
    drop_radius = s.batch_drop_radius_km * (1.5 if surge else 1.0)
    compatible = {
        r["rider_id"] for r in rows
        if haversine_km(r["drop_lat"], r["drop_lng"], order["drop_lat"], order["drop_lng"]) <= drop_radius
    }
    nearest = candidates[0].distance_km
    for c in candidates:
        if c.distance_km > nearest + s.batch_max_extra_pickup_km:
            break
        if c.rider_id in compatible:
            c.batched = True
            return [c] + [other for other in candidates if other is not c]
    return candidates


async def find_candidates(ctx: Context, order) -> tuple[list[Candidate], bool]:
    s = ctx.settings
    rows = await ctx.db.fetch(
        "SELECT rider_id FROM offers WHERE order_id=$1 AND (status='REJECTED' OR "
        "(status='EXPIRED' AND responded_at > clock_timestamp() - make_interval(secs => $2)))",
        order["id"], s.expired_offer_cooldown_seconds,
    )
    excluded = {r["rider_id"] for r in rows}  # "moves to the next rider"
    candidates = await _free_riders(ctx, order, s.dispatch_radius_km, excluded)

    # Surge-aware: with a backlog bigger than the local supply, look further afield.
    waiting = await ctx.redis.zcard(WAITING_KEY)
    surge = waiting >= SURGE_MIN_WAITING and waiting > len(candidates)
    if surge and not candidates:
        candidates = await _free_riders(ctx, order, s.surge_radius_km, excluded)
    return await _prefer_batch(ctx, order, candidates, surge), surge


async def _reserve_and_offer(ctx: Context, order_id: str, candidate: Candidate):
    """One transaction: lock the order, reserve a slot on one rider, create the offer.
    Returns (offer | None, keep_trying)."""
    async with ctx.db.tx() as conn:
        order = await conn.fetchrow("SELECT status, rider_id FROM orders WHERE id=$1 FOR UPDATE", order_id)
        if not order or order["status"] != READY or order["rider_id"]:
            return None, False
        if await conn.fetchval("SELECT 1 FROM offers WHERE order_id=$1 AND status='PENDING'", order_id):
            return None, False
        # Re-checked under the row lock: parallel dispatchers can never over-book a rider.
        reserved = await conn.fetchval(
            "UPDATE riders SET reserved = reserved + 1 "
            "WHERE id=$1 AND active_load + reserved < capacity RETURNING id",
            candidate.rider_id,
        )
        if not reserved:
            return None, True
        offer = await conn.fetchrow(
            "INSERT INTO offers (id, order_id, rider_id, distance_m, batched, expires_at) "
            "VALUES ($1,$2,$3,$4,$5, clock_timestamp() + make_interval(secs => $6)) RETURNING *",
            new_id("off"), order_id, candidate.rider_id, int(candidate.distance_km * 1000),
            candidate.batched, ctx.settings.offer_timeout_seconds,
        )
        await conn.execute(
            "INSERT INTO order_events (order_id, type, status, actor_id, data) VALUES ($1,$2,$3,$4,$5)",
            order_id, "OFFER_SENT", READY, candidate.rider_id,
            {"offer_id": offer["id"], "distance_m": offer["distance_m"], "batched": candidate.batched},
        )
    return offer, False


async def dispatch_order(ctx: Context, order_id: str) -> str | None:
    """Queue handler. Safe to run any number of times, concurrently."""
    order = await ctx.db.fetchrow(
        "SELECT o.*, EXISTS(SELECT 1 FROM offers f WHERE f.order_id=o.id AND f.status='PENDING') "
        "AS has_pending FROM orders o WHERE o.id=$1",
        order_id,
    )
    if not order or order["status"] != READY or order["rider_id"]:
        await ctx.redis.zrem(WAITING_KEY, order_id)
        return None
    if order["has_pending"]:
        return None  # its timeout job will move it on

    candidates, _surge = await find_candidates(ctx, order)
    for candidate in candidates[:MAX_RESERVE_ATTEMPTS]:
        offer, keep_trying = await _reserve_and_offer(ctx, order_id, candidate)
        if offer:
            await ctx.redis.zrem(WAITING_KEY, order_id)
            await ctx.queue.enqueue(timeout_job(offer["id"]), delay=ctx.settings.offer_timeout_seconds)
            await events.publish(ctx, order_id, "dispatch", state="offered_to_rider")
            return offer["id"]
        if not keep_trying:
            return None

    ready = order["ready_at"] or order["created_at"]
    if await ctx.redis.zadd(WAITING_KEY, {order_id: ready.timestamp()}, nx=True):
        await events.publish(ctx, order_id, "dispatch", state="searching_for_rider")
    await request_dispatch(ctx, order_id, delay=ctx.settings.dispatch_retry_seconds)
    return None


# --- resolving offers ---------------------------------------------------------------


async def _close_offer(conn, offer, status: str) -> None:
    """Close a PENDING offer and give the rider its reserved slot back."""
    await conn.execute(
        "UPDATE offers SET status=$2, responded_at=clock_timestamp() WHERE id=$1", offer["id"], status
    )
    await conn.execute("UPDATE riders SET reserved = reserved - 1 WHERE id=$1", offer["rider_id"])
    await conn.execute(
        "INSERT INTO order_events (order_id, type, actor_id, data) VALUES ($1,$2,$3,$4)",
        offer["order_id"], f"OFFER_{status}", offer["rider_id"], {"offer_id": offer["id"]},
    )


async def _lock_offer(conn, offer_id: str):
    return await conn.fetchrow(
        "SELECT *, expires_at > clock_timestamp() AS live, "
        "EXTRACT(EPOCH FROM expires_at - clock_timestamp())::float AS remaining "
        "FROM offers WHERE id=$1 FOR UPDATE",
        offer_id,
    )


async def _own_offer(ctx: Context, rider_id: str, offer_id: str):
    offer = await ctx.db.fetchrow("SELECT order_id, rider_id FROM offers WHERE id=$1", offer_id)
    if not offer or offer["rider_id"] != rider_id:
        raise AppError(404, "OFFER_NOT_FOUND", "No such offer for this rider")
    return offer


async def accept_offer(ctx: Context, rider_id: str, offer_id: str):
    """Returns (order, already_accepted). A late or stale accept gets 409."""
    ref = await _own_offer(ctx, rider_id, offer_id)
    async with ctx.db.tx() as conn:
        order = await conn.fetchrow("SELECT * FROM orders WHERE id=$1 FOR UPDATE", ref["order_id"])
        offer = await _lock_offer(conn, offer_id)
        if offer["status"] == "ACCEPTED" and order["rider_id"] == rider_id:
            outcome = "already"  # client retry of a successful accept
        elif offer["status"] == "PENDING" and not offer["live"]:
            await _close_offer(conn, offer, "EXPIRED")  # deadline passed before the worker got to it
            outcome = "expired_now"
        elif offer["status"] != "PENDING":
            outcome = offer["status"].lower()
        elif order["status"] != READY or order["rider_id"]:
            await _close_offer(conn, offer, "CANCELLED")
            outcome = "cancelled"
        else:
            await conn.execute(
                "UPDATE riders SET reserved = reserved - 1, active_load = active_load + 1 WHERE id=$1",
                rider_id,
            )
            order = await conn.fetchrow(
                "UPDATE orders SET rider_id=$2, assigned_at=clock_timestamp(), updated_at=clock_timestamp() "
                "WHERE id=$1 AND rider_id IS NULL RETURNING *",
                ref["order_id"], rider_id,
            )
            await conn.execute(
                "UPDATE offers SET status='ACCEPTED', responded_at=clock_timestamp() WHERE id=$1", offer_id
            )
            await conn.execute(
                "INSERT INTO order_events (order_id, type, status, actor_id, data) VALUES ($1,$2,$3,$4,$5)",
                ref["order_id"], "OFFER_ACCEPTED", READY, rider_id, {"offer_id": offer_id},
            )
            outcome = "accepted"

    if outcome == "accepted":
        await after_assignment(ctx, order)
        return order, False
    if outcome == "already":
        return order, True
    if outcome in ("expired_now", "expired"):
        if outcome == "expired_now":
            await request_dispatch(ctx, ref["order_id"])
        raise AppError(409, "OFFER_EXPIRED",
                       "The offer timed out and the order has moved to the next rider")
    if outcome == "rejected":
        raise AppError(409, "OFFER_ALREADY_REJECTED", "You declined this offer")
    raise AppError(409, "ORDER_NOT_AVAILABLE", "This order is no longer available")


async def reject_offer(ctx: Context, rider_id: str, offer_id: str) -> None:
    ref = await _own_offer(ctx, rider_id, offer_id)
    async with ctx.db.tx() as conn:
        await conn.fetchrow("SELECT id FROM orders WHERE id=$1 FOR UPDATE", ref["order_id"])
        offer = await _lock_offer(conn, offer_id)
        if offer["status"] != "PENDING":
            raise AppError(409, "OFFER_NOT_PENDING", f"Offer is already {offer['status'].lower()}")
        await _close_offer(conn, offer, "REJECTED")
    await request_dispatch(ctx, ref["order_id"])
    await kick_waiting(ctx)


async def expire_offer(ctx: Context, offer_id: str) -> bool:
    ref = await ctx.db.fetchrow("SELECT order_id, status FROM offers WHERE id=$1", offer_id)
    if not ref or ref["status"] != "PENDING":
        return False
    remaining = 0.0
    async with ctx.db.tx() as conn:
        await conn.fetchrow("SELECT id FROM orders WHERE id=$1 FOR UPDATE", ref["order_id"])
        offer = await _lock_offer(conn, offer_id)
        if offer["status"] != "PENDING":
            return False
        if offer["live"]:
            remaining = offer["remaining"]
        else:
            await _close_offer(conn, offer, "EXPIRED")
    if remaining > 0:  # scheduler clock ran slightly ahead of the database clock
        await ctx.queue.enqueue(timeout_job(offer_id), delay=remaining + 0.05)
        return False
    await request_dispatch(ctx, ref["order_id"])
    return True


async def after_assignment(ctx: Context, order) -> None:
    await ctx.locations.add_order(order["rider_id"], order["id"])
    await events.publish_order(ctx, order, "assigned")


async def pending_offers(ctx: Context, rider_id: str) -> list[dict]:
    rows = await ctx.db.fetch(
        "SELECT id, order_id FROM offers WHERE rider_id=$1 AND status='PENDING' "
        "AND expires_at > clock_timestamp() ORDER BY created_at",
        rider_id,
    )
    return [{"offer_id": r["id"], "order_id": r["order_id"]} for r in rows]


async def surge_snapshot(ctx: Context, lat: float, lng: float) -> dict:
    s = ctx.settings
    nearby = await ctx.locations.nearby(lat, lng, s.dispatch_radius_km)
    free = 0
    if nearby:
        free = await ctx.db.fetchval(
            "SELECT count(*) FROM riders WHERE id = ANY($1::text[]) AND active_load + reserved < capacity",
            [r for r, _ in nearby],
        )
    waiting = await ctx.redis.zcard(WAITING_KEY)
    high = waiting >= SURGE_MIN_WAITING and waiting > free
    return {
        "level": "high" if high else "normal",
        "waiting_orders": waiting,
        "free_riders_nearby": free,
        "dispatch_radius_km": s.surge_radius_km if high else s.dispatch_radius_km,
    }
