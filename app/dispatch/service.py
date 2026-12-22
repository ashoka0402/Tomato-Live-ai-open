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
from datetime import UTC, datetime

from app.context import Context
from app.errors import AppError
from app.geo import haversine_km, travel_seconds
from app.dispatch.policy import insertion
from app.tracking.eta import RouteOrder, plan_route
from app.ids import new_id
from app.orders.state_machine import READY
from app.tracking import events
from app.riders.locations import loc_key

log = logging.getLogger("tomato.dispatch")

WAITING_KEY = "dispatch:waiting"  # READY orders with no free rider, oldest first
MAX_RESERVE_ATTEMPTS = 25
SURGE_MIN_WAITING = 5


@dataclass
class Candidate:
    rider_id: str
    distance_km: float
    batched: bool = False
    estimated_saving_km: float = 0.0
    estimated_existing_delay_s: int = 0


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
    # The common case reads only a small spatial shortlist. Expand if offline
    # or busy riders occupy it; the final radius scan has no arbitrary cutoff.
    for limit in (32, 200, None):
        nearby, more = await ctx.locations.nearby_page(order["pickup_lat"], order["pickup_lng"], radius_km, limit)
        ids = [rider_id for rider_id, _ in nearby if rider_id not in excluded]
        if ids:
            rows = await ctx.db.fetch(
                "SELECT id FROM riders WHERE id = ANY($1::text[]) AND active_load + reserved < capacity", ids
            )
            free = {r["id"] for r in rows}
            result = [Candidate(rider_id, km) for rider_id, km in nearby if rider_id in free]
            if result:
                return result
        if not more:
            break
    return []


async def _prefer_batch(ctx: Context, order, candidates: list[Candidate], surge: bool) -> list[Candidate]:
    """Select a positive-distance-saving insertion subject to pickup/ETA bounds.

    Only the first 12 close riders are evaluated and at most one existing order
    is considered per rider; cost is constant in fleet size. DB constraints still
    decide whether an offer can actually reserve a slot.
    """
    s = ctx.settings
    if not s.batching_enabled or not candidates:
        return candidates
    nearest = candidates[0].distance_km
    shortlist = [c for c in candidates[:12] if c.distance_km <= nearest + s.batch_max_extra_pickup_km]
    ids = [c.rider_id for c in shortlist]
    rows = await ctx.db.fetch(
        "SELECT o.rider_id, o.id, o.status, o.pickup_lat, o.pickup_lng, o.drop_lat, o.drop_lng, o.promised_at "
        "FROM orders o JOIN riders r ON r.id=o.rider_id "
        "WHERE o.rider_id = ANY($1::text[]) AND o.status='READY' AND o.restaurant_id=$2 "
        "AND r.active_load + r.reserved = 1 "
        "UNION ALL SELECT f.rider_id, o.id, o.status, o.pickup_lat, o.pickup_lng, o.drop_lat, o.drop_lng, o.promised_at "
        "FROM offers f JOIN orders o ON o.id=f.order_id JOIN riders r ON r.id=f.rider_id "
        "WHERE f.status='PENDING' AND f.expires_at > clock_timestamp() AND o.status='READY' "
        "AND f.rider_id = ANY($1::text[]) AND o.restaurant_id=$2 AND r.active_load + r.reserved = 1",
        ids, order["restaurant_id"],
    )
    if not rows:
        return candidates
    existing = {row["rider_id"]: row for row in rows}
    compatible = [c for c in shortlist if c.rider_id in existing and haversine_km(
        existing[c.rider_id]["drop_lat"], existing[c.rider_id]["drop_lng"],
        order["drop_lat"], order["drop_lng"]) <= s.batch_drop_radius_km * (1.5 if surge else 1.0)]
    if not compatible:
        return candidates
    pipe = ctx.redis.pipeline(transaction=False)
    for c in compatible:
        pipe.hgetall(loc_key(c.rider_id))
    positions = await pipe.execute()
    model = events.speed_model(ctx)
    new = RouteOrder(order["id"], order["status"], (order["pickup_lat"], order["pickup_lng"]),
                     (order["drop_lat"], order["drop_lng"]))
    solo_eta = plan_route(new.pickup, [new], model)[-1].eta_seconds + travel_seconds(
        nearest, model.speed_kmph, model.road_factor)
    now = datetime.now(UTC)
    new_budget = max(solo_eta, min(solo_eta + s.batch_max_new_delay_seconds,
                                  (order["promised_at"] - now).total_seconds()))
    scored = []
    for c, pos in zip(compatible, positions, strict=True):
        if not pos or not ctx.locations.is_fresh(float(pos["ts"])):
            continue
        row = existing[c.rider_id]
        old = RouteOrder(row["id"], row["status"], (row["pickup_lat"], row["pickup_lng"]),
                         (row["drop_lat"], row["drop_lng"]))
        start = (float(pos["lat"]), float(pos["lng"]))
        before_eta = plan_route(start, [old], model)[-1].eta_seconds
        delay_budget = max(0, min(s.batch_max_existing_delay_seconds,
                                  (row["promised_at"] - now).total_seconds() - before_eta))
        result = insertion(start, old, new, nearest, model,
                           max_existing_delay_s=int(delay_budget), max_new_eta_s=int(new_budget))
        if result:
            c.estimated_saving_km = result.saving_km
            c.estimated_existing_delay_s = result.existing_delay_s
            scored.append((result.saving_km, -result.new_eta_s, c.rider_id, c))
    if scored:
        chosen = max(scored, key=lambda item: item[:3])[3]
        chosen.batched = True
        return [chosen] + [c for c in candidates if c is not chosen]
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
        if await conn.fetchval(
            "SELECT 1 FROM offers WHERE order_id=$1 AND rider_id=$2 AND (status='REJECTED' OR "
            "(status='EXPIRED' AND responded_at > clock_timestamp() - make_interval(secs => $3)))",
            order_id, candidate.rider_id, ctx.settings.expired_offer_cooldown_seconds,
        ):
            return None, True
        # GPS may have gone stale while the candidate list was being evaluated.
        if not await ctx.locations.is_online(candidate.rider_id):
            return None, True
        # Re-checked under the row lock: parallel dispatchers can never over-book a rider.
        reserved = await conn.fetchval(
            "UPDATE riders SET reserved = reserved + 1 "
            "WHERE id=$1 AND active_load + reserved < capacity "
            "AND (NOT $2::boolean OR active_load + reserved=1) RETURNING id",
            candidate.rider_id, candidate.batched,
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
            {"offer_id": offer["id"], "distance_m": offer["distance_m"], "batched": candidate.batched,
             "estimated_saving_km": candidate.estimated_saving_km if candidate.batched else 0,
             "estimated_existing_delay_s": candidate.estimated_existing_delay_s if candidate.batched else 0},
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
        elif not await ctx.locations.is_online(rider_id):
            await _close_offer(conn, offer, "EXPIRED")
            outcome = "offline"
        elif order["status"] != READY or order["rider_id"]:
            await _close_offer(conn, offer, "CANCELLED")
            outcome = "cancelled"
        else:
            await conn.execute(
                "UPDATE riders SET reserved = reserved - 1, active_load = active_load + 1 WHERE id=$1",
                rider_id,
            )
            order = await conn.fetchrow(
                "UPDATE orders SET rider_id=$2, assigned_at=clock_timestamp(), updated_at=clock_timestamp(), version=version+1 "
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
    if outcome == "offline":
        await request_dispatch(ctx, ref["order_id"])
        await kick_waiting(ctx)
        raise AppError(409, "RIDER_OFFLINE", "Send a fresh location ping before accepting an offer")
    if outcome in ("expired_now", "expired"):
        if outcome == "expired_now":
            await request_dispatch(ctx, ref["order_id"])
            await kick_waiting(ctx)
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
    await kick_waiting(ctx)
    return True


async def after_assignment(ctx: Context, order) -> None:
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
