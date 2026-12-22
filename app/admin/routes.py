"""Ops endpoints (admin role)."""

from collections import Counter

from fastapi import APIRouter, Depends, Query

from app.context import Ctx
from app.errors import ERROR_RESPONSES
from app.orders.service import load_order
from app.security import require_roles
from app.support.facts import classify_order

router = APIRouter(prefix="/api/admin", tags=["ops"], responses=ERROR_RESPONSES,
                   dependencies=[Depends(require_roles("admin"))])


@router.get("/delays", summary="Classified delay reasons across active orders")
async def delays(ctx: Ctx, limit: int = Query(200, ge=1, le=1000), late_only: bool = False):
    rows = await ctx.db.fetch(
        "SELECT * FROM orders WHERE status IN ('PLACED','ACCEPTED','READY','PICKED_UP') "
        "ORDER BY promised_at LIMIT $1",
        limit,
    )
    orders = []
    for row in rows:
        result = await classify_order(ctx, row)
        if not late_only or result["is_late"]:
            orders.append({"order_id": row["id"], "status": row["status"], **result})
    return {"counts": Counter(o["code"] for o in orders), "orders": orders}


@router.get("/orders/{order_id}/delay", summary="Delay classification for one order")
async def order_delay(order_id: str, ctx: Ctx):
    order = await load_order(ctx, order_id)
    return {"order_id": order_id, "status": order["status"], **await classify_order(ctx, order)}


@router.get("/stats", summary="Queue, riders and order counts")
async def stats(ctx: Ctx):
    rows = await ctx.db.fetch("SELECT status, count(*) AS n FROM orders GROUP BY status")
    return {
        "orders": {r["status"]: r["n"] for r in rows},
        "online_riders": await ctx.locations.online_count(),
        "waiting_for_rider": await ctx.redis.zcard("dispatch:waiting"),
        "pending_offers": await ctx.db.fetchval("SELECT count(*) FROM offers WHERE status='PENDING'"),
        "queue": await ctx.queue.depth(),
    }


@router.get("/invariants", summary="Proof of dispatch safety: should always report ok=true")
async def invariants(ctx: Ctx):
    over_capacity = await ctx.db.fetch(
        "SELECT r.id, r.capacity, count(o.id) AS carrying FROM riders r JOIN orders o "
        "ON o.rider_id = r.id AND o.status IN ('READY','PICKED_UP') "
        "GROUP BY r.id HAVING count(o.id) > r.capacity"
    )
    multi_accept = await ctx.db.fetch(
        "SELECT order_id FROM offers WHERE status='ACCEPTED' GROUP BY order_id HAVING count(*) > 1"
    )
    load_drift = await ctx.db.fetch(
        "SELECT r.id FROM riders r WHERE r.active_load <> (SELECT count(*) FROM orders o "
        "WHERE o.rider_id=r.id AND o.status IN ('READY','PICKED_UP'))"
    )
    return {
        "ok": not (over_capacity or multi_accept or load_drift),
        "riders_over_capacity": [dict(r) for r in over_capacity],
        "orders_with_multiple_accepts": [r["order_id"] for r in multi_accept],
        "riders_with_load_drift": [r["id"] for r in load_drift],
    }
