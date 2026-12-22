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
    reservation_drift = await ctx.db.fetch(
        "SELECT r.id FROM riders r WHERE r.reserved <> (SELECT count(*) FROM offers f "
        "WHERE f.rider_id=r.id AND f.status='PENDING')"
    )
    return {
        "ok": not (over_capacity or multi_accept or load_drift or reservation_drift),
        "riders_with_reservation_drift": [dict(r) for r in reservation_drift],
        "riders_over_capacity": [dict(r) for r in over_capacity],
        "orders_with_multiple_accepts": [r["order_id"] for r in multi_accept],
        "riders_with_load_drift": [r["id"] for r in load_drift],
    }


@router.get("/metrics", summary="Measured dispatch latency, SLA and model-estimated batching savings")
async def metrics(ctx: Ctx, minutes: int = Query(60, ge=1, le=1440)):
    row = await ctx.db.fetchrow(
        "SELECT count(*) AS orders, count(assigned_at) AS assigned, "
        "count(*) FILTER (WHERE status='DELIVERED') AS delivered, "
        "count(*) FILTER (WHERE status='DELIVERED' AND delivered_at <= promised_at) AS on_time, "
        "percentile_cont(0.5) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM assigned_at-ready_at)) "
        "FILTER (WHERE assigned_at IS NOT NULL AND ready_at IS NOT NULL) AS p50, "
        "percentile_cont(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM assigned_at-ready_at)) "
        "FILTER (WHERE assigned_at IS NOT NULL AND ready_at IS NOT NULL) AS p95 "
        "FROM orders WHERE created_at >= clock_timestamp() - make_interval(mins => $1)", minutes)
    batch = await ctx.db.fetchrow(
        "SELECT count(*) FILTER (WHERE f.batched) AS batched, "
        "COALESCE(sum((e.data->>'estimated_saving_km')::float) FILTER (WHERE f.batched),0) AS saving "
        "FROM offers f JOIN orders o ON o.id=f.order_id "
        "LEFT JOIN order_events e ON e.order_id=f.order_id AND e.type='OFFER_SENT' "
        "AND e.data->>'offer_id'=f.id "
        "WHERE f.status='ACCEPTED' AND o.created_at >= clock_timestamp() - make_interval(mins => $1)", minutes)
    return {"window_minutes": minutes, "orders": row["orders"], "assigned": row["assigned"],
            "delivered": row["delivered"], "delivered_on_time": row["on_time"],
            "ready_to_assigned_p50_seconds": None if row["p50"] is None else round(float(row["p50"]), 3),
            "ready_to_assigned_p95_seconds": None if row["p95"] is None else round(float(row["p95"]), 3),
            "batched_accepted_offers": batch["batched"], "estimated_avoided_km": round(batch["saving"], 3),
            "savings_note": "Model estimate at offer time, not measured road distance"}
