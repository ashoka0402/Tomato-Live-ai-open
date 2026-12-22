"""Order creation (idempotent) and status transitions.

Every transition runs in one transaction that first locks the order row, so two
requests can never both act on the same previous state. Side effects (queue,
pub/sub, cache) happen only after commit.
"""

import hashlib
import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from app.context import Context
from app.errors import AppError
from app.geo import haversine_km, travel_seconds
from app.ids import new_id
from app.orders import side_effects
from app.orders.schemas import CreateOrderIn
from app.orders.state_machine import (
    ACCEPTED,
    CANCELLED,
    DELIVERED,
    PICKED_UP,
    PLACED,
    READY,
    check_transition,
)
from app.security import Principal

DEFAULT_ITEM_PRICE = Decimal(100)

_TIMESTAMP_COLUMN = {
    ACCEPTED: "accepted_at",
    READY: "ready_at",
    PICKED_UP: "picked_up_at",
    DELIVERED: "delivered_at",
    CANCELLED: "cancelled_at",
}


async def add_event(conn, order_id: str, type_: str, status: str | None = None,
                    actor_id: str | None = None, data: dict | None = None) -> None:
    await conn.execute(
        "INSERT INTO order_events (order_id, type, status, actor_id, data) VALUES ($1,$2,$3,$4,$5)",
        order_id, type_, status, actor_id, data,
    )


def _money(value: Decimal) -> int | float:
    return int(value) if value == value.to_integral_value() else float(value)


def _iso(value: datetime | None) -> str | None:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z") if value else None


def serialize_order(o, eta: dict | None = None) -> dict:
    return {
        "id": o["id"],
        "status": o["status"],
        "total": _money(o["total"]),
        "customer_id": o["customer_id"],
        "restaurant_id": o["restaurant_id"],
        "rider_id": o["rider_id"],
        "items": o["items"],
        "pickup": {"lat": o["pickup_lat"], "lng": o["pickup_lng"]},
        "delivery_location": {"lat": o["drop_lat"], "lng": o["drop_lng"]},
        "notes": o["notes"],
        "payment_status": o["payment_status"],
        "cancel_reason": o["cancel_reason"],
        "promised_at": _iso(o["promised_at"]),
        **{
            key: _iso(o[key])
            for key in ("created_at", "paid_at", "accepted_at", "ready_at", "assigned_at",
                        "picked_up_at", "delivered_at", "cancelled_at")
        },
        "eta": eta,
    }


def _request_hash(body: CreateOrderIn) -> str:
    canonical = json.dumps(body.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


async def create_order(ctx: Context, customer_id: str, key: str, body: CreateOrderIn):
    """Returns (order_row, replayed). Concurrent retries with one key create one order:
    the unique (customer_id, key) insert makes the second request wait for the first."""
    request_hash = _request_hash(body)
    order_id = new_id("ord")
    s = ctx.settings

    async with ctx.db.tx() as conn:
        claimed = await conn.fetchval(
            "INSERT INTO idempotency_keys (customer_id, key, request_hash, order_id) "
            "VALUES ($1,$2,$3,$4) ON CONFLICT (customer_id, key) DO NOTHING RETURNING order_id",
            customer_id, key, request_hash, order_id,
        )
        if claimed is None:
            existing = await conn.fetchrow(
                "SELECT request_hash, order_id FROM idempotency_keys WHERE customer_id=$1 AND key=$2",
                customer_id, key,
            )
            if existing["request_hash"] != request_hash:
                raise AppError(422, "IDEMPOTENCY_KEY_REUSED",
                               "This Idempotency-Key was already used with a different request body")
            return await conn.fetchrow("SELECT * FROM orders WHERE id=$1", existing["order_id"]), True

        restaurant = await conn.fetchrow(
            "SELECT lat, lng FROM users WHERE id=$1 AND role='restaurant'", body.restaurant_id
        )
        if not restaurant or restaurant["lat"] is None:
            raise AppError(422, "RESTAURANT_NOT_FOUND", "Unknown restaurant_id")
        customer = await conn.fetchrow("SELECT lat, lng FROM users WHERE id=$1", customer_id)
        if not customer:
            raise AppError(401, "UNAUTHORIZED", "Account no longer exists")
        if body.delivery_location:
            drop_lat, drop_lng = body.delivery_location.lat, body.delivery_location.lng
        elif customer["lat"] is not None:
            drop_lat, drop_lng = customer["lat"], customer["lng"]
        else:
            raise AppError(422, "DELIVERY_LOCATION_REQUIRED", "Send delivery_location {lat, lng}")

        lines = body.items or []
        items = [{"name": i.name or i.item_id, "item_id": i.item_id, "quantity": i.quantity,
                  "price": None if i.price is None else _money(i.price)} for i in lines]
        if body.total is not None and all(i.price is None for i in lines):
            total = body.total
        else:  # there is no menu service, so an unpriced item costs the flat default
            total = sum(((i.price or DEFAULT_ITEM_PRICE) * i.quantity for i in lines), Decimal(0))

        trip_km = haversine_km(restaurant["lat"], restaurant["lng"], drop_lat, drop_lng)
        # Promise = prep + 8 min to find a rider and reach the kitchen + the ride + 5 min slack.
        promised = datetime.now(UTC) + timedelta(
            minutes=s.prep_minutes + 13,
            seconds=travel_seconds(trip_km, s.avg_speed_kmph, s.road_factor),
        )
        order = await conn.fetchrow(
            "INSERT INTO orders (id, customer_id, restaurant_id, items, total, pickup_lat, pickup_lng,"
            " drop_lat, drop_lng, notes, promised_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)"
            " RETURNING *",
            order_id, customer_id, body.restaurant_id, items, total.quantize(Decimal("0.01")),
            restaurant["lat"], restaurant["lng"], drop_lat, drop_lng, body.notes, promised,
        )
        await add_event(conn, order_id, "STATUS", PLACED, customer_id)

    await side_effects.after_order_change(ctx, order)
    return order, False


async def load_order(ctx: Context, order_id: str):
    order = await ctx.db.fetchrow("SELECT * FROM orders WHERE id=$1", order_id)
    if not order:
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found")
    return order


async def authorize_view(ctx: Context, order, user: Principal) -> None:
    if user.role == "admin":
        return
    if user.role == "customer" and order["customer_id"] == user.id:
        return
    if user.role == "restaurant" and order["restaurant_id"] == user.id:
        return
    if user.role == "rider":
        if order["rider_id"] == user.id:
            return
        offered = await ctx.db.fetchval(
            "SELECT 1 FROM offers WHERE order_id=$1 AND rider_id=$2 AND status='PENDING' AND expires_at > clock_timestamp()",
            order["id"], user.id,
        )
        if offered:
            return
    raise AppError(403, "FORBIDDEN", "You do not have access to this order")


def _authorize_action(order, actor: Principal) -> None:
    owner = {
        "customer": order["customer_id"],
        "restaurant": order["restaurant_id"],
        "rider": order["rider_id"],
    }
    if actor.role != "admin" and owner.get(actor.role) != actor.id:
        raise AppError(403, "FORBIDDEN", "This order is not yours to change")


async def change_status(ctx: Context, order_id: str, target: str, actor: Principal,
                        reason: str | None = None):
    async with ctx.db.tx() as conn:
        order = await conn.fetchrow("SELECT * FROM orders WHERE id=$1 FOR UPDATE", order_id)
        if not order:
            raise AppError(404, "ORDER_NOT_FOUND", "Order not found")
        _authorize_action(order, actor)
        current = order["status"]
        check_transition(current, target, actor.role)

        if target == ACCEPTED and order["payment_status"] != "PAID":
            raise AppError(409, "PAYMENT_NOT_CONFIRMED", "Payment has not been confirmed for this order")
        if target == PICKED_UP and order["rider_id"] is None:
            raise AppError(409, "NO_RIDER_ASSIGNED", "No rider has accepted this order yet")

        released_offers: list[str] = []
        if target == CANCELLED:
            rows = await conn.fetch(
                "UPDATE offers SET status='CANCELLED', responded_at=clock_timestamp() "
                "WHERE order_id=$1 AND status='PENDING' RETURNING rider_id",
                order_id,
            )
            released_offers = [r["rider_id"] for r in rows]
            for rider_id in released_offers:
                await conn.execute("UPDATE riders SET reserved = reserved - 1 WHERE id=$1", rider_id)
        # Delivering or cancelling an assigned order frees the rider's slot.
        if target in (DELIVERED, CANCELLED) and order["rider_id"]:
            await conn.execute("UPDATE riders SET active_load = active_load - 1 WHERE id=$1",
                               order["rider_id"])

        updated = await conn.fetchrow(
            f"UPDATE orders SET status=$2, {_TIMESTAMP_COLUMN[target]} = clock_timestamp(), "
            "updated_at = clock_timestamp(), version=version+1, "
            "cancel_reason = CASE WHEN $2 = 'CANCELLED' THEN $3 ELSE cancel_reason END, "
            "cancelled_by = CASE WHEN $2 = 'CANCELLED' THEN $4 ELSE cancelled_by END, "
            "payment_status = CASE WHEN $2 = 'CANCELLED' AND payment_status = 'PAID' "
            "THEN 'REFUND_REQUIRED' ELSE payment_status END "
            "WHERE id=$1 RETURNING *",
            order_id, target, reason, actor.role,
        )
        await add_event(conn, order_id, "STATUS", target, actor.id,
                        {"reason": reason} if reason else None)

    await side_effects.after_order_change(ctx, updated, previous_status=current,
                                          released_offer_riders=released_offers)
    return updated


async def list_orders(ctx: Context, user: Principal, status: str | None, limit: int):
    column = {"customer": "customer_id", "restaurant": "restaurant_id", "rider": "rider_id"}.get(user.role)
    where, args = [], []
    if column:
        args.append(user.id)
        where.append(f"{column} = ${len(args)}")
    if status:
        args.append(status.upper())
        where.append(f"status = ${len(args)}")
    args.append(limit)
    sql = "SELECT * FROM orders " + (f"WHERE {' AND '.join(where)} " if where else "")
    return await ctx.db.fetch(sql + f"ORDER BY created_at DESC LIMIT ${len(args)}", *args)
