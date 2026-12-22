"""Idempotent processing of verified payment events.

* exact same signed request again          -> 409 REPLAYED_WEBHOOK (replay attack)
* same event id re-sent with a new signature -> 200 {"duplicate": true}, nothing changes
                                               (a provider's normal retry)
Everything happens in one transaction, so a failed attempt can be retried.
"""

from decimal import Decimal

from pydantic import BaseModel, Field

from app.context import Context
from app.errors import AppError
from app.orders.service import add_event
from app.orders.state_machine import CANCELLED
from app.tracking import events


class PaymentData(BaseModel):
    order_id: str = Field(min_length=1, max_length=64)
    amount: Decimal = Field(ge=0, max_digits=12, decimal_places=2)


class PaymentEvent(BaseModel):
    id: str = Field(min_length=1, max_length=200)
    type: str = Field(min_length=1, max_length=100)
    data: PaymentData


async def process_event(ctx: Context, signature: str, event: PaymentEvent, payload: dict) -> dict:
    async with ctx.db.tx() as conn:
        fresh = await conn.fetchval(
            "INSERT INTO webhook_signatures (signature) VALUES ($1) "
            "ON CONFLICT DO NOTHING RETURNING signature",
            signature,
        )
        if not fresh:
            raise AppError(409, "REPLAYED_WEBHOOK", "This signed request was already processed")

        order = await conn.fetchrow("SELECT * FROM orders WHERE id=$1 FOR UPDATE", event.data.order_id)
        if not order:
            raise AppError(404, "ORDER_NOT_FOUND", "Unknown order_id")

        first_time = await conn.fetchval(
            "INSERT INTO payment_events (event_id, order_id, type, amount, payload) "
            "VALUES ($1,$2,$3,$4,$5) ON CONFLICT (event_id) DO NOTHING RETURNING event_id",
            event.id, order["id"], event.type, event.data.amount, payload,
        )
        if not first_time:
            prior = await conn.fetchrow("SELECT order_id, type, amount FROM payment_events WHERE event_id=$1", event.id)
            if (prior["order_id"], prior["type"], prior["amount"]) != (order["id"], event.type, event.data.amount):
                raise AppError(409, "PAYMENT_EVENT_CONFLICT", "Event id already belongs to different payment data")
            return {"received": True, "duplicate": True, "order_id": order["id"],
                    "payment_status": order["payment_status"]}

        new_status = None
        if event.type == "payment.succeeded":
            if event.data.amount != order["total"]:
                raise AppError(422, "AMOUNT_MISMATCH",
                               f"Paid amount does not match the order total {order['total']}")
            if order["payment_status"] in ("PENDING", "FAILED"):
                new_status = "REFUND_REQUIRED" if order["status"] == CANCELLED else "PAID"
        elif event.type == "payment.failed" and order["payment_status"] == "PENDING":
            new_status = "FAILED"

        if new_status:
            order = await conn.fetchrow(
                "UPDATE orders SET payment_status=$2, updated_at=clock_timestamp(), version=version+1, "
                "paid_at = CASE WHEN $2 = 'FAILED' THEN paid_at ELSE clock_timestamp() END "
                "WHERE id=$1 RETURNING *",
                order["id"], new_status,
            )
            await add_event(conn, order["id"], "PAYMENT", order["status"], None,
                            {"payment_status": new_status, "event_id": event.id})

    if new_status:
        await events.publish_order(ctx, order, "payment")
    return {"received": True, "duplicate": False, "order_id": order["id"],
            "payment_status": order["payment_status"]}
