"""Work that happens after an order change has committed."""

from app.context import Context
from app.dispatch import service as dispatch
from app.orders.state_machine import DELIVERED, READY, TERMINAL
from app.tracking import events


async def after_order_change(ctx: Context, order, previous_status: str | None = None,
                             released_offer_riders: list[str] | None = None) -> None:
    status = order["status"]
    await events.publish_order(ctx, order, "status")
    if status == READY and not order["rider_id"]:
        await dispatch.request_dispatch(ctx, order["id"])  # never inside the request
    if status in TERMINAL:
        await ctx.redis.zrem(dispatch.WAITING_KEY, order["id"])
        if order["rider_id"]:
            await ctx.locations.remove_order(order["rider_id"], order["id"])
    if status == DELIVERED or released_offer_riders:
        await dispatch.kick_waiting(ctx)
