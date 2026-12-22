"""Collects the live facts behind a delay classification."""

from app.context import Context
from app.orders.state_machine import PICKED_UP, READY, TERMINAL
from app.support.delay import Facts, classify
from app.tracking.events import eta_for, rider_route


async def facts_for(ctx: Context, order) -> Facts:
    stats = await ctx.db.fetchrow(
        "SELECT count(*) FILTER (WHERE status IN ('EXPIRED','REJECTED')) AS failed, "
        "count(*) FILTER (WHERE status='PENDING') AS pending FROM offers WHERE order_id=$1",
        order["id"],
    )
    facts = Facts(order=dict(order), failed_offers=stats["failed"], pending_offer=stats["pending"] > 0)
    if order["status"] not in TERMINAL:
        facts.eta = await eta_for(ctx, order)
    if order["rider_id"] and order["status"] in (READY, PICKED_UP):
        facts.rider_online = await ctx.locations.is_online(order["rider_id"])
        loc = await ctx.locations.last_location(order["rider_id"])
        if loc:
            route = await rider_route(ctx, order["rider_id"], (loc["lat"], loc["lng"]))
            ahead = []
            for stop in route:
                if stop.order_id == order["id"] and stop.kind == "drop":
                    break
                if stop.kind == "drop":
                    ahead.append(stop)
            facts.stops_before_drop = len(ahead)
    return facts


async def classify_order(ctx: Context, order) -> dict:
    return classify(await facts_for(ctx, order), ctx.settings.prep_minutes)
