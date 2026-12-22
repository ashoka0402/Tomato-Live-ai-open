"""The only way support (LLM or rules) can read order data. Every tool runs with
the caller's permissions, so a model can never fetch someone else's order."""

from datetime import UTC, datetime

from app.context import Context
from app.orders.state_machine import PICKED_UP, READY, TERMINAL
from app.security import Principal
from app.support.facts import classify_order
from app.tracking.events import eta_for

STATUS_MEANING = {
    "PLACED": "placed, waiting for the restaurant to accept",
    "ACCEPTED": "accepted, the restaurant is preparing it",
    "READY": "food is ready at the restaurant, not yet picked up",
    "PICKED_UP": "picked up by the rider, on the way to the customer",
    "DELIVERED": "delivered",
    "CANCELLED": "cancelled",
}

_ORDER_ID_ARG = {
    "type": "object",
    "properties": {"order_id": {"type": "string", "description": "Order id, e.g. ord_..."}},
    "required": ["order_id"],
}

TOOL_SCHEMAS = [
    {"type": "function", "function": {
        "name": "list_my_orders", "description": "The customer's most recent orders, newest first.",
        "parameters": {"type": "object", "properties": {}},
    }},
    {"type": "function", "function": {
        "name": "get_order", "description": "Current status, payment and status timeline of one order.",
        "parameters": _ORDER_ID_ARG,
    }},
    {"type": "function", "function": {
        "name": "get_tracking", "description": "Rider assignment, rider signal and live ETA of one order.",
        "parameters": _ORDER_ID_ARG,
    }},
    {"type": "function", "function": {
        "name": "get_delay_analysis", "description": "Whether the order is late and the classified reason.",
        "parameters": _ORDER_ID_ARG,
    }},
]

NOT_FOUND = {"error": "ORDER_NOT_FOUND"}


def _iso(value):
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z") if value else None


class SupportTools:
    def __init__(self, ctx: Context, user: Principal):
        self.ctx, self.user = ctx, user
        self.calls: list[dict] = []  # audit trail, returned to the caller
        self._order_cache: dict = {}  # one request, one consistent order-row snapshot

    async def _visible(self, order_id: str):
        if order_id in self._order_cache:
            return self._order_cache[order_id]
        order = await self.ctx.db.fetchrow(
            "SELECT o.*, u.name AS restaurant_name FROM orders o JOIN users u ON u.id=o.restaurant_id "
            "WHERE o.id=$1",
            order_id,
        )
        if not order:
            return None
        if self.user.role != "admin" and order["customer_id"] != self.user.id:
            return None
        self._order_cache[order_id] = order
        return order

    async def call(self, name: str, arguments: dict) -> dict:
        self.calls.append({"name": name, "arguments": arguments})
        if name == "list_my_orders":
            return await self.list_my_orders()
        handler = {"get_order": self.get_order, "get_tracking": self.get_tracking,
                   "get_delay_analysis": self.get_delay_analysis}.get(name)
        if not handler:
            return {"error": "UNKNOWN_TOOL"}
        order = await self._visible(str(arguments.get("order_id", "")))
        return await handler(order) if order else NOT_FOUND

    async def list_my_orders(self) -> dict:
        rows = await self.ctx.db.fetch(
            "SELECT o.id, o.status, o.total, o.created_at, u.name AS restaurant FROM orders o "
            "JOIN users u ON u.id=o.restaurant_id WHERE o.customer_id=$1 ORDER BY o.created_at DESC LIMIT 5",
            self.user.id,
        )
        return {"orders": [{"order_id": r["id"], "status": r["status"], "total": float(r["total"]),
                            "restaurant": r["restaurant"], "placed_at": _iso(r["created_at"])} for r in rows]}

    async def get_order(self, order) -> dict:
        timeline = await self.ctx.db.fetch(
            "SELECT status, created_at FROM order_events WHERE order_id=$1 AND type='STATUS' ORDER BY id",
            order["id"],
        )
        return {
            "order_id": order["id"],
            "status": order["status"],
            "status_meaning": STATUS_MEANING[order["status"]],
            "payment_status": order["payment_status"],
            "restaurant": order["restaurant_name"],
            "total": float(order["total"]),
            "placed_at": _iso(order["created_at"]),
            "cancel_reason": order["cancel_reason"],
            "timeline": [{"status": t["status"], "at": _iso(t["created_at"])} for t in timeline],
        }

    async def get_tracking(self, order) -> dict:
        data = {"order_id": order["id"], "status": order["status"], "rider_assigned": bool(order["rider_id"]),
                "rider_online": None, "rider_last_seen_seconds_ago": None, "eta_minutes": None,
                "distance_km": None, "promised_at": _iso(order["promised_at"])}
        if order["rider_id"] and order["status"] in (READY, PICKED_UP):
            loc = await self.ctx.locations.last_location(order["rider_id"])
            if loc:
                data["rider_last_seen_seconds_ago"] = int(datetime.now(UTC).timestamp() - loc["ts"])
                data["rider_online"] = self.ctx.locations.is_fresh(loc["ts"])
        if order["status"] not in TERMINAL:
            eta = await eta_for(self.ctx, order)
            if eta:
                data["eta_minutes"] = max(1, round(eta["seconds"] / 60))
                data["distance_km"] = eta["distance_km"]
        return data

    async def get_delay_analysis(self, order) -> dict:
        return {"order_id": order["id"], "status": order["status"],
                **await classify_order(self.ctx, order)}
