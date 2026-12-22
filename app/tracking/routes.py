import asyncio
import json

from fastapi import APIRouter, Depends
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

from app.context import Ctx
from app.errors import ERROR_RESPONSES, AppError
from app.orders import service as orders
from app.orders.state_machine import TERMINAL
from app.riders.routes import own_rider
from app.security import Principal, stream_user
from app.tracking import events

router = APIRouter(prefix="/api", tags=["tracking"], responses=ERROR_RESPONSES)

HEARTBEAT_SECONDS = 15


def sse(event: str, data: dict) -> str:
    return f"event: {event}\ndata: {json.dumps(data)}\n\n"


async def _snapshot(ctx, order_id: str) -> dict:
    order = await orders.load_order(ctx, order_id)
    location = None
    if order["rider_id"]:
        loc = await ctx.locations.last_location(order["rider_id"])
        if loc:
            location = {"lat": loc["lat"], "lng": loc["lng"]}
    eta = await events.eta_for(ctx, order)
    return {
        "type": "snapshot", "order_id": order_id, "status": order["status"],
        "payment_status": order["payment_status"], "rider_id": order["rider_id"],
        "rider_location": location, "eta": eta, "eta_seconds": eta["seconds"] if eta else None,
    }


@router.get(
    "/orders/{order_id}/track",
    summary="Live tracking (Server-Sent Events)",
    response_class=StreamingResponse,
    responses={200: {"content": {"text/event-stream": {}}, "description": (
        "Events: snapshot, status, assigned, location (with ETA), dispatch, payment, "
        "rider_offline, end. Auth via Bearer header or ?token=."
    )}},
)
async def track(order_id: str, ctx: Ctx, user: Principal = Depends(stream_user)):
    order = await orders.load_order(ctx, order_id)
    await orders.authorize_view(ctx, order, user)

    async def stream():
        channel = events.channel(order_id)
        queue = await ctx.hub.subscribe(channel)  # subscribe first, then snapshot: nothing is missed
        try:
            yield "retry: 3000\n\n"
            snapshot = await _snapshot(ctx, order_id)
            yield sse("snapshot", snapshot)
            if snapshot["status"] in TERMINAL:
                yield sse("end", {"order_id": order_id, "status": snapshot["status"]})
                return
            while True:
                try:
                    message = await asyncio.wait_for(queue.get(), HEARTBEAT_SECONDS)
                except TimeoutError:
                    yield ": keep-alive\n\n"
                    continue
                if message is None:  # server shutting down
                    return
                yield sse(message["type"], message)
                if message["type"] == "status" and message.get("status") in TERMINAL:
                    yield sse("end", {"order_id": order_id, "status": message["status"]})
                    return
        finally:
            await ctx.hub.unsubscribe(channel, queue)

    return StreamingResponse(
        stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


class StopOut(BaseModel):
    order_id: str
    type: str
    lat: float
    lng: float
    eta_seconds: int


class RouteOut(BaseModel):
    stops: list[StopOut]


@router.get("/riders/{rider_id}/route", response_model=RouteOut, tags=["riders"],
            summary="Planned stops; two batched orders share one route")
async def route(rider_id: str, ctx: Ctx, _: Principal = Depends(own_rider)):
    loc = await ctx.locations.last_location(rider_id)
    if not loc:
        raise AppError(409, "LOCATION_UNKNOWN", "Send a location ping first")
    stops = await events.rider_route(ctx, rider_id, (loc["lat"], loc["lng"]))
    return {"stops": [{"order_id": s.order_id, "type": s.kind, "lat": s.point[0], "lng": s.point[1],
                       "eta_seconds": s.eta_seconds} for s in stops]}
