from fastapi import APIRouter, Depends
from pydantic import AliasChoices, BaseModel, Field

from app.context import Ctx
from app.dispatch.service import kick_waiting
from app.errors import ERROR_RESPONSES, AppError
from app.ratelimit import PINGS, rate_limit
from app.security import Principal, require_roles
from app.tracking.events import publish_rider_location

router = APIRouter(prefix="/api/riders", tags=["riders"], responses=ERROR_RESPONSES)

rider_or_admin = require_roles("rider", "admin")


async def own_rider(rider_id: str, user: Principal = Depends(rider_or_admin)) -> Principal:
    if user.role == "rider" and user.id != rider_id:
        raise AppError(403, "FORBIDDEN", "Riders can only act for themselves")
    return user


class PingIn(BaseModel):
    lat: float = Field(ge=-85, le=85, validation_alias=AliasChoices("lat", "latitude"))
    lng: float = Field(ge=-180, le=180, validation_alias=AliasChoices("lng", "lon", "longitude"))
    speed_kmph: float | None = Field(None, ge=0, le=200)


class PingOut(BaseModel):
    ok: bool = True
    online: bool = True


@router.post("/{rider_id}/location", response_model=PingOut, summary="GPS ping (send every 5 s)",
             dependencies=[rate_limit(PINGS)])
async def ping(rider_id: str, body: PingIn, ctx: Ctx, _: Principal = Depends(own_rider)):
    came_online, orders, seq = await ctx.locations.record_ping(rider_id, body.lat, body.lng, body.speed_kmph)
    await publish_rider_location(ctx, rider_id, body.lat, body.lng, orders, seq)
    if came_online:
        await kick_waiting(ctx)
    return PingOut()


class RiderOut(BaseModel):
    id: str
    capacity: int
    active_load: int
    pending_offers: int
    online: bool
    location: dict | None
    active_orders: list[str]


@router.get("/{rider_id}", response_model=RiderOut, summary="Rider status, load and last location")
async def rider_status(rider_id: str, ctx: Ctx, _: Principal = Depends(own_rider)):
    row = await ctx.db.fetchrow("SELECT capacity, active_load, reserved FROM riders WHERE id=$1", rider_id)
    if not row:
        raise AppError(404, "RIDER_NOT_FOUND", "Rider not found")
    orders = await ctx.db.fetch(
        "SELECT id FROM orders WHERE rider_id=$1 AND status IN ('READY','PICKED_UP') ORDER BY assigned_at",
        rider_id,
    )
    loc = await ctx.locations.last_location(rider_id)
    return RiderOut(
        id=rider_id,
        capacity=row["capacity"],
        active_load=row["active_load"],
        pending_offers=row["reserved"],
        online=await ctx.locations.is_online(rider_id),
        location=loc,
        active_orders=[o["id"] for o in orders],
    )
