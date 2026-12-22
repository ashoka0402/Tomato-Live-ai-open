from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel

from app.context import Ctx
from app.dispatch import service
from app.errors import ERROR_RESPONSES
from app.orders.schemas import OrderOut
from app.orders.service import serialize_order
from app.riders.routes import own_rider
from app.security import Principal, current_user
from app.tracking.events import eta_for

router = APIRouter(prefix="/api", tags=["dispatch"], responses=ERROR_RESPONSES)


class OfferRef(BaseModel):
    offer_id: str
    order_id: str


class OffersOut(BaseModel):
    offers: list[OfferRef]


class AcceptOut(BaseModel):
    accepted: bool
    already_accepted: bool
    offer_id: str
    order_id: str
    order: OrderOut


class SurgeOut(BaseModel):
    level: str
    waiting_orders: int
    free_riders_nearby: int
    dispatch_radius_km: float


@router.get("/riders/{rider_id}/offers", response_model=OffersOut, summary="Open offers for a rider")
async def list_offers(rider_id: str, ctx: Ctx, _: Principal = Depends(own_rider)):
    return {"offers": await service.pending_offers(ctx, rider_id)}


@router.post("/riders/{rider_id}/offers/{offer_id}/accept", response_model=AcceptOut,
             summary="Accept within 30 s; a late accept gets 409 OFFER_EXPIRED")
async def accept(rider_id: str, offer_id: str, ctx: Ctx, _: Principal = Depends(own_rider)):
    order, already = await service.accept_offer(ctx, rider_id, offer_id)
    return {"accepted": True, "already_accepted": already, "offer_id": offer_id,
            "order_id": order["id"], "order": serialize_order(order, await eta_for(ctx, order))}


@router.post("/riders/{rider_id}/offers/{offer_id}/reject", summary="Decline; the next rider is tried")
async def reject(rider_id: str, offer_id: str, ctx: Ctx, _: Principal = Depends(own_rider)):
    await service.reject_offer(ctx, rider_id, offer_id)
    return {"rejected": True, "offer_id": offer_id}


@router.get("/surge", response_model=SurgeOut, summary="Demand vs free riders around a point")
async def surge(ctx: Ctx, lat: float = Query(ge=-85, le=85), lng: float = Query(ge=-180, le=180),
                _: Principal = Depends(current_user)):
    return await service.surge_snapshot(ctx, lat, lng)
