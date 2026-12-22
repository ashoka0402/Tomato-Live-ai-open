from fastapi import APIRouter, Depends, Header, Query, Response

from app.context import Ctx
from app.errors import ERROR_RESPONSES, AppError
from app.orders import service
from app.orders.schemas import CreateOrderIn, OrderListOut, OrderOut, StatusIn
from app.ratelimit import ORDERS, rate_limit
from app.security import Principal, current_user, require_roles
from app.tracking.events import eta_for

router = APIRouter(prefix="/api/orders", tags=["orders"], responses=ERROR_RESPONSES)


@router.post("", response_model=OrderOut, status_code=201, summary="Place an order (idempotent)",
             dependencies=[rate_limit(ORDERS)])
async def create_order(
    body: CreateOrderIn,
    response: Response,
    ctx: Ctx,
    user: Principal = Depends(require_roles("customer")),
    idempotency_key: str | None = Header(None, alias="Idempotency-Key", description="Required"),
):
    if not idempotency_key or len(idempotency_key) > 255:
        raise AppError(400, "IDEMPOTENCY_KEY_REQUIRED", "Send an Idempotency-Key header (1-255 chars)")
    order, replayed = await service.create_order(ctx, user.id, idempotency_key, body)
    if replayed:
        response.headers["Idempotent-Replayed"] = "true"
    return service.serialize_order(order, await eta_for(ctx, order))


@router.get("", response_model=OrderListOut, summary="My orders (admins see all)")
async def list_orders(
    ctx: Ctx,
    user: Principal = Depends(current_user),
    status: str | None = Query(None),
    limit: int = Query(50, ge=1, le=200),
):
    rows = await service.list_orders(ctx, user, status, limit)
    return {"orders": [service.serialize_order(o) for o in rows]}


@router.get("/{order_id}", response_model=OrderOut, summary="Order detail with live ETA")
async def get_order(order_id: str, ctx: Ctx, user: Principal = Depends(current_user)):
    order = await service.load_order(ctx, order_id)
    await service.authorize_view(ctx, order, user)
    return service.serialize_order(order, await eta_for(ctx, order))


@router.post("/{order_id}/status", response_model=OrderOut, summary="Advance or cancel an order")
async def set_status(order_id: str, body: StatusIn, ctx: Ctx, user: Principal = Depends(current_user)):
    order = await service.change_status(ctx, order_id, body.status, user, body.reason)
    return service.serialize_order(order, await eta_for(ctx, order))
