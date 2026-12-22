"""Work that happens after an order change has committed."""

from app.context import Context


async def after_order_change(ctx: Context, order, previous_status: str | None = None,
                             released_offer_riders: list[str] | None = None) -> None:
    return None
