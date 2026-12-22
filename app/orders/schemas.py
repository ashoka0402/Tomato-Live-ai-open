from decimal import Decimal
from typing import Any

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, field_validator, model_validator

from app.orders.state_machine import STATUSES


class LatLng(BaseModel):
    lat: float = Field(ge=-85, le=85)
    lng: float = Field(ge=-180, le=180)


class ItemIn(BaseModel):
    name: str | None = Field(None, min_length=1, max_length=100)
    item_id: str | None = Field(None, min_length=1, max_length=100)
    quantity: int = Field(1, ge=1, le=100, validation_alias=AliasChoices("quantity", "qty"))
    price: Decimal | None = Field(
        None, gt=0, le=100000, decimal_places=2,
        validation_alias=AliasChoices("price", "unit_price"),
    )

    @model_validator(mode="after")
    def _identified(self):
        if not self.name and not self.item_id:
            raise ValueError("each item needs a name or item_id")
        return self


class CreateOrderIn(BaseModel):
    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "restaurant_id": "rst_...",
                    "items": [{"name": "Paneer Tikka", "quantity": 2, "price": 220}],
                    "delivery_location": {"lat": 18.531, "lng": 73.847},
                }
            ]
        }
    )

    restaurant_id: str = Field(
        min_length=1, max_length=64, validation_alias=AliasChoices("restaurant_id", "restaurantId")
    )
    items: list[ItemIn] | None = Field(None, min_length=1, max_length=50)
    total: Decimal | None = Field(
        None, gt=0, le=1_000_000, decimal_places=2,
        validation_alias=AliasChoices("total", "amount"),
        description="Used when the items carry no prices; otherwise the server adds up the items.",
    )
    delivery_location: LatLng | None = Field(
        None,
        validation_alias=AliasChoices("delivery_location", "drop", "dropoff", "drop_location", "location"),
        description="Defaults to the customer's saved location.",
    )
    notes: str | None = Field(None, max_length=500)

    @model_validator(mode="after")
    def _needs_something_to_charge(self):
        if not self.items and self.total is None:
            raise ValueError("provide items (or a total)")
        return self


class StatusIn(BaseModel):
    status: str = Field(description="ACCEPTED, READY, PICKED_UP, DELIVERED or CANCELLED")
    reason: str | None = Field(None, max_length=300, description="Optional, used for cancellations")

    @field_validator("status")
    @classmethod
    def _known(cls, value: str) -> str:
        value = value.strip().upper()
        if value not in STATUSES:
            raise ValueError(f"status must be one of {', '.join(STATUSES)}")
        return value


class EtaOut(BaseModel):
    seconds: int
    at: str
    distance_km: float | None = None


class OrderOut(BaseModel):
    id: str
    status: str
    total: int | float
    customer_id: str
    restaurant_id: str
    rider_id: str | None
    items: list[dict[str, Any]]
    pickup: LatLng
    delivery_location: LatLng
    notes: str | None
    payment_status: str
    cancel_reason: str | None
    created_at: str
    paid_at: str | None
    accepted_at: str | None
    ready_at: str | None
    assigned_at: str | None
    picked_up_at: str | None
    delivered_at: str | None
    cancelled_at: str | None
    promised_at: str
    eta: EtaOut | None = None


class OrderListOut(BaseModel):
    orders: list[OrderOut]
