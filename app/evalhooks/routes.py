"""Test hooks used by the automated evaluator. Only mounted when EVAL_HOOKS_ENABLED=true."""

import random

from fastapi import APIRouter
from pydantic import BaseModel, Field

from app.context import Ctx
from app.errors import ERROR_RESPONSES
from app.ids import new_id
from app.ratelimit import EVAL_ACTORS, rate_limit
from app.security import create_token

router = APIRouter(prefix="/api/eval", tags=["eval hooks"], responses=ERROR_RESPONSES)


class Near(BaseModel):
    lat: float = Field(ge=-85, le=85)
    lng: float = Field(ge=-180, le=180)


class ActorsIn(BaseModel):
    riders: int = Field(0, ge=0, le=2000)
    restaurants: int = Field(0, ge=0, le=500)
    customers: int = Field(0, ge=0, le=5000)
    near: Near
    rider_capacity: int = Field(2, ge=1, le=10)


class ActorOut(BaseModel):
    id: str
    token: str


class RiderActorOut(ActorOut):
    capacity: int


class ActorsOut(BaseModel):
    riders: list[RiderActorOut]
    restaurants: list[ActorOut]
    customers: list[ActorOut]


@router.post("/actors", response_model=ActorsOut, summary="Create riders, restaurants and customers",
             dependencies=[rate_limit(EVAL_ACTORS)])
async def create_actors(body: ActorsIn, ctx: Ctx):
    users: list[tuple] = []
    riders, restaurants, customers = [], [], []

    for i in range(body.riders):
        rider_id = new_id("rdr")
        users.append((rider_id, "rider", f"Eval Rider {i + 1}", None, None))
        riders.append(RiderActorOut(id=rider_id, token=create_token(rider_id, "rider"),
                                    capacity=body.rider_capacity))
    # Restaurants sit exactly at `near`, so tests control "nearest rider" via rider pings.
    for i in range(body.restaurants):
        rid = new_id("rst")
        users.append((rid, "restaurant", f"Eval Kitchen {i + 1}", body.near.lat, body.near.lng))
        restaurants.append(ActorOut(id=rid, token=create_token(rid, "restaurant")))
    # Customers live within roughly 2 km.
    for i in range(body.customers):
        cid = new_id("cus")
        lat = max(-85.0, min(85.0, body.near.lat + random.uniform(-0.015, 0.015)))
        lng = (body.near.lng + random.uniform(-0.015, 0.015) + 180) % 360 - 180
        users.append((cid, "customer", f"Eval Customer {i + 1}", lat, lng))
        customers.append(ActorOut(id=cid, token=create_token(cid, "customer")))

    async with ctx.db.tx() as conn:
        await conn.executemany(
            "INSERT INTO users (id, role, name, lat, lng) VALUES ($1,$2,$3,$4,$5)", users
        )
        await conn.executemany(
            "INSERT INTO riders (id, capacity) VALUES ($1,$2)",
            [(r.id, r.capacity) for r in riders],
        )
    return ActorsOut(riders=riders, restaurants=restaurants, customers=customers)
