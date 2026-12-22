"""Idempotent creation and the order state machine."""

import asyncio
import itertools

import pytest

from app.errors import AppError
from app.orders.state_machine import STATUSES, TRANSITIONS, check_transition
from tests.helpers import auth


def test_only_listed_transitions_are_legal():
    for current, target in itertools.product(STATUSES, STATUSES):
        if (current, target) in TRANSITIONS:
            check_transition(current, target, "admin")
        else:
            with pytest.raises(AppError) as err:
                check_transition(current, target, "admin")
            assert err.value.code == "INVALID_TRANSITION"


async def test_concurrent_retries_create_exactly_one_order(world, ctx):
    w = await world()
    responses = await asyncio.gather(*[w.order(key="retry-1") for _ in range(20)])
    assert {r.status_code for r in responses} == {201}
    assert len({r.json()["id"] for r in responses}) == 1
    count = await ctx.db.fetchval("SELECT count(*) FROM orders WHERE customer_id=$1", w.customers[0]["id"])
    assert count == 1
    assert responses[0].json()["total"] == 180


async def test_key_reuse_with_other_body_and_missing_key(world):
    w = await world()
    assert (await w.order(key="k")).status_code == 201
    reused = await w.order(key="k", items=[{"name": "Other", "price": 1}])
    assert reused.status_code == 422
    assert reused.json()["error"]["code"] == "IDEMPOTENCY_KEY_REUSED"
    r = await w.api.post("/api/orders", json={"restaurant_id": w.restaurants[0]["id"],
                                              "items": [{"name": "x"}]}, headers=auth(w.customers[0]))
    assert r.status_code == 400
    assert r.json()["error"]["code"] == "IDEMPOTENCY_KEY_REQUIRED"


async def test_validation_and_error_format(world):
    w = await world()
    r = await w.order(items=[{"name": "x", "quantity": 0}])
    assert r.status_code == 422
    body = r.json()
    assert body["error"]["code"] == "VALIDATION_ERROR" and body["error"]["details"]
    assert (await w.order(items=[])).status_code == 422
    assert (await w.api.get("/api/orders/nope", headers=auth(w.customers[0]))).json()["error"]["code"] == (
        "ORDER_NOT_FOUND")


async def test_happy_path_and_guards(world):
    w = await world(riders=1, customers=2)
    rider, customer, stranger = w.riders[0], *w.customers
    restaurant = w.restaurants[0]
    order = (await w.order(customer=customer)).json()
    assert order["status"] == "PLACED"

    unpaid = await w.status(order["id"], restaurant, "ACCEPTED")
    assert unpaid.status_code == 409 and unpaid.json()["error"]["code"] == "PAYMENT_NOT_CONFIRMED"
    await w.pay(order)
    assert (await w.status(order["id"], restaurant, "READY")).status_code == 409  # skip ACCEPTED
    assert (await w.status(order["id"], customer, "ACCEPTED")).status_code == 403
    assert (await w.status(order["id"], restaurant, "ACCEPTED")).status_code == 200
    assert (await w.status(order["id"], customer, "CANCELLED")).status_code == 403
    assert (await w.status(order["id"], restaurant, "ACCEPTED")).status_code == 409

    await w.ping(rider, 100)
    assert (await w.status(order["id"], restaurant, "READY")).status_code == 200
    assert (await w.status(order["id"], rider, "PICKED_UP")).status_code == 403  # not yet assigned
    offer = await w.wait_offer(rider, order["id"])
    assert (await w.accept(rider, offer["offer_id"])).status_code == 200
    assert (await w.status(order["id"], rider, "DELIVERED")).status_code == 409
    assert (await w.status(order["id"], rider, "PICKED_UP")).status_code == 200
    done = await w.status(order["id"], rider, "DELIVERED")
    assert done.status_code == 200 and done.json()["eta"] is None
    assert (await w.status(order["id"], rider, "DELIVERED")).status_code == 409
    other = await w.api.get(f"/api/orders/{order['id']}", headers=auth(stranger))
    assert other.status_code == 403


async def test_customer_can_cancel_before_acceptance(world):
    w = await world()
    order = (await w.order()).json()
    r = await w.status(order["id"], w.customers[0], "CANCELLED")
    assert r.status_code == 200 and r.json()["status"] == "CANCELLED"
    assert (await w.status(order["id"], w.restaurants[0], "ACCEPTED")).status_code == 409
