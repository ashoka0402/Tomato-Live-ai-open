"""Forged, stale and replayed webhooks are rejected; retries are harmless."""

import asyncio
import json
import time

from app.payments.signature import sign
from tests.helpers import SECRET


async def _setup(world):
    w = await world()
    order = (await w.order()).json()
    event = {"id": f"evt_{order['id']}", "type": "payment.succeeded",
             "data": {"order_id": order["id"], "amount": order["total"]}}
    return w, order, event


def code(response):
    return response.status_code, response.json().get("error", {}).get("code")


async def test_bad_signatures_are_rejected(world):
    w, order, event = await _setup(world)
    raw = json.dumps(event).encode()
    assert code(await w.webhook(event, sign("wrong-secret", raw))) == (401, "INVALID_SIGNATURE")
    tampered = {**event, "data": {**event["data"], "amount": 1}}
    assert code(await w.webhook(tampered, sign(SECRET, raw))) == (401, "INVALID_SIGNATURE")
    stale = sign(SECRET, raw, timestamp=int(time.time()) - 3600)
    assert code(await w.webhook(event, stale)) == (401, "SIGNATURE_EXPIRED")
    assert code(await w.webhook(event, "garbage")) == (401, "SIGNATURE_MALFORMED")
    r = await w.api.post("/api/payments/webhook", content=raw)
    assert code(r) == (401, "SIGNATURE_MISSING")
    assert (await w.get(order["id"], w.customers[0]))["payment_status"] == "PENDING"


async def test_amount_must_match(world):
    w, order, event = await _setup(world)
    wrong = {**event, "data": {**event["data"], "amount": order["total"] - 1}}
    assert code(await w.webhook(wrong)) == (422, "AMOUNT_MISMATCH")
    assert (await w.webhook(event)).status_code == 200  # the failed attempt didn't burn the event id


async def test_replay_and_provider_retry(world, ctx):
    w, order, event = await _setup(world)
    raw = json.dumps(event).encode()
    signature = sign(SECRET, raw)
    results = await asyncio.gather(*[w.webhook(event, signature) for _ in range(6)])
    assert sorted(r.status_code for r in results) == [200] + [409] * 5
    retry = await w.webhook(event, sign(SECRET, raw, timestamp=int(time.time()) + 1))
    assert retry.status_code == 200 and retry.json()["duplicate"] is True
    payments = await ctx.db.fetchval(
        "SELECT count(*) FROM order_events WHERE order_id=$1 AND type='PAYMENT'", order["id"]
    )
    assert payments == 1
    assert (await w.get(order["id"], w.customers[0]))["payment_status"] == "PAID"


async def test_conflicting_event_id_and_malformed_timestamp(world):
    w, order, event = await _setup(world)
    assert (await w.webhook(event)).status_code == 200
    conflict = {**event, "data": {**event["data"], "amount": order["total"] + 1}}
    assert code(await w.webhook(conflict)) == (409, "PAYMENT_EVENT_CONFLICT")
    malformed = "t=" + "9" * 100 + ",v1=" + "a" * 64
    assert code(await w.webhook(event, malformed)) == (401, "SIGNATURE_MALFORMED")
