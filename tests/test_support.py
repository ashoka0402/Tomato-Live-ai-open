"""Support answers are grounded in data, even when the model is not."""

import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import httpx

from app.support import agent
from app.support.delay import Facts, classify
from tests.helpers import auth


def test_grounding_check():
    assert not agent.is_grounded("Your order has been delivered.", "PICKED_UP")
    assert not agent.is_grounded("It is out for delivery!", "READY")
    assert not agent.is_grounded("Status: DELIVERED", "READY")
    assert agent.is_grounded("It hasn't been picked up yet.", "READY")
    assert agent.is_grounded("Your order is on the way to you.", "PICKED_UP")


def test_delay_classification():
    now = datetime.now(UTC)
    order = {"status": "ACCEPTED", "payment_status": "PAID", "rider_id": None,
             "promised_at": now - timedelta(minutes=8), "accepted_at": now - timedelta(minutes=30),
             "ready_at": None, "assigned_at": None, "delivered_at": None, "created_at": now, "paid_at": now}
    result = classify(Facts(order=order), prep_minutes=15, now=now)
    assert result == {**result, "code": "KITCHEN_DELAY", "is_late": True, "minutes_past_promise": 8}
    ready = {**order, "status": "READY", "ready_at": now - timedelta(minutes=3)}
    assert classify(Facts(order=ready, failed_offers=3), 15, now)["code"] == "RIDERS_NOT_ACCEPTING"
    assert classify(Facts(order=ready), 15, now)["code"] == "NO_RIDER_AVAILABLE"
    carried = {**ready, "status": "PICKED_UP", "rider_id": "r1"}
    assert classify(Facts(order=carried, rider_online=False), 15, now)["code"] == "RIDER_OFFLINE"


async def ask(w, who, question, **extra):
    r = await w.api.post("/api/support/ask", json={"question": question, **extra}, headers=auth(who))
    assert r.status_code == 200, r.text
    return r.json()


async def test_rules_answers_match_real_status(world):
    w = await world(customers=2)
    mine, other = w.customers
    order = await w.placed_and_paid(customer=mine)
    await w.status(order["id"], w.restaurants[0], "ACCEPTED")

    answer = await ask(w, mine, "Where is my order?")
    assert answer["status"] == "ACCEPTED" and "preparing" in answer["answer"]
    assert answer["source"] == "rules" and answer["order_id"] == order["id"]
    why = await ask(w, mine, "why is it late?")
    assert why["delay"]["code"] == "ON_TIME" and "isn't running late" in why["answer"]
    assert {c["name"] for c in why["tool_calls"]} >= {"get_order", "get_delay_analysis"}

    newer = await w.placed_and_paid(customer=mine)
    assert (await ask(w, mine, "where is it?"))["order_id"] == newer["id"]  # latest active by default
    assert (await ask(w, mine, "where is it?", orderId=order["id"]))["order_id"] == order["id"]

    snoop = await ask(w, other, f"where is {order['id']}?")
    assert snoop["status"] is None and snoop["order_id"] is None


def fake_llm(order_id: str, final_text: str):
    def handler(request: httpx.Request) -> httpx.Response:
        messages = json.loads(request.content)["messages"]
        if not any(m["role"] == "tool" for m in messages):
            message = {"role": "assistant", "content": None, "tool_calls": [{
                "id": "c1", "type": "function",
                "function": {"name": "get_order", "arguments": json.dumps({"order_id": order_id})}}]}
        else:
            message = {"role": "assistant", "content": final_text}
        return httpx.Response(200, json={"choices": [{"message": message}]})

    transport = httpx.MockTransport(handler)
    return SimpleNamespace(AsyncClient=lambda **kw: httpx.AsyncClient(transport=transport),
                           HTTPError=httpx.HTTPError)


async def test_llm_answer_used_only_when_grounded(world, ctx, monkeypatch):
    w = await world()
    order = await w.placed_and_paid()
    await w.status(order["id"], w.restaurants[0], "ACCEPTED")
    monkeypatch.setattr(ctx.settings, "llm_api_key", "test-key")

    monkeypatch.setattr(agent, "httpx", fake_llm(order["id"], "Your food is being prepared."))
    good = await ask(w, w.customers[0], "where is my order?")
    assert good["source"] == "llm" and good["answer"] == "Your food is being prepared."

    monkeypatch.setattr(agent, "httpx", fake_llm(order["id"], "Great news, it has been delivered!"))
    bad = await ask(w, w.customers[0], "where is my order?")
    assert bad["source"] == "rules" and "delivered" not in bad["answer"]
    assert bad["status"] == "ACCEPTED"


async def test_ops_delay_dashboard_requires_admin(world):
    w = await world()
    order = await w.placed_and_paid()
    assert (await w.api.get("/api/admin/delays", headers=auth(w.customers[0]))).status_code == 403
    r = await w.api.get("/api/admin/delays", headers=await w.admin_headers())
    assert order["id"] in {o["order_id"] for o in r.json()["orders"]}
