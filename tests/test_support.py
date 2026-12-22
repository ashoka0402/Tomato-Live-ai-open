"""Support answers are grounded in data, even when the model is not."""

import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import httpx

from app.support import agent
from app.support.delay import Facts, classify
from tests.helpers import auth


def test_common_intents_need_no_model():
    assert agent.detect_intent("Where is my order?") == "where_is_order"
    assert agent.detect_intent("Why is it late?") == "why_late"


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


def fake_llm(intent: str, untrusted_text: str):
    def handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content)
        assert payload["max_tokens"] == 64
        assert payload["tool_choice"]["function"]["name"] == "classify_support_intent"
        message = {"role": "assistant", "content": untrusted_text, "tool_calls": [{
            "id": "c1", "type": "function", "function": {
                "name": "classify_support_intent", "arguments": json.dumps({"intent": intent})}}]}
        return httpx.Response(200, json={"choices": [{"message": message}]})

    transport = httpx.MockTransport(handler)
    return SimpleNamespace(AsyncClient=lambda **kw: httpx.AsyncClient(transport=transport),
                           HTTPError=httpx.HTTPError)


async def test_model_cannot_render_facts(world, ctx, monkeypatch):
    w = await world()
    order = await w.placed_and_paid()
    await w.status(order["id"], w.restaurants[0], "ACCEPTED")
    monkeypatch.setattr(ctx.settings, "llm_api_key", "test-key")
    monkeypatch.setattr(agent, "httpx", fake_llm("where_is_order", "It was delivered, ETA 2 minutes!"))
    good = await ask(w, w.customers[0], "Any news about my meal?")
    assert good["source"] == "llm" and "preparing" in good["answer"]
    assert "delivered" not in good["answer"] and good["status"] == "ACCEPTED"
    monkeypatch.setattr(agent, "httpx", fake_llm("DELIVERED", "It was delivered!"))
    bad = await ask(w, w.customers[0], "Any news about my meal?")
    assert bad["source"] == "rules" and "delivered" not in bad["answer"]
    assert bad["status"] == "ACCEPTED"
    fast = await ask(w, w.customers[0], "Where is my order?")
    assert fast["source"] == "rules"


async def test_ops_delay_dashboard_requires_admin(world):
    w = await world()
    order = await w.placed_and_paid()
    assert (await w.api.get("/api/admin/delays", headers=auth(w.customers[0]))).status_code == 403
    r = await w.api.get("/api/admin/delays", headers=await w.admin_headers())
    assert order["id"] in {o["order_id"] for o in r.json()["orders"]}
