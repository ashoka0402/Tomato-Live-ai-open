"""Support intent routing and deterministic, tool-grounded factual answers.

Known intents take a zero-model-cost fast path. Ambiguous natural language may
use one bounded model request, with a forced enum-valued tool call. The model
never receives order data or writes factual customer-facing text.
"""

import json
import logging
import re

import httpx

from app.context import Context
from app.support.tools import SupportTools

log = logging.getLogger("tomato.support")

ORDER_ID_RE = re.compile(r"ord_[0-9a-f]{8,}")
ACTIVE = ("PLACED", "ACCEPTED", "READY", "PICKED_UP")

INTENTS = ("where_is_order", "why_late", "cancel", "other")
INTENT_TOOL = {"type": "function", "function": {
    "name": "classify_support_intent", "description": "Choose the user's support question category; no facts.",
    "parameters": {"type": "object", "properties": {"intent": {"type": "string", "enum": list(INTENTS)}},
                   "required": ["intent"], "additionalProperties": False},
}}

STATUS_SENTENCE = {
    "PLACED": "has been placed and is waiting for the restaurant to accept it",
    "ACCEPTED": "has been accepted and the restaurant is preparing it",
    "READY": "is ready at the restaurant",
    "PICKED_UP": "has been picked up and is on the way to you",
    "DELIVERED": "has been delivered",
    "CANCELLED": "was cancelled",
}


def detect_intent(question: str) -> str:
    q = question.lower()
    if re.search(r"\b(why|late|delay(ed)?|slow|taking so long|so long)\b", q):
        return "why_late"
    if re.search(r"\bcancel", q):
        return "cancel"
    if re.search(r"\b(where|status|track(ing)?|arrive|eta|when|reach)\b", q):
        return "where_is_order"
    return "other"


async def llm_intent(ctx: Context, question: str) -> str:
    """One optional, low-token model call. Only a validated intent can cross the boundary."""
    s = ctx.settings
    async with httpx.AsyncClient(timeout=min(s.llm_timeout_seconds, 5.0)) as client:
        response = await client.post(
            f"{s.llm_base_url.rstrip('/')}/chat/completions",
            headers={"Authorization": f"Bearer {s.llm_api_key}"},
            json={"model": s.llm_model, "messages": [
                {"role": "system", "content": "Classify a delivery support question. Call the intent tool only."},
                {"role": "user", "content": question}], "tools": [INTENT_TOOL],
                "tool_choice": {"type": "function", "function": {"name": "classify_support_intent"}},
                "temperature": 0, "max_tokens": 64},
        )
        response.raise_for_status()
        calls = response.json()["choices"][0]["message"]["tool_calls"]
        if len(calls) != 1 or calls[0]["function"]["name"] != "classify_support_intent":
            raise ValueError("invalid intent tool call")
        args = json.loads(calls[0]["function"]["arguments"])
        intent = args.get("intent")
        if intent not in INTENTS:
            raise ValueError("invalid support intent")
        return intent


# --- rules fallback ---------------------------------------------------------------------


def compose(intent: str, order: dict, tracking: dict, delay: dict) -> str:
    status = order["status"]
    short = f"Your order from {order['restaurant']}"
    state = STATUS_SENTENCE[status]
    unpaid = status == "PLACED" and order["payment_status"] != "PAID"
    if unpaid:
        state = "has been placed, but we have not received your payment confirmation yet"

    extra = ""
    if status == "READY":
        if tracking["rider_assigned"]:
            extra = (" A rider has been assigned, but their location signal is unavailable."
                     if tracking["rider_online"] is not True else " A rider has been assigned to pick it up.")
        else:
            extra = " We are finding a rider for it."
    eta = None if unpaid else tracking.get("eta_minutes")  # no promises before payment
    eta_text = f" Estimated arrival in about {eta} minutes." if eta else ""

    if intent == "cancel":
        if status == "PLACED":
            return f"{short} {state}. You can still cancel it because the restaurant has not accepted it."
        if status in ("DELIVERED", "CANCELLED"):
            return f"{short} {state}."
        return f"{short} {state}, so it can no longer be cancelled from the app."
    if intent == "why_late":
        if status == "CANCELLED":
            reason = order.get("cancel_reason")
            return f"{short} was cancelled{f': {reason}' if reason else ''}."
        if delay["code"] in ("ON_TIME", "DELIVERED_ON_TIME"):
            lead = "It isn't running late." if not delay["is_late"] else delay["reason"] + "."
            return f"{lead} {short} {state}.{eta_text}"
        lead = delay["reason"] + "."
        if delay["is_late"] and delay["minutes_past_promise"]:
            lead = f"Sorry, it's about {delay['minutes_past_promise']} minutes late. " + lead
        return f"{lead} Right now it {state}.{extra}{eta_text}"
    return f"{short} {state}.{extra}{eta_text}"


async def resolve_order_id(tools: SupportTools, question: str, order_id: str | None) -> str | None:
    if order_id:
        return order_id
    match = ORDER_ID_RE.search(question)
    if match:
        return match.group(0)
    orders = (await tools.call("list_my_orders", {}))["orders"]
    active = [o for o in orders if o["status"] in ACTIVE]
    return (active or orders or [{}])[0].get("order_id")


async def answer(ctx: Context, tools: SupportTools, question: str, order_id: str | None) -> dict:
    intent = detect_intent(question)
    source = "rules"
    if intent == "other" and ctx.settings.llm_api_key:
        try:
            intent = await llm_intent(ctx, question)
            source = "llm"
        except (httpx.HTTPError, KeyError, TypeError, ValueError, IndexError, RuntimeError) as exc:
            log.warning("intent classifier unavailable (%s), using rules", type(exc).__name__)
    requested = order_id or ORDER_ID_RE.search(question)
    order_id = await resolve_order_id(tools, question, order_id)
    facts = await tools.call("get_order", {"order_id": order_id}) if order_id else {"error": "none"}
    if "error" in facts:
        missing = ("I couldn't find that order on your account. Please check the order id." if requested
                   else "I couldn't find any orders on your account yet.")
        return {"answer": missing,
                "order_id": None, "status": None, "intent": intent, "source": "rules", "delay": None,
                "eta_minutes": None, "tool_calls": tools.calls}

    tracking = await tools.call("get_tracking", {"order_id": order_id})
    delay = await tools.call("get_delay_analysis", {"order_id": order_id})
    result = {"order_id": order_id, "status": facts["status"], "intent": intent,
              "delay": {k: delay[k] for k in ("code", "reason", "is_late", "minutes_past_promise")},
              "eta_minutes": tracking["eta_minutes"]}

    text = compose(intent, facts, tracking, delay)
    return {**result, "answer": text, "source": source, "tool_calls": tools.calls}
