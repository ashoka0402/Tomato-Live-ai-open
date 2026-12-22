"""Support answers.

With an LLM key: the model drives tool calls (any OpenAI-compatible API), then a
grounding check rejects answers that claim a status the database does not have.
Without a key, or if the model fails or is rejected: a rules engine calls the same
tools and writes the answer from templates, which is grounded by construction.
"""

import json
import logging
import re

import httpx

from app.context import Context
from app.support.tools import TOOL_SCHEMAS, SupportTools

log = logging.getLogger("tomato.support")

ORDER_ID_RE = re.compile(r"ord_[0-9a-f]{8,}")
ACTIVE = ("PLACED", "ACCEPTED", "READY", "PICKED_UP")

SYSTEM_PROMPT = """You are Tomato's food-delivery support assistant.
Answer the customer's question about their order in at most 3 short sentences.
Rules:
- Get every fact from the tools. Never state a status, time, ETA or delay reason that a tool did not return.
- For "why is it late" use get_delay_analysis. For "where is it" use get_order and get_tracking.
- If the order is not found, say so and ask for the order id. Do not guess."""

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


# --- grounding check ----------------------------------------------------------------

_CLAIMS = [
    (re.compile(r"\b(has been|was|is|been|already|successfully)\s+delivered\b"), {"DELIVERED"}),
    (re.compile(r"\b(picked up|out for delivery|on (its|the) way to you)\b"), {"PICKED_UP", "DELIVERED"}),
    (re.compile(r"\bcancell?ed\b"), {"CANCELLED"}),
    (re.compile(r"\b(being prepared|is preparing|being cooked|is cooking)\b"), {"ACCEPTED"}),
    (re.compile(r"\b(food|order)\s+(is|has been)\s+(now\s+)?ready\b"), {"READY", "PICKED_UP", "DELIVERED"}),
    (re.compile(r"\b(has been|was)\s+accepted\b"), {"ACCEPTED", "READY", "PICKED_UP", "DELIVERED"}),
]
_HEDGE = re.compile(r"(\bnot\b|n't\b|\byet\b|\bonce\b|\bwhen\b|\bafter\b|\bwill\b|\bsoon\b|\bif\b|"
                    r"\bbefore\b|\bcan\b|\buntil\b)")
_CAPS_STATUS = re.compile(r"\b(PLACED|ACCEPTED|READY|PICKED_UP|DELIVERED|CANCELLED)\b")


def is_grounded(answer: str, status: str | None) -> bool:
    if status is None:
        return not any(p.search(answer.lower()) for p, _ in _CLAIMS)
    if any(token != status for token in _CAPS_STATUS.findall(answer)):
        return False
    for sentence in re.split(r"(?<=[.!?])\s+", answer.lower()):
        if _HEDGE.search(sentence):
            continue
        for pattern, allowed in _CLAIMS:
            if pattern.search(sentence) and status not in allowed:
                return False
    return True


# --- LLM with tools -------------------------------------------------------------------


async def llm_answer(ctx: Context, tools: SupportTools, question: str, order_id: str | None,
                     client: httpx.AsyncClient | None = None) -> str:
    s = ctx.settings
    user_content = question if not order_id else f"{question}\n(Order in question: {order_id})"
    messages = [{"role": "system", "content": SYSTEM_PROMPT}, {"role": "user", "content": user_content}]
    owns_client = client is None
    client = client or httpx.AsyncClient(timeout=s.llm_timeout_seconds)
    try:
        for _ in range(5):
            response = await client.post(
                f"{s.llm_base_url.rstrip('/')}/chat/completions",
                headers={"Authorization": f"Bearer {s.llm_api_key}"},
                json={"model": s.llm_model, "messages": messages, "tools": TOOL_SCHEMAS,
                      "temperature": 0},
            )
            response.raise_for_status()
            message = response.json()["choices"][0]["message"]
            calls = message.get("tool_calls")
            if not calls:
                return (message.get("content") or "").strip()
            messages.append(message)
            for call in calls:
                try:
                    arguments = json.loads(call["function"].get("arguments") or "{}")
                except json.JSONDecodeError:
                    arguments = {}
                result = await tools.call(call["function"]["name"], arguments)
                messages.append({"role": "tool", "tool_call_id": call["id"], "content": json.dumps(result)})
        raise RuntimeError("model kept calling tools")
    finally:
        if owns_client:
            await client.aclose()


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
        extra = (" A rider has been assigned and is on the way to pick it up." if tracking["rider_assigned"]
                 else " We are finding a rider for it.")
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

    if ctx.settings.llm_api_key:
        try:
            before = len(tools.calls)
            text = await llm_answer(ctx, tools, question, order_id)
            # re-read: the status may have moved while the model was thinking
            current = (await tools.call("get_order", {"order_id": order_id}))["status"]
            if text and len(tools.calls) - 1 > before and is_grounded(text, current):
                return {**result, "status": current, "answer": text, "source": "llm",
                        "tool_calls": tools.calls}
            log.warning("LLM answer rejected by grounding check: %r", text)
        except (httpx.HTTPError, KeyError, ValueError, RuntimeError) as exc:
            log.warning("LLM unavailable, using rules: %s", exc)

    text = compose(intent, facts, tracking, delay)  # same tool results, fixed templates
    return {**result, "answer": text, "source": "rules", "tool_calls": tools.calls}
