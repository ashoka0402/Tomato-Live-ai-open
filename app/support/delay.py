"""Why is an order late? Deterministic classification from order facts, used by
both customer support answers and the ops dashboard."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from app.orders.state_machine import ACCEPTED, CANCELLED, DELIVERED, PICKED_UP, PLACED, READY

REASONS = {
    "ON_TIME": "It is on schedule",
    "DELIVERED_ON_TIME": "It was delivered on time",
    "ORDER_CANCELLED": "It was cancelled",
    "PAYMENT_PENDING": "We have not received the payment confirmation, so the restaurant cannot accept it",
    "RESTAURANT_NOT_ACCEPTED": "The restaurant has not accepted it yet",
    "KITCHEN_DELAY": "The restaurant is taking longer than usual to prepare it",
    "NO_RIDER_AVAILABLE": "No available rider has been matched yet; we are still looking",
    "RIDERS_NOT_ACCEPTING": "Nearby riders have not accepted it yet, so we are offering it to others",
    "RIDER_OFFLINE": "We have temporarily lost the rider's location signal",
    "PICKUP_DELAY": "The rider is taking longer than usual to collect it",
    "SHARED_ROUTE": "Your rider is completing another nearby delivery on the same route first",
    "TRAFFIC_OR_DISTANCE": "The trip is taking longer than estimated; the exact cause is not confirmed",
}

LATE_GRACE = timedelta(minutes=5)


@dataclass
class Facts:
    order: dict
    failed_offers: int = 0
    pending_offer: bool = False
    rider_online: bool | None = None
    stops_before_drop: int = 0  # other drop-offs ahead on a batched route
    eta: dict | None = None


def _minutes(since: datetime | None, now: datetime) -> float:
    return (now - since).total_seconds() / 60 if since else 0.0


def _late_cause(o: dict, prep_minutes: float) -> str:
    if o["ready_at"] and o["accepted_at"] and _minutes(o["accepted_at"], o["ready_at"]) > prep_minutes:
        return "KITCHEN_DELAY"
    if o["assigned_at"] and o["ready_at"] and _minutes(o["ready_at"], o["assigned_at"]) > 5:
        return "NO_RIDER_AVAILABLE"
    return "TRAFFIC_OR_DISTANCE"


def classify(facts: Facts, prep_minutes: float, now: datetime | None = None) -> dict:
    now = now or datetime.now(UTC)
    o = facts.order
    status, promised = o["status"], o["promised_at"]
    predicted = datetime.fromisoformat(facts.eta["at"].replace("Z", "+00:00")) if facts.eta else None
    finished = o["delivered_at"] if status == DELIVERED else now
    is_late = finished > promised or (predicted is not None and predicted > promised + LATE_GRACE)

    code = "ON_TIME"
    if status == CANCELLED:
        code, is_late = "ORDER_CANCELLED", False
    elif status == DELIVERED:
        code = _late_cause(o, prep_minutes) if is_late else "DELIVERED_ON_TIME"
    elif status == PLACED:
        if o["payment_status"] != "PAID" and _minutes(o["created_at"], now) > 2:
            code = "PAYMENT_PENDING"
        elif o["payment_status"] == "PAID" and _minutes(o["paid_at"], now) > 3:
            code = "RESTAURANT_NOT_ACCEPTED"
    elif status == ACCEPTED:
        if _minutes(o["accepted_at"], now) > prep_minutes:
            code = "KITCHEN_DELAY"
    elif status == READY:
        if o["rider_id"] is None:
            if facts.failed_offers >= 2:
                code = "RIDERS_NOT_ACCEPTING"
            elif not facts.pending_offer and _minutes(o["ready_at"], now) > 1:
                code = "NO_RIDER_AVAILABLE"
        elif facts.rider_online is False:
            code = "RIDER_OFFLINE"
        elif _minutes(o["assigned_at"], now) > 10:
            code = "PICKUP_DELAY"
    elif status == PICKED_UP:
        if facts.rider_online is False:
            code = "RIDER_OFFLINE"
        elif facts.stops_before_drop:
            code = "SHARED_ROUTE"

    if code == "ON_TIME" and is_late:
        code = _late_cause(o, prep_minutes)

    return {
        "code": code,
        "reason": REASONS[code],
        "is_late": is_late,
        "minutes_past_promise": max(0, int((finished - promised).total_seconds() // 60)),
    }
