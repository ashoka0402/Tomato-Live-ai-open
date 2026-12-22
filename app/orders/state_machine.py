"""The only legal order transitions, and who may perform each one.

    PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED
      |          |          |          |
      +----------+----------+----------+--> CANCELLED

Cancellation: the customer only before the restaurant accepts; the restaurant until
the food is ready; after that only an admin.
"""

from app.errors import AppError

PLACED = "PLACED"
ACCEPTED = "ACCEPTED"
READY = "READY"
PICKED_UP = "PICKED_UP"
DELIVERED = "DELIVERED"
CANCELLED = "CANCELLED"

STATUSES = (PLACED, ACCEPTED, READY, PICKED_UP, DELIVERED, CANCELLED)
TERMINAL = frozenset({DELIVERED, CANCELLED})

TRANSITIONS: dict[tuple[str, str], frozenset[str]] = {
    (PLACED, ACCEPTED): frozenset({"restaurant", "admin"}),
    (ACCEPTED, READY): frozenset({"restaurant", "admin"}),
    (READY, PICKED_UP): frozenset({"rider", "admin"}),
    (PICKED_UP, DELIVERED): frozenset({"rider", "admin"}),
    (PLACED, CANCELLED): frozenset({"customer", "restaurant", "admin"}),
    (ACCEPTED, CANCELLED): frozenset({"restaurant", "admin"}),
    (READY, CANCELLED): frozenset({"admin"}),
    (PICKED_UP, CANCELLED): frozenset({"admin"}),
}


def allowed_next(status: str) -> list[str]:
    return [to for (frm, to) in TRANSITIONS if frm == status]


def check_transition(current: str, target: str, role: str) -> None:
    roles = TRANSITIONS.get((current, target))
    if roles is None:
        raise AppError(
            409,
            "INVALID_TRANSITION",
            f"Cannot move an order from {current} to {target}",
            details={"from": current, "to": target, "allowed": allowed_next(current)},
        )
    if role not in roles:
        raise AppError(403, "TRANSITION_NOT_ALLOWED", f"A {role} cannot move an order to {target} here")
