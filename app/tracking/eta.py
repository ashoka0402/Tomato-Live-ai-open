"""ETA model (pure functions).

Remaining time = travel along the rider's planned route (straight line x road factor
at city speed) plus handling time at each stop. With two orders on board (batching),
the route is optimized over feasible stop sequences for up to two orders.
Before a rider is assigned, the estimate uses the remaining prep time plus a typical
wait for a rider.
"""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from itertools import permutations

from app.geo import haversine_km, travel_seconds
from app.orders.state_machine import ACCEPTED, PICKED_UP, PLACED, READY, TERMINAL

PICKUP_HANDLING_S = 120
DROP_HANDLING_S = 60
RIDER_WAIT_S = 480  # finding a rider and riding to the kitchen, before one is assigned


@dataclass(frozen=True)
class RouteOrder:
    id: str
    status: str
    pickup: tuple[float, float]
    drop: tuple[float, float]


@dataclass(frozen=True)
class Stop:
    order_id: str
    kind: str  # "pickup" | "drop"
    point: tuple[float, float]
    eta_seconds: int
    cumulative_km: float


@dataclass(frozen=True)
class SpeedModel:
    speed_kmph: float
    road_factor: float
    prep_minutes: float


def plan_route(start: tuple[float, float], orders: list[RouteOrder], model: SpeedModel) -> list[Stop]:
    pending: list[tuple[str, str, tuple[float, float]]] = []
    collected: set[str] = set()
    for o in sorted(orders, key=lambda o: o.id):
        if o.status == PICKED_UP:
            collected.add(o.id)
        else:
            pending.append((o.id, "pickup", o.pickup))
        pending.append((o.id, "drop", o.drop))

    # At most four stops for two orders, so enumerate at most 24 permutations.
    # Prefer minimum total travel time, then earlier deliveries, deterministically.
    if len(orders) <= 2:
        best: list[Stop] | None = None
        best_score = None
        for sequence in permutations(pending):
            picked = set(collected)
            route: list[Stop] = []
            position, seconds, km = start, 0.0, 0.0
            for oid, kind, point in sequence:
                if kind == "drop" and oid not in picked:
                    break
                leg_km = haversine_km(*position, *point)
                km += leg_km * model.road_factor
                seconds += travel_seconds(leg_km, model.speed_kmph, model.road_factor)
                seconds += PICKUP_HANDLING_S if kind == "pickup" else DROP_HANDLING_S
                route.append(Stop(oid, kind, point, int(round(seconds)), round(km, 3)))
                if kind == "pickup":
                    picked.add(oid)
                position = point
            else:
                score = (seconds, sum(stop.eta_seconds for stop in route if stop.kind == "drop"))
                if best_score is None or score < best_score:
                    best, best_score = route, score
        return best or []

    # Bounded fallback for explicitly configured capacities above two.
    route: list[Stop] = []
    position, seconds, km = start, 0.0, 0.0
    while pending:
        feasible = [s for s in pending if s[1] == "pickup" or s[0] in collected]
        nxt = min(feasible, key=lambda s: (haversine_km(*position, *s[2]), s[1] != "pickup"))
        leg_km = haversine_km(*position, *nxt[2])
        km += leg_km * model.road_factor
        seconds += travel_seconds(leg_km, model.speed_kmph, model.road_factor)
        seconds += PICKUP_HANDLING_S if nxt[1] == "pickup" else DROP_HANDLING_S
        route.append(Stop(nxt[0], nxt[1], nxt[2], int(round(seconds)), round(km, 3)))
        pending.remove(nxt)
        if nxt[1] == "pickup":
            collected.add(nxt[0])
        position = nxt[2]
    return route


def as_eta(seconds: float, distance_km: float | None, now: datetime | None = None) -> dict:
    now = now or datetime.now(UTC)
    return {
        "seconds": int(round(seconds)),
        "at": (now + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z"),
        "distance_km": None if distance_km is None else round(distance_km, 2),
    }


def eta_from_route(route: list[Stop], order_id: str) -> dict | None:
    for stop in route:
        if stop.order_id == order_id and stop.kind == "drop":
            return as_eta(stop.eta_seconds, stop.cumulative_km)
    return None


def eta_without_rider(status: str, pickup: tuple[float, float], drop: tuple[float, float],
                      accepted_at: float | None, model: SpeedModel,
                      now: datetime | None = None) -> dict | None:
    if status in TERMINAL:
        return None
    now = now or datetime.now(UTC)
    km = haversine_km(*pickup, *drop)
    ride = travel_seconds(km, model.speed_kmph, model.road_factor) + DROP_HANDLING_S
    prep = model.prep_minutes * 60
    if status == PLACED:
        wait = prep + RIDER_WAIT_S
    elif status == ACCEPTED:
        elapsed = now.timestamp() - accepted_at if accepted_at else 0
        wait = max(120, prep - elapsed) + RIDER_WAIT_S
    elif status == READY:
        wait = RIDER_WAIT_S
    else:  # picked up, but the rider's position is unknown
        wait = 0
    return as_eta(wait + ride, km * model.road_factor, now)
