"""Cost-bounded insertion heuristic inspired by Simoni & Winkenbach (2023).

No solver, ML training or paid map API is needed. This is a local heuristic,
not a reproduction of the paper's rolling-horizon graph algorithm.
"""
from dataclasses import dataclass

from app.tracking.eta import RouteOrder, SpeedModel, plan_route


@dataclass(frozen=True)
class Insertion:
    saving_km: float
    existing_delay_s: int
    new_eta_s: int


def insertion(start: tuple[float, float], existing: RouteOrder, new: RouteOrder,
              nearest_pickup_km: float, model: SpeedModel, *,
              max_existing_delay_s: int, max_new_eta_s: int) -> Insertion | None:
    """Compare one shared route with two independent riders. Reject excessive detours."""
    before = plan_route(start, [existing], model)
    shared = plan_route(start, [existing, new], model)
    solo = plan_route(new.pickup, [new], model)
    before_drop = before[-1].eta_seconds
    old_drop = next(s.eta_seconds for s in shared if s.order_id == existing.id and s.kind == 'drop')
    new_drop = next(s.eta_seconds for s in shared if s.order_id == new.id and s.kind == 'drop')
    delay = max(0, old_drop - before_drop)
    saving = before[-1].cumulative_km + solo[-1].cumulative_km + nearest_pickup_km * model.road_factor - shared[-1].cumulative_km
    if delay > max_existing_delay_s or new_drop > max_new_eta_s or saving <= 0:
        return None
    return Insertion(round(saving, 3), delay, new_drop)
