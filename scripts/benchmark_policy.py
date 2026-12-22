"""Seeded synthetic algorithm benchmark. No external services or API fees.

Run from the repo root: python -m scripts.benchmark_policy --samples 1000
Distances are modeled, not actual road measurements. Compare exact two-order
route optimization against the original nearest-feasible-stop greedy baseline.
"""
import argparse
import random
import time

from app.geo import haversine_km
from app.tracking.eta import RouteOrder, SpeedModel, plan_route

MODEL = SpeedModel(18, 1.3, 15)


def greedy(start, orders):
    stops = [(o.id, 'pickup', o.pickup) for o in orders] + [(o.id, 'drop', o.drop) for o in orders]
    picked = set()
    km = 0.0
    while stops:
        nxt = min((s for s in stops if s[1] == 'pickup' or s[0] in picked),
                  key=lambda s: (haversine_km(*start, *s[2]), s[1] != 'pickup'))
        km += haversine_km(*start, *nxt[2]) * MODEL.road_factor
        start = nxt[2]
        if nxt[1] == 'pickup':
            picked.add(nxt[0])
        stops.remove(nxt)
    return km


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--samples', type=int, default=1000)
    parser.add_argument('--seed', type=int, default=42)
    args = parser.parse_args()
    if args.samples < 1:
        parser.error('samples must be positive')
    rng = random.Random(args.seed)
    def point():
        return 18.52 + rng.uniform(-.025, .025), 73.85 + rng.uniform(-.025, .025)
    baseline = exact = 0.0
    improved = 0
    t0 = time.perf_counter()
    for _ in range(args.samples):
        start = point()
        orders = [RouteOrder(str(i), 'READY', point(), point()) for i in range(2)]
        before = greedy(start, orders)
        after = plan_route(start, orders, MODEL)[-1].cumulative_km
        assert after <= before + .001  # only rounding tolerance
        baseline += before
        exact += after
        improved += after < before - .001
    print(f'Seed {args.seed}, {args.samples} synthetic pairs with independent kitchens')
    print(f'Greedy modeled distance: {baseline:.2f} km')
    print(f'Exact modeled distance:  {exact:.2f} km')
    print(f'Reduction: {(1-exact/baseline)*100:.2f}% ({improved} routes improved)')
    print(f'Elapsed (both algorithms): {(time.perf_counter()-t0)*1000:.1f} ms')


if __name__ == '__main__':
    main()
