"""Fast regression tests; no Postgres, Redis, paid map API or LLM needed."""
import itertools
import random
import unittest

from app.config import Settings
from app.dispatch.policy import insertion
from app.geo import haversine_km
from app.payments.signature import sign, verify
from app.errors import AppError
from app.tracking.eta import RouteOrder, SpeedModel, plan_route

MODEL = SpeedModel(18, 1.3, 15)
KITCHEN = (18.52, 73.85)


class PolicyTests(unittest.TestCase):
    def test_exact_route_precedence_and_optimal_distance(self):
        rng = random.Random(42)
        for _ in range(100):
            def point():
                return (18.52 + rng.uniform(-.03, .03), 73.85 + rng.uniform(-.03, .03))
            a, b = RouteOrder('a', 'READY', point(), point()), RouteOrder('b', 'READY', point(), point())
            start = point()
            route = plan_route(start, [a, b], MODEL)
            self.assertEqual(len(route), 4)
            best = float('inf')
            for seq in itertools.permutations([(a.id, 'pickup', a.pickup), (a.id, 'drop', a.drop),
                                                (b.id, 'pickup', b.pickup), (b.id, 'drop', b.drop)]):
                labels = [(oid, kind) for oid, kind, _ in seq]
                if any(labels.index((oid, 'pickup')) > labels.index((oid, 'drop')) for oid in ('a', 'b')):
                    continue
                points = [start] + [p for _, _, p in seq]
                distance = sum(haversine_km(*x, *y) for x, y in zip(points, points[1:])) * MODEL.road_factor
                best = min(best, distance)
            self.assertAlmostEqual(route[-1].cumulative_km, best, places=3)
            for order in [a, b]:
                self.assertEqual([s.kind for s in route if s.order_id == order.id], ['pickup', 'drop'])

    def test_savings_and_sla_guard(self):
        a = RouteOrder('a', 'READY', KITCHEN, (18.535, 73.85))
        b = RouteOrder('b', 'READY', KITCHEN, (18.537, 73.85))
        result = insertion(KITCHEN, a, b, .2, MODEL, max_existing_delay_s=300, max_new_eta_s=1800)
        self.assertIsNotNone(result)
        self.assertGreater(result.saving_km, 0)
        self.assertIsNone(insertion(KITCHEN, a, b, .2, MODEL, max_existing_delay_s=0, max_new_eta_s=1800))
        self.assertIsNone(insertion(KITCHEN, a, b, .2, MODEL, max_existing_delay_s=300, max_new_eta_s=1))

    def test_signature(self):
        raw = b'{"id":"test"}'
        header = sign('secret', raw)
        self.assertTrue(verify(header, raw, 'secret', 300))
        for bad in (header.replace('v1=', 'v1=abc'), 't=' + '9' * 100 + ',v1=' + 'a' * 64):
            with self.assertRaises(AppError):
                verify(bad, raw, 'secret', 300)
        with self.assertRaises(AppError):
            verify(header, raw + b' ', 'secret', 300)

    def test_production_secret_policy(self):
        with self.assertRaises(ValueError):
            Settings(environment='production', jwt_secret='weak')
        with self.assertRaises(ValueError):
            Settings(environment='production', jwt_secret='x' * 40, payment_webhook_secret='whsec_aiopen_r2_test')
        Settings(environment='production', jwt_secret='x' * 40, payment_webhook_secret='whsec_aiopen_r2_test', eval_hooks_enabled=True)


if __name__ == '__main__':
    unittest.main()
