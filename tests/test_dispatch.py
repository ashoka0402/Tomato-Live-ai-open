"""Dispatch: ordering, timeouts and the races that must never double-assign."""

import asyncio
import random

from app.dispatch import service as dispatch
from tests.helpers import auth


async def assert_invariants(w):
    r = await w.api.get("/api/admin/invariants", headers=await w.admin_headers())
    assert r.json()["ok"], r.json()


async def test_offers_nearest_rider_first_then_next_after_timeout(world):
    w = await world(riders=3)
    near, middle, far = w.riders
    await w.ping(far, 3000)
    await w.ping(near, 100)
    await w.ping(middle, 800)
    order = await w.ready_order()

    first = await w.wait_offer(near, order["id"], within=3)
    assert await w.offers(middle) == [] and await w.offers(far) == []

    second = await w.wait_offer(middle, order["id"], within=5)  # after the 1.5 s timeout
    late = await w.accept(near, first["offer_id"])
    assert late.status_code == 409
    assert late.json()["error"]["code"] == "OFFER_EXPIRED"

    ok = await w.accept(middle, second["offer_id"])
    assert ok.status_code == 200
    assert (await w.get(order["id"], w.customers[0]))["rider_id"] == middle["id"]
    await assert_invariants(w)


async def test_reject_moves_on_immediately(world):
    w = await world(riders=2)
    a, b = w.riders
    await w.ping(a, 100)
    await w.ping(b, 500)
    order = await w.ready_order()
    offer = await w.wait_offer(a, order["id"])
    r = await w.api.post(f"/api/riders/{a['id']}/offers/{offer['offer_id']}/reject", headers=auth(a))
    assert r.status_code == 200
    await w.wait_offer(b, order["id"], within=1)


async def test_offline_riders_are_never_offered(world):
    w = await world(riders=2)
    silent, live = w.riders
    await w.ping(silent, 50)
    await asyncio.sleep(3.2)  # offline threshold is 3 s in tests
    await w.ping(live, 2000)
    order = await w.ready_order()
    await w.wait_offer(live, order["id"])
    assert await w.offers(silent) == []


async def test_parallel_load_never_double_assigns_or_overbooks(world, ctx):
    """12 riders x capacity 2 = 24 slots, 40 orders READY at once, every rider accepts
    every offer twice in parallel."""
    w = await world(riders=12, restaurants=4, customers=6)
    for rider in w.riders:
        await w.ping(rider, random.uniform(-800, 800))
    orders = await asyncio.gather(*[
        w.placed_and_paid(customer=w.customers[i % 6], restaurant=w.restaurants[i % 4]) for i in range(40)
    ])
    for i, o in enumerate(orders):
        assert (await w.status(o["id"], w.restaurants[i % 4], "ACCEPTED")).status_code == 200
    ready = await asyncio.gather(*[
        w.status(o["id"], w.restaurants[i % 4], "READY") for i, o in enumerate(orders)
    ])
    assert all(r.status_code == 200 for r in ready)

    winners: dict[str, set[str]] = {}

    async def greedy_rider(rider):
        for _ in range(30):
            offers = await w.offers(rider)
            attempts = [o for o in offers for _ in range(2)]  # double-tap every offer
            results = await asyncio.gather(*[w.accept(rider, o["offer_id"]) for o in attempts])
            for offer, res in zip(attempts, results, strict=True):
                assert res.status_code in (200, 409), res.text
                if res.status_code == 200:
                    winners.setdefault(offer["order_id"], set()).add(rider["id"])
            await asyncio.sleep(0.05)

    await asyncio.gather(*[greedy_rider(r) for r in w.riders])

    assert len(winners) == 24, f"expected every slot filled, got {len(winners)}"
    assert all(len(riders) == 1 for riders in winners.values()), "an order went to two riders"
    per_rider = await ctx.db.fetch(
        "SELECT rider_id, count(*) AS n FROM orders WHERE rider_id = ANY($1::text[]) GROUP BY rider_id",
        [r["id"] for r in w.riders],
    )
    assert max(row["n"] for row in per_rider) <= 2, "a rider exceeded capacity"
    await assert_invariants(w)


async def test_concurrent_dispatch_jobs_create_one_offer(world, ctx):
    w = await world(riders=5)
    for rider in w.riders:
        await w.ping(rider, random.uniform(0, 500))
    order = await w.ready_order()
    await asyncio.gather(*[dispatch.dispatch_order(ctx, order["id"]) for _ in range(30)])
    pending = await ctx.db.fetchval(
        "SELECT count(*) FROM offers WHERE order_id=$1 AND status='PENDING'", order["id"]
    )
    reserved = await ctx.db.fetchval(
        "SELECT sum(reserved) FROM riders WHERE id = ANY($1::text[])", [r["id"] for r in w.riders]
    )
    assert pending == 1 and reserved == 1


async def test_accept_racing_expiry_is_consistent(world, ctx):
    """Accept and timeout fire at the same instant; exactly one of them wins."""
    for _ in range(5):
        w = await world(riders=1)
        rider = w.riders[0]
        await w.ping(rider, 100)
        order = await w.ready_order()
        offer = await w.wait_offer(rider, order["id"])
        await ctx.db.execute(
            "UPDATE offers SET expires_at = clock_timestamp() + interval '20 milliseconds' WHERE id=$1",
            offer["offer_id"],
        )
        await asyncio.sleep(0.015)
        accepted, _expired = await asyncio.gather(
            w.accept(rider, offer["offer_id"]), dispatch.expire_offer(ctx, offer["offer_id"])
        )
        row = await ctx.db.fetchrow(
            "SELECT o.rider_id, f.status, r.active_load, r.reserved FROM offers f "
            "JOIN orders o ON o.id=f.order_id JOIN riders r ON r.id=f.rider_id WHERE f.id=$1",
            offer["offer_id"],
        )
        if accepted.status_code == 200:
            assert (row["status"], row["rider_id"], row["active_load"]) == ("ACCEPTED", rider["id"], 1)
        else:
            assert accepted.status_code == 409
            assert (row["status"], row["rider_id"], row["active_load"]) == ("EXPIRED", None, 0)
        assert row["reserved"] in (0, 1)  # 1 only if it was re-offered after cooldown
        await assert_invariants(w)


async def test_cancel_while_offered_releases_the_rider(world, ctx):
    w = await world(riders=1, capacity=1)
    rider = w.riders[0]
    await w.ping(rider, 100)
    order = await w.ready_order()
    offer = await w.wait_offer(rider, order["id"])
    admin = await w.admin_headers()
    r = await w.api.post(f"/api/orders/{order['id']}/status", json={"status": "CANCELLED"}, headers=admin)
    assert r.status_code == 200
    assert r.json()["payment_status"] == "REFUND_REQUIRED"
    late = await w.accept(rider, offer["offer_id"])
    assert late.status_code == 409
    assert await ctx.db.fetchval("SELECT reserved + active_load FROM riders WHERE id=$1", rider["id"]) == 0


async def test_batches_two_nearby_drops_onto_one_route(world):
    w = await world(riders=2, customers=2)
    near, other = w.riders
    await w.ping(near, 200)
    await w.ping(other, 600)
    drop = {"lat": w.lat + 0.015, "lng": w.lng}
    first = await w.ready_order(customer=w.customers[0], delivery_location=drop)
    offer1 = await w.wait_offer(near, first["id"])
    assert (await w.accept(near, offer1["offer_id"])).status_code == 200

    second = await w.ready_order(
        customer=w.customers[1], delivery_location={"lat": drop["lat"] + 0.002, "lng": w.lng}
    )
    offer2 = await w.wait_offer(near, second["id"])
    assert (await w.accept(near, offer2["offer_id"])).status_code == 200

    route = (await w.api.get(f"/api/riders/{near['id']}/route", headers=auth(near))).json()["stops"]
    assert [s["type"] for s in route] == ["pickup", "pickup", "drop", "drop"]

    third = await w.ready_order()
    await w.wait_offer(other, third["id"])  # the batched rider is now full
    await assert_invariants(w)


async def test_surge_widens_the_search_radius(world):
    w = await world(riders=1)
    far = w.riders[0]
    await w.ping(far, 6500)  # outside the 5 km radius, inside the 8 km surge radius
    await w.ready_order()
    await asyncio.sleep(0.8)
    assert await w.offers(far) == []  # one waiting order is not a surge

    await w.ping(far, 6500)
    await asyncio.gather(*[w.ready_order() for _ in range(5)])
    await w.ping(far, 6500)
    surge = await w.api.get("/api/surge", params={"lat": w.lat, "lng": w.lng}, headers=auth(far))
    await w.wait_offer(far, within=3)
    assert surge.status_code == 200, surge.text
