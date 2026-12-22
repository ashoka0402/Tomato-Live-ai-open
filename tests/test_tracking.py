"""SSE events arrive in order and the ETA shrinks as the rider approaches."""

import asyncio
import json

from tests.helpers import auth


async def read_events(api, url, headers, events: list, ready: asyncio.Event):
    async with api.stream("GET", url, headers=headers) as response:
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/event-stream")
        name = None
        async for line in response.aiter_lines():
            if line.startswith("event: "):
                name = line[7:]
            elif line.startswith("data: "):
                events.append((name, json.loads(line[6:])))
                ready.set()
                if name == "end":
                    return


async def test_live_location_status_and_eta(world):
    w = await world(riders=1)
    rider, customer = w.riders[0], w.customers[0]
    drop = {"lat": w.lat + 0.02, "lng": w.lng}
    order = await w.placed_and_paid(delivery_location=drop)

    events, ready = [], asyncio.Event()
    # EventSource-style auth via query string
    listener = asyncio.create_task(read_events(
        w.api, f"/api/orders/{order['id']}/track?token={customer['token']}", {}, events, ready))
    await asyncio.wait_for(ready.wait(), 5)

    await w.status(order["id"], w.restaurants[0], "ACCEPTED")
    await w.ping(rider, 500)
    await w.status(order["id"], w.restaurants[0], "READY")
    offer = await w.wait_offer(rider, order["id"])
    await w.accept(rider, offer["offer_id"])
    await w.ping(rider, 0)
    await w.status(order["id"], rider, "PICKED_UP")
    for meters in (500, 1300, 2000):
        await w.ping(rider, meters)
    await w.status(order["id"], rider, "DELIVERED")
    await asyncio.wait_for(listener, 5)

    names = [n for n, _ in events]
    assert names[0] == "snapshot" and names[-1] == "end"
    assert "assigned" in names and "location" in names
    statuses = [d["status"] for n, d in events if n == "status"]
    assert statuses == ["ACCEPTED", "READY", "PICKED_UP", "DELIVERED"]
    after_pickup = [d["eta_seconds"] for n, d in events if n == "location" and d["status"] == "PICKED_UP"]
    assert len(after_pickup) == 3 and after_pickup == sorted(after_pickup, reverse=True)
    assert all("lat" in d for n, d in events if n == "location")


async def test_tracking_is_private(world):
    w = await world(customers=2)
    order = (await w.order(customer=w.customers[0])).json()
    r = await w.api.get(f"/api/orders/{order['id']}/track", headers=auth(w.customers[1]))
    assert r.status_code == 403
    assert (await w.api.get(f"/api/orders/{order['id']}/track")).status_code == 401


async def test_subscriber_is_told_when_the_rider_goes_silent(world):
    w = await world(riders=1)
    rider, customer = w.riders[0], w.customers[0]
    await w.ping(rider, 100)
    order = await w.ready_order()
    offer = await w.wait_offer(rider, order["id"])
    await w.accept(rider, offer["offer_id"])

    events, ready = [], asyncio.Event()
    listener = asyncio.create_task(
        read_events(w.api, f"/api/orders/{order['id']}/track", auth(customer), events, ready))
    await asyncio.wait_for(ready.wait(), 5)
    for _ in range(100):  # offline threshold is 3 s in tests
        if any(name == "rider_offline" for name, _ in events):
            break
        await asyncio.sleep(0.1)
    listener.cancel()
    assert any(name == "rider_offline" for name, _ in events), [name for name, _ in events]
    status = await w.api.get(f"/api/riders/{rider['id']}", headers=auth(rider))
    assert status.json()["online"] is False


async def test_older_committed_state_cannot_overwrite_tracking(world, ctx):
    from app.tracking.events import cache_order, track_key
    w = await world()
    order = await w.placed_and_paid()
    old = await ctx.db.fetchrow("SELECT * FROM orders WHERE id=$1", order["id"])
    await w.status(order["id"], w.restaurants[0], "ACCEPTED")
    assert not await cache_order(ctx, old)
    cached = await ctx.redis.hgetall(track_key(order["id"]))
    assert cached["status"] == "ACCEPTED" and int(cached["version"]) > old["version"]


async def test_unassigned_rider_cannot_open_tracking(world):
    w = await world(riders=1)
    rider = w.riders[0]
    await w.ping(rider, 100)
    order = await w.ready_order()
    await w.wait_offer(rider, order["id"])
    result = await w.api.get(f"/api/orders/{order['id']}/track", headers=auth(rider))
    assert result.status_code == 403
