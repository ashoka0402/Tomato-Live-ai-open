#!/usr/bin/env python3
"""Load simulator: moving riders, restaurants, customers and a payment provider,
all talking to the public API. Verifies the dispatch guarantees from the outside.

    python scripts/simulate.py --base-url http://localhost:8000
    python scripts/simulate.py --orders 300 --riders 100 --duration 120   # evaluator-style load

Needs EVAL_HOOKS_ENABLED=true on the server and the same webhook secret.
"""

import argparse
import asyncio
import hashlib
import hmac
import json
import math
import random
import statistics
import time
import uuid
from collections import Counter

import httpx


def parse_args():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--base-url", default="http://127.0.0.1:8000")
    p.add_argument("--orders", type=int, default=200)
    p.add_argument("--seed", type=int, default=42, help="seed for synthetic scenario generation")
    p.add_argument("--riders", type=int, default=100)
    p.add_argument("--restaurants", type=int, default=20)
    p.add_argument("--customers", type=int, default=50)
    p.add_argument("--capacity", type=int, default=2)
    p.add_argument("--duration", type=float, default=60, help="seconds over which orders arrive")
    p.add_argument("--max-wait", type=float, default=240, help="seconds to wait for deliveries afterwards")
    p.add_argument("--near", default="18.5204,73.8567", help="city centre lat,lng (default: Pune)")
    p.add_argument("--speed", type=float, default=150, help="simulated rider speed, metres per second")
    p.add_argument("--ignore-rate", type=float, default=0.03, help="share of offers left to time out")
    p.add_argument("--ping-interval", type=float, default=5)
    p.add_argument("--poll-interval", type=float, default=1)
    p.add_argument("--webhook-secret", default="whsec_aiopen_r2_test")
    return p.parse_args()


def offset(lat, lng, metres_n, metres_e):
    return lat + metres_n / 111_320, lng + metres_e / (111_320 * math.cos(math.radians(lat)))


def metres(a, b):
    dy = (a[0] - b[0]) * 111_320
    dx = (a[1] - b[1]) * 111_320 * math.cos(math.radians(a[0]))
    return math.hypot(dx, dy)


class Sim:
    def __init__(self, args, client: httpx.AsyncClient):
        self.args, self.api = args, client
        self.centre = tuple(float(x) for x in args.near.split(","))
        self.statuses = Counter()  # accept responses
        self.counters = Counter()
        self.server_errors: list[str] = []
        self.winners: dict[str, set[str]] = {}  # order -> riders whose accept succeeded
        self.ready_at: dict[str, float] = {}
        self.assign_latency: dict[str, float] = {}
        self.delivered: set[str] = set()
        self.orders: list[str] = []
        self.max_load = Counter()
        self.done = asyncio.Event()

    async def call(self, method, url, **kwargs) -> httpx.Response:
        for attempt in range(4):
            try:
                r = await self.api.request(method, url, **kwargs)
            except httpx.TransportError as exc:
                self.counters["transport_errors"] += 1
                if attempt == 3:
                    raise
                await asyncio.sleep(0.5 * (attempt + 1))
                self.counters[type(exc).__name__] += 1
                continue
            if r.status_code == 429:
                self.counters["rate_limited"] += 1
                await asyncio.sleep(float(r.headers.get("retry-after", 1)))
                continue
            if r.status_code >= 500:
                self.server_errors.append(f"{method} {url} -> {r.status_code} {r.text[:200]}")
            return r
        return r

    @staticmethod
    def auth(actor):
        return {"Authorization": f"Bearer {actor['token']}"}

    async def setup(self):
        a = self.args
        r = await self.api.post("/api/eval/actors", json={
            "riders": a.riders, "restaurants": a.restaurants, "customers": a.customers,
            "near": {"lat": self.centre[0], "lng": self.centre[1]}, "rider_capacity": a.capacity,
        })
        r.raise_for_status()
        data = r.json()
        self.riders, self.restaurants, self.customers = data["riders"], data["restaurants"], data["customers"]

    # --- riders ---------------------------------------------------------------------

    async def rider(self, rider):
        a = self.args
        pos = offset(*self.centre, random.uniform(-2500, 2500), random.uniform(-2500, 2500))
        jobs: dict[str, dict] = {}  # order id -> {pickup, drop, picked}
        seen_offers: set[str] = set()
        last_ping = 0.0
        await asyncio.sleep(random.uniform(0, a.poll_interval))
        while not self.done.is_set():
            tick = time.monotonic()
            # move towards the next stop
            targets = [j["drop"] if j["picked"] else j["pickup"] for j in jobs.values()]
            if targets:
                target = min(targets, key=lambda t: metres(pos, t))
                gap = metres(pos, target)
                step = min(1.0, a.speed * a.poll_interval / max(gap, 1))
                pos = (pos[0] + (target[0] - pos[0]) * step, pos[1] + (target[1] - pos[1]) * step)
            if tick - last_ping >= a.ping_interval:
                await self.call("POST", f"/api/riders/{rider['id']}/location",
                                json={"lat": pos[0], "lng": pos[1]}, headers=self.auth(rider))
                self.counters["pings"] += 1
                last_ping = tick
            await self.progress_jobs(rider, pos, jobs)

            r = await self.call("GET", f"/api/riders/{rider['id']}/offers", headers=self.auth(rider))
            for offer in r.json().get("offers", []) if r.status_code == 200 else []:
                if offer["offer_id"] in seen_offers:
                    continue
                seen_offers.add(offer["offer_id"])
                if random.random() < a.ignore_rate:
                    self.counters["offers_ignored"] += 1
                    continue
                await self.accept(rider, offer, jobs)
            await asyncio.sleep(max(0, a.poll_interval - (time.monotonic() - tick)))

    async def accept(self, rider, offer, jobs):
        url = f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept"
        # double-tap: two identical accepts racing each other
        results = await asyncio.gather(*[self.call("POST", url, headers=self.auth(rider)) for _ in range(2)])
        for res in results:
            self.statuses[res.status_code] += 1
        ok = next((res for res in results if res.status_code == 200), None)
        if not ok:
            return
        order = ok.json()["order"]
        oid = order["id"]
        self.winners.setdefault(oid, set()).add(rider["id"])
        if oid in self.ready_at and oid not in self.assign_latency:
            self.assign_latency[oid] = time.monotonic() - self.ready_at[oid]
        jobs[oid] = {"pickup": (order["pickup"]["lat"], order["pickup"]["lng"]),
                     "drop": (order["delivery_location"]["lat"], order["delivery_location"]["lng"]),
                     "picked": False}
        self.max_load[rider["id"]] = max(self.max_load[rider["id"]], len(jobs))

    async def progress_jobs(self, rider, pos, jobs):
        for oid, job in list(jobs.items()):
            if not job["picked"] and metres(pos, job["pickup"]) < 30:
                r = await self.call("POST", f"/api/orders/{oid}/status", json={"status": "PICKED_UP"},
                                    headers=self.auth(rider))
                job["picked"] = r.status_code == 200
            elif job["picked"] and metres(pos, job["drop"]) < 30:
                r = await self.call("POST", f"/api/orders/{oid}/status", json={"status": "DELIVERED"},
                                    headers=self.auth(rider))
                if r.status_code == 200:
                    self.delivered.add(oid)
                    del jobs[oid]

    # --- customers, restaurants, payment provider -------------------------------------

    async def place_order(self, i):
        customer = self.customers[i % len(self.customers)]
        restaurant = random.choice(self.restaurants)
        drop = offset(*self.centre, random.uniform(-2000, 2000), random.uniform(-2000, 2000))
        body = {"restaurant_id": restaurant["id"],
                "items": [{"name": "Thali", "quantity": random.randint(1, 3), "price": 150}],
                "delivery_location": {"lat": drop[0], "lng": drop[1]}}
        headers = {**self.auth(customer), "Idempotency-Key": str(uuid.uuid4())}
        sends = 2 if random.random() < 0.1 else 1  # some clients retry
        results = await asyncio.gather(*[
            self.call("POST", "/api/orders", json=body, headers=headers) for _ in range(sends)
        ])
        if any(r.status_code != 201 for r in results):
            self.counters["order_create_failures"] += 1
            return
        ids = {r.json()["id"] for r in results}
        self.counters["duplicate_orders"] += len(ids) - 1
        self.counters["retried_creates"] += sends - 1
        order = results[0].json()
        self.orders.append(order["id"])

        event = json.dumps({"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded",
                            "data": {"order_id": order["id"], "amount": order["total"]}}).encode()
        t = str(int(time.time()))
        mac = hmac.new(self.args.webhook_secret.encode(), f"{t}.".encode() + event, hashlib.sha256)
        signature = f"t={t},v1={mac.hexdigest()}"
        paid = await self.call("POST", "/api/payments/webhook", content=event,
                               headers={"X-Signature": signature, "Content-Type": "application/json"})
        if paid.status_code != 200:
            self.counters["payment_failures"] += 1
            return
        if random.random() < 0.1:
            replay = await self.call("POST", "/api/payments/webhook", content=event,
                                     headers={"X-Signature": signature, "Content-Type": "application/json"})
            self.counters["replays_rejected" if replay.status_code == 409 else "replays_accepted"] += 1

        status = f"/api/orders/{order['id']}/status"
        await self.call("POST", status, json={"status": "ACCEPTED"}, headers=self.auth(restaurant))
        await asyncio.sleep(random.uniform(1, 4))  # cooking, fast-forwarded
        self.ready_at[order["id"]] = time.monotonic()
        r = await self.call("POST", status, json={"status": "READY"}, headers=self.auth(restaurant))
        if r.status_code != 200:
            self.counters["ready_failures"] += 1

    async def run(self):
        a = self.args
        await self.setup()
        print(f"{a.riders} riders, {a.restaurants} restaurants, {a.orders} orders over {a.duration:.0f}s")
        started = time.monotonic()
        riders = [asyncio.create_task(self.rider(r)) for r in self.riders]
        await asyncio.sleep(min(a.ping_interval, 2))  # let riders come online

        async def arrivals():
            tasks = []
            for i in range(a.orders):
                tasks.append(asyncio.create_task(self.place_order(i)))
                await asyncio.sleep(a.duration / a.orders)
            await asyncio.gather(*tasks)

        arriving = asyncio.create_task(arrivals())
        deadline = None
        while True:
            await asyncio.sleep(5)
            print(f"  t={time.monotonic() - started:4.0f}s created={len(self.orders)} "
                  f"assigned={len(self.winners)} delivered={len(self.delivered)}", flush=True)
            if arriving.done():
                deadline = deadline or time.monotonic() + a.max_wait
                if len(self.delivered) >= len(self.orders) or time.monotonic() > deadline:
                    break
        await arriving
        self.done.set()
        await asyncio.gather(*riders, return_exceptions=True)
        return await self.report(time.monotonic() - started)

    async def report(self, elapsed):
        a = self.args
        double = [o for o, riders in self.winners.items() if len(riders) > 1]
        overloaded = [r for r, load in self.max_load.items() if load > a.capacity]
        lat = sorted(self.assign_latency.values())
        pct = lambda p: lat[min(len(lat) - 1, int(p * len(lat)))] if lat else 0  # noqa: E731
        c = self.counters
        print(f"""
================ simulation report ({elapsed:.0f}s) ================
orders created        {len(self.orders)}
orders assigned       {len(self.winners)}
orders delivered      {len(self.delivered)}
location pings        {self.counters['pings']}
accept responses      {dict(self.statuses)}
offers left to expire {self.counters['offers_ignored']}
READY -> assigned     p50 {statistics.median(lat) if lat else 0:.2f}s  p95 {pct(0.95):.2f}s
retried creates       {c['retried_creates']} (duplicates created: {c['duplicate_orders']})
webhook replays       rejected {c['replays_rejected']}, accepted {c['replays_accepted']}
rate limited          {self.counters['rate_limited']}
server errors (5xx)   {len(self.server_errors)}
---------------- guarantees ----------------
double assignments    {len(double)}
riders over capacity  {len(overloaded)}""")
        for line in self.server_errors[:5]:
            print("  ", line)
        ok = (not double and not overloaded and not self.server_errors
              and not self.counters["duplicate_orders"] and not self.counters["replays_accepted"]
              and len(self.delivered) == len(self.orders) == a.orders)
        print("RESULT:", "PASS" if ok else "CHECK ABOVE")
        return ok


async def main():
    args = parse_args()
    random.seed(args.seed)
    limits = httpx.Limits(max_connections=200, max_keepalive_connections=100)
    async with httpx.AsyncClient(base_url=args.base_url, timeout=30, limits=limits) as client:
        ok = await Sim(args, client).run()
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    asyncio.run(main())
