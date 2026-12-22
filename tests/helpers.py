import asyncio
import itertools
import json
import time
import uuid

import httpx

from app.payments.signature import sign

SECRET = "whsec_aiopen_r2_test"
_cells = itertools.count(1)


def auth(actor) -> dict:
    return {"Authorization": f"Bearer {actor['token']}"}


class World:
    """Actors placed around a unique spot, so tests never see each other's riders."""

    def __init__(self, api: httpx.AsyncClient, data: dict, lat: float, lng: float):
        self.api, self.lat, self.lng = api, lat, lng
        self.riders = data["riders"]
        self.restaurants = data["restaurants"]
        self.customers = data["customers"]

    @classmethod
    async def create(cls, api, riders=0, restaurants=1, customers=1, capacity=2) -> "World":
        n = next(_cells)
        lat, lng = 8.0 + (n % 40) * 0.5, 70.0 + (n // 40) * 0.5
        r = await api.post("/api/eval/actors", json={
            "riders": riders, "restaurants": restaurants, "customers": customers,
            "near": {"lat": lat, "lng": lng}, "rider_capacity": capacity,
        })
        r.raise_for_status()
        return cls(api, r.json(), lat, lng)

    async def ping(self, rider, meters_north: float = 0) -> None:
        r = await self.api.post(f"/api/riders/{rider['id']}/location",
                                json={"lat": self.lat + meters_north / 111_000, "lng": self.lng},
                                headers=auth(rider))
        assert r.status_code == 200, r.text

    async def order(self, customer=None, restaurant=None, key=None, **body) -> httpx.Response:
        customer = customer or self.customers[0]
        restaurant = restaurant or self.restaurants[0]
        body = {"restaurant_id": restaurant["id"],
                "items": [{"name": "Misal Pav", "quantity": 2, "price": 90}], **body}
        return await self.api.post("/api/orders", json=body,
                                   headers={**auth(customer), "Idempotency-Key": key or str(uuid.uuid4())})

    async def webhook(self, event: dict, signature: str | None = None) -> httpx.Response:
        raw = json.dumps(event).encode()
        return await self.api.post("/api/payments/webhook", content=raw,
                                   headers={"X-Signature": signature or sign(SECRET, raw),
                                            "Content-Type": "application/json"})

    async def pay(self, order: dict) -> None:
        r = await self.webhook({"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded",
                                "data": {"order_id": order["id"], "amount": order["total"]}})
        assert r.status_code == 200, r.text

    async def status(self, order_id: str, actor, status: str) -> httpx.Response:
        return await self.api.post(f"/api/orders/{order_id}/status", json={"status": status},
                                   headers=auth(actor))

    async def placed_and_paid(self, **kwargs) -> dict:
        r = await self.order(**kwargs)
        assert r.status_code == 201, r.text
        await self.pay(r.json())
        return r.json()

    async def ready_order(self, restaurant=None, **kwargs) -> dict:
        restaurant = restaurant or self.restaurants[0]
        order = await self.placed_and_paid(restaurant=restaurant, **kwargs)
        for step in ("ACCEPTED", "READY"):
            r = await self.status(order["id"], restaurant, step)
            assert r.status_code == 200, r.text
        return order

    async def offers(self, rider) -> list[dict]:
        r = await self.api.get(f"/api/riders/{rider['id']}/offers", headers=auth(rider))
        assert r.status_code == 200, r.text
        return r.json()["offers"]

    async def wait_offer(self, rider, order_id: str | None = None, within: float = 5) -> dict:
        deadline = time.monotonic() + within
        while time.monotonic() < deadline:
            for offer in await self.offers(rider):
                if order_id is None or offer["order_id"] == order_id:
                    return offer
            await asyncio.sleep(0.05)
        raise AssertionError(f"rider {rider['id']} got no offer within {within}s")

    async def accept(self, rider, offer_id: str) -> httpx.Response:
        return await self.api.post(f"/api/riders/{rider['id']}/offers/{offer_id}/accept",
                                   headers=auth(rider))

    async def get(self, order_id: str, actor) -> dict:
        r = await self.api.get(f"/api/orders/{order_id}", headers=auth(actor))
        assert r.status_code == 200, r.text
        return r.json()

    async def admin_headers(self) -> dict:
        r = await self.api.post("/api/auth/login",
                                json={"email": "ops@tomato.test", "password": "ops-password-123"})
        r.raise_for_status()
        return {"Authorization": f"Bearer {r.json()['token']}"}
