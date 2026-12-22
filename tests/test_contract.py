"""The published API contract: routes, eval-hook shapes and working OpenAPI docs."""

from tests.helpers import auth

CONTRACT = {
    ("post", "/api/orders"),
    ("post", "/api/orders/{order_id}/status"),
    ("post", "/api/riders/{rider_id}/location"),
    ("post", "/api/riders/{rider_id}/offers/{offer_id}/accept"),
    ("get", "/api/riders/{rider_id}/offers"),
    ("get", "/api/orders/{order_id}"),
    ("get", "/api/orders/{order_id}/track"),
    ("post", "/api/payments/webhook"),
    ("post", "/api/support/ask"),
    ("post", "/api/eval/actors"),
}


def _refs(node):
    if isinstance(node, dict):
        if "$ref" in node:
            yield node["$ref"]
        for value in node.values():
            yield from _refs(value)
    elif isinstance(node, list):
        for value in node:
            yield from _refs(value)


async def test_openapi_lists_the_contract_and_resolves(api):
    assert (await api.get("/docs")).status_code == 200
    spec = (await api.get("/openapi.json")).json()
    listed = {(method, path) for path, methods in spec["paths"].items() for method in methods}
    assert CONTRACT <= listed, CONTRACT - listed
    for ref in _refs(spec):
        node = spec
        for part in ref.removeprefix("#/").split("/"):
            assert part in node, f"unresolved {ref}"
            node = node[part]


async def test_eval_hook_shapes(api):
    r = await api.post("/api/eval/actors", json={
        "riders": 2, "restaurants": 1, "customers": 1,
        "near": {"lat": 18.52, "lng": 73.85}, "rider_capacity": 3,
    })
    data = r.json()
    assert r.status_code == 200
    assert [len(data[k]) for k in ("riders", "restaurants", "customers")] == [2, 1, 1]
    assert set(data["riders"][0]) == {"id", "token", "capacity"} and data["riders"][0]["capacity"] == 3
    assert set(data["restaurants"][0]) == set(data["customers"][0]) == {"id", "token"}
    rider = data["riders"][0]
    offers = await api.get(f"/api/riders/{rider['id']}/offers", headers=auth(rider))
    assert offers.json() == {"offers": []}


async def test_total_from_items_or_from_the_client(world):
    w = await world()
    priced = await w.order(items=[{"name": "a", "qty": 2, "price": 120}], total=1)
    assert priced.json()["total"] == 240  # priced items win over a client-sent total
    assert (await w.order(items=[{"name": "a"}], total=375.5)).json()["total"] == 375.5
    assert (await w.order(items=None, total=80)).json()["total"] == 80
