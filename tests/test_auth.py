import uuid

from tests.helpers import auth


async def test_register_login_and_roles(api):
    email = f"{uuid.uuid4().hex}@x.io"
    body = {"role": "customer", "name": "Asha", "email": email, "password": "password123"}
    created = await api.post("/api/auth/register", json=body)
    assert created.status_code == 201
    assert (await api.post("/api/auth/register", json=body)).json()["error"]["code"] == "EMAIL_TAKEN"
    login = await api.post("/api/auth/login", json={"email": email, "password": "password123"})
    token = {"token": login.json()["token"]}
    assert (await api.get("/api/auth/me", headers=auth(token))).json()["role"] == "customer"
    bad = await api.post("/api/auth/login", json={"email": email, "password": "wrong-password"})
    assert bad.status_code == 401
    assert (await api.post("/api/auth/register", json={**body, "role": "admin"})).status_code == 422


async def test_consistent_errors(api):
    for response, status in [
        (await api.get("/api/auth/me"), 401),
        (await api.get("/api/auth/me", headers={"Authorization": "Bearer nope"}), 401),
        (await api.get("/api/unknown"), 404),
        (await api.delete("/api/auth/login"), 405),
        (await api.post("/api/auth/login", content=b"{", headers={"Content-Type": "application/json"}), 400),
    ]:
        assert response.status_code == status
        assert set(response.json()["error"]) >= {"code", "message"}


async def test_riders_cannot_act_for_each_other(world):
    w = await world(riders=2)
    a, b = w.riders
    r = await w.api.post(f"/api/riders/{a['id']}/location", json={"lat": 1, "lng": 1}, headers=auth(b))
    assert r.status_code == 403
    r = await w.api.get(f"/api/riders/{a['id']}/offers", headers=auth(w.customers[0]))
    assert r.status_code == 403
    r = await w.api.post(f"/api/riders/{a['id']}/location", json={"lat": 100, "lng": 1}, headers=auth(a))
    assert r.status_code == 422


async def test_login_is_rate_limited(api):
    statuses = [(await api.post("/api/auth/login", json={"email": "no@x.io", "password": "x"})).status_code
                for _ in range(30)]
    assert 429 in statuses
