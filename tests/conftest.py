"""Integration tests run the real app (uvicorn + worker) against real Postgres and Redis.

    TEST_DATABASE_URL=postgresql://postgres:postgres@localhost:5432/tomato_test \
    TEST_REDIS_URL=redis://localhost:6379/15 pytest

WARNING: the test database is wiped.
"""

import asyncio
import os
import socket

os.environ["DATABASE_URL"] = os.environ.get(
    "TEST_DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/tomato_test"
)
os.environ["REDIS_URL"] = os.environ.get("TEST_REDIS_URL", "redis://localhost:6379/15")
os.environ.update(
    EVAL_HOOKS_ENABLED="true",
    PAYMENT_WEBHOOK_SECRET="whsec_aiopen_r2_test",
    JWT_SECRET="test-secret-test-secret-test-secret-0123",
    OFFER_TIMEOUT_SECONDS="1.5",
    DISPATCH_RETRY_SECONDS="0.3",
    RIDER_OFFLINE_SECONDS="3",
    SWEEP_INTERVAL_SECONDS="1",
    ADMIN_EMAIL="ops@tomato.test",
    ADMIN_PASSWORD="ops-password-123",
    LLM_API_KEY="",
    RUN_WORKER="true",
)

import asyncpg  # noqa: E402
import httpx  # noqa: E402
import pytest_asyncio  # noqa: E402
import redis.asyncio as redis  # noqa: E402
import uvicorn  # noqa: E402

from app.main import app  # noqa: E402
from tests.helpers import World  # noqa: E402


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest_asyncio.fixture(scope="session")
async def server():
    dsn = os.environ["DATABASE_URL"]
    assert "test" in dsn.rsplit("/", 1)[-1], "refusing to wipe a database whose name lacks 'test'"
    conn = await asyncpg.connect(dsn)
    await conn.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    await conn.close()
    r = redis.from_url(os.environ["REDIS_URL"])
    await r.flushdb()
    await r.aclose()

    port = _free_port()
    srv = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning",
                                        timeout_graceful_shutdown=1))
    task = asyncio.create_task(srv.serve())
    while not srv.started:
        if task.done():
            task.result()  # surface startup errors
        await asyncio.sleep(0.05)
    yield f"http://127.0.0.1:{port}"
    srv.should_exit = True
    await task


@pytest_asyncio.fixture
async def api(server):
    limits = httpx.Limits(max_connections=200, max_keepalive_connections=50)
    async with httpx.AsyncClient(base_url=server, timeout=20, limits=limits) as client:
        yield client


@pytest_asyncio.fixture
async def ctx(server):
    return app.state.ctx


@pytest_asyncio.fixture(autouse=True)
async def isolate(server):
    """Close out whatever a test left behind so it cannot affect the next one."""
    yield
    c = app.state.ctx
    async with c.db.tx() as conn:
        await conn.execute("UPDATE offers SET status='CANCELLED' WHERE status='PENDING'")
        await conn.execute(
            "UPDATE orders SET status='CANCELLED' WHERE status NOT IN ('DELIVERED','CANCELLED')"
        )
        await conn.execute("UPDATE riders SET reserved=0, active_load=0")
    await c.redis.flushdb()
    await c.queue.ensure_group()


@pytest_asyncio.fixture
async def world(api):
    async def make(**kwargs) -> World:
        return await World.create(api, **kwargs)

    return make
