import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app.auth.routes import router as auth_router
from app.auth.routes import seed_admin
from app.config import get_settings
from app.context import Context, Ctx
from app.db import Database
from app.errors import register_error_handlers
from app.evalhooks.routes import router as eval_router
from app.orders.routes import router as orders_router
from app.redis_client import create_redis

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

DESCRIPTION = """
Order dispatch and live tracking.

**Errors** always look like `{"error": {"code", "message", "details?"}}`.
"""


@asynccontextmanager
async def lifespan(app: FastAPI):
    s = get_settings()
    db = await Database.connect(s.database_url, s.db_pool_max)
    await db.migrate()
    r = create_redis(s.redis_url, s.redis_max_connections)
    await r.ping()
    ctx = Context(settings=s, db=db, redis=r)
    app.state.ctx = ctx
    await seed_admin(ctx)
    try:
        yield
    finally:
        await r.aclose()
        await db.close()


def create_app() -> FastAPI:
    s = get_settings()
    app = FastAPI(title="Tomato Live", version="1.0.0", description=DESCRIPTION, lifespan=lifespan)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=[o.strip() for o in s.cors_origins.split(",")],
        allow_methods=["*"],
        allow_headers=["*"],
        expose_headers=["Idempotent-Replayed", "Retry-After"],
    )
    register_error_handlers(app)

    app.include_router(auth_router)
    app.include_router(orders_router)
    if s.eval_hooks_enabled:
        app.include_router(eval_router)

    @app.get("/health", tags=["ops"], summary="Liveness + dependency check")
    async def health(ctx: Ctx):
        checks = {"database": False, "redis": False}
        try:
            checks["database"] = await ctx.db.fetchval("SELECT 1") == 1
            checks["redis"] = bool(await ctx.redis.ping())
        except Exception:  # report, don't crash the probe
            logging.getLogger("tomato.health").exception("health check failed")
        ok = all(checks.values())
        return JSONResponse({"status": "ok" if ok else "degraded", **checks}, status_code=200 if ok else 503)

    @app.get("/", include_in_schema=False)
    async def root():
        return {"service": "tomato-live", "docs": "/docs", "health": "/health"}

    return app


app = create_app()
