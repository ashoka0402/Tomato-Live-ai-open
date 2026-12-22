import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app.admin.routes import router as admin_router
from app.auth.routes import router as auth_router
from app.auth.routes import seed_admin
from app.bootstrap import build_context, close_context
from app.config import get_settings
from app.context import Ctx
from app.dispatch.routes import router as dispatch_router
from app.errors import register_error_handlers
from app.evalhooks.routes import router as eval_router
from app.orders.routes import router as orders_router
from app.payments.routes import router as payments_router
from app.riders.routes import router as riders_router
from app.support.routes import router as support_router
from app.tracking.hub import EventHub
from app.tracking.routes import router as tracking_router
from app.worker import Worker

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

DESCRIPTION = """
Order dispatch and live tracking.

**Errors** always look like `{"error": {"code", "message", "details?"}}`.
"""


@asynccontextmanager
async def lifespan(app: FastAPI):
    ctx = await build_context()
    ctx.hub = EventHub(ctx.redis)
    await ctx.hub.start()
    app.state.ctx = ctx
    await seed_admin(ctx)
    worker = Worker(ctx) if ctx.settings.run_worker else None
    if worker:
        await worker.start()
    try:
        yield
    finally:
        if worker:
            await worker.stop()
        await ctx.hub.stop()
        await close_context(ctx)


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
    app.include_router(payments_router)
    app.include_router(riders_router)
    app.include_router(dispatch_router)
    app.include_router(tracking_router)
    app.include_router(support_router)
    app.include_router(admin_router)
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
