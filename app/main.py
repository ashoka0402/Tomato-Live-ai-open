import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from starlette.datastructures import MutableHeaders

from app.admin.routes import router as admin_router
from app.auth.routes import router as auth_router
from app.auth.routes import seed_admin
from app.bootstrap import build_context, close_context
from app.config import get_settings
from app.context import Ctx
from app.dispatch.routes import router as dispatch_router
from app.errors import error_response, register_error_handlers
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


class SecurityHeaders:
    """ASGI middleware: no response buffering, so SSE stays truly streaming."""
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        async def secure_send(message):
            if message["type"] == "http.response.start":
                headers = MutableHeaders(scope=message)
                headers["X-Content-Type-Options"] = "nosniff"
                headers["X-Frame-Options"] = "DENY"
                headers["Referrer-Policy"] = "no-referrer"
                if scope.get("path", "").startswith("/api/"):
                    headers["Cache-Control"] = "no-store"
                if scope.get("scheme") == "https":
                    headers["Strict-Transport-Security"] = "max-age=31536000"
            await send(message)
        # Bound the actual body, including chunked requests. GET/SSE is never buffered.
        if scope.get("type") == "http" and scope.get("method") == "POST" and scope.get("path", "").startswith("/api/"):
            limit = 64 * 1024 if scope["path"] == "/api/payments/webhook" else 256 * 1024
            body = bytearray()
            while True:
                event = await receive()
                if event["type"] == "http.disconnect":
                    return
                chunk = event.get("body", b"")
                if len(body) + len(chunk) > limit:
                    await error_response(413, "PAYLOAD_TOO_LARGE", "Request body too large")(scope, receive, secure_send)
                    return
                body.extend(chunk)
                if not event.get("more_body", False):
                    break
            sent = False
            async def bounded_receive():
                nonlocal sent
                if not sent:
                    sent = True
                    return {"type": "http.request", "body": bytes(body), "more_body": False}
                return await receive()
            await self.app(scope, bounded_receive, secure_send)
        else:
            await self.app(scope, receive, secure_send)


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
    app.add_middleware(SecurityHeaders)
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
