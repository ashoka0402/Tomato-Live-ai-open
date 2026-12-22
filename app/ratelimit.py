"""Token-bucket rate limiting in Redis, so limits hold across instances.

Limits are per user (from the JWT) or per IP for anonymous routes. They are set well
above normal use: riders ping every 5 s, the load test sends ~3 orders/s.
"""

from dataclasses import dataclass

from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials

from app.context import Ctx
from app.errors import AppError
from app.security import bearer, decode_token

# Uses the Redis clock so every instance agrees. Returns {allowed, retry_after_seconds}.
_TOKEN_BUCKET = """
local rate, burst = tonumber(ARGV[1]), tonumber(ARGV[2])
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local state = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(state[1]) or burst
local ts = tonumber(state[2]) or now
tokens = math.min(burst, tokens + (now - ts) * rate)
local allowed = 0
if tokens >= 1 then
  tokens = tokens - 1
  allowed = 1
end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(now))
redis.call('PEXPIRE', KEYS[1], math.ceil(burst / rate * 1000) + 1000)
return {allowed, allowed == 1 and 0 or math.ceil((1 - tokens) / rate)}
"""


@dataclass(frozen=True)
class Limit:
    name: str
    per_second: float
    burst: int


AUTH = Limit("auth", per_second=0.5, burst=20)
ORDERS = Limit("orders", per_second=10, burst=100)
PINGS = Limit("pings", per_second=5, burst=30)
SUPPORT = Limit("support", per_second=0.5, burst=20)
EVAL_ACTORS = Limit("eval_actors", per_second=1, burst=15)


def rate_limit(limit: Limit):
    async def dependency(
        request: Request, ctx: Ctx, creds: HTTPAuthorizationCredentials | None = Depends(bearer)
    ) -> None:
        if not ctx.settings.rate_limit_enabled:
            return
        identity = request.client.host if request.client else "unknown"
        if creds:
            try:
                identity = decode_token(creds.credentials).id
            except AppError:
                pass  # a stale token must not block login; protected routes reject it themselves
        allowed, retry_after = await ctx.redis.eval(
            _TOKEN_BUCKET, 1, f"ratelimit:{limit.name}:{identity}", limit.per_second, limit.burst
        )
        if not allowed:
            raise AppError(
                429, "RATE_LIMITED", "Too many requests, slow down",
                headers={"Retry-After": str(max(1, int(retry_after)))},
            )

    return Depends(dependency)
