"""JWT auth and role checks. Tokens are stateless, so hot paths (location pings)
never touch the database to authenticate."""

import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import jwt
from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerificationError
from fastapi import Depends, Query
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from app.config import get_settings
from app.errors import AppError

ROLES = ("customer", "restaurant", "rider", "admin")
_BEARER_HEADERS = {"WWW-Authenticate": "Bearer"}


@dataclass(frozen=True)
class Principal:
    id: str
    role: str


def create_token(user_id: str, role: str) -> str:
    s = get_settings()
    now = datetime.now(UTC)
    claims = {"sub": user_id, "role": role, "iat": now, "exp": now + timedelta(hours=s.jwt_ttl_hours)}
    return jwt.encode(claims, s.jwt_secret, algorithm="HS256")


def decode_token(token: str) -> Principal:
    if len(token) > 4096:
        raise AppError(401, "UNAUTHORIZED", "Invalid token", headers=_BEARER_HEADERS)
    try:
        claims = jwt.decode(
            token,
            get_settings().jwt_secret,
            algorithms=["HS256"],
            options={"require": ["sub", "role", "exp"]},
        )
    except jwt.ExpiredSignatureError:
        raise AppError(401, "TOKEN_EXPIRED", "Token has expired", headers=_BEARER_HEADERS) from None
    except jwt.InvalidTokenError:
        raise AppError(401, "UNAUTHORIZED", "Invalid token", headers=_BEARER_HEADERS) from None
    if not isinstance(claims["sub"], str) or not claims["sub"] or claims["role"] not in ROLES:
        raise AppError(401, "UNAUTHORIZED", "Invalid token", headers=_BEARER_HEADERS)
    return Principal(id=claims["sub"], role=claims["role"])


bearer = HTTPBearer(auto_error=False, description="JWT from /api/auth/login or /api/eval/actors")


async def current_user(creds: HTTPAuthorizationCredentials | None = Depends(bearer)) -> Principal:
    if creds is None:
        raise AppError(401, "UNAUTHORIZED", "Missing bearer token", headers=_BEARER_HEADERS)
    return decode_token(creds.credentials)


async def stream_user(
    creds: HTTPAuthorizationCredentials | None = Depends(bearer),
    token: str | None = Query(None, description="JWT, for browser EventSource which cannot set headers"),
) -> Principal:
    if creds is None and token:
        return decode_token(token)
    return await current_user(creds)


def require_roles(*roles: str):
    async def dependency(user: Principal = Depends(current_user)) -> Principal:
        if user.role not in roles:
            raise AppError(403, "FORBIDDEN", f"Requires role: {' or '.join(roles)}")
        return user

    return dependency


# OWASP minimum parameters; hashing runs in a thread so it never blocks the event loop.
_hasher = PasswordHasher(time_cost=2, memory_cost=19456, parallelism=1)


async def hash_password(password: str) -> str:
    return await asyncio.to_thread(_hasher.hash, password)


async def verify_password(password_hash: str, password: str) -> bool:
    try:
        return await asyncio.to_thread(_hasher.verify, password_hash, password)
    except (VerificationError, InvalidHashError):
        return False
