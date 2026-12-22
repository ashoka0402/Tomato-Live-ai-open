from typing import Literal

import asyncpg
from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field, model_validator

from app.context import Context, Ctx
from app.errors import ERROR_RESPONSES, AppError
from app.ids import new_id
from app.ratelimit import AUTH, rate_limit
from app.security import Principal, create_token, current_user, hash_password, verify_password

router = APIRouter(prefix="/api/auth", tags=["auth"], responses=ERROR_RESPONSES)

_PREFIX = {"customer": "cus", "restaurant": "rst", "rider": "rdr", "admin": "adm"}
EMAIL_PATTERN = r"^[^@\s]+@[^@\s]+\.[^@\s]+$"


class RegisterIn(BaseModel):
    role: Literal["customer", "restaurant", "rider"]
    name: str = Field(min_length=1, max_length=100)
    email: str = Field(max_length=200, pattern=EMAIL_PATTERN)
    password: str = Field(min_length=8, max_length=128)
    lat: float | None = Field(None, ge=-85, le=85, description="Required for restaurants (pickup point)")
    lng: float | None = Field(None, ge=-180, le=180)
    capacity: int | None = Field(None, ge=1, le=10, description="Riders only; default 2")

    @model_validator(mode="after")
    def _restaurant_needs_location(self):
        if (self.lat is None) != (self.lng is None):
            raise ValueError("provide both lat and lng, or neither")
        if self.role == "restaurant" and (self.lat is None or self.lng is None):
            raise ValueError("restaurants must provide lat and lng")
        return self


class LoginIn(BaseModel):
    email: str = Field(max_length=200)
    password: str = Field(max_length=128)


class UserOut(BaseModel):
    id: str
    role: str
    name: str
    email: str | None = None


class AuthOut(BaseModel):
    token: str
    user: UserOut


async def create_user(
    ctx: Context, role: str, name: str, email: str, password: str, lat=None, lng=None, capacity=None
) -> UserOut:
    user_id = new_id(_PREFIX[role])
    password_hash = await hash_password(password)
    try:
        async with ctx.db.tx() as conn:
            await conn.execute(
                "INSERT INTO users (id, role, name, email, password_hash, lat, lng) "
                "VALUES ($1,$2,$3,$4,$5,$6,$7)",
                user_id, role, name, email.lower(), password_hash, lat, lng,
            )
            if role == "rider":
                await conn.execute("INSERT INTO riders (id, capacity) VALUES ($1,$2)", user_id, capacity or 2)
    except asyncpg.UniqueViolationError:
        raise AppError(409, "EMAIL_TAKEN", "An account with this email already exists") from None
    return UserOut(id=user_id, role=role, name=name, email=email.lower())


async def seed_admin(ctx: Context) -> None:
    s = ctx.settings
    if not (s.admin_email and s.admin_password):
        return
    role = await ctx.db.fetchval("SELECT role FROM users WHERE email = $1", s.admin_email.lower())
    if role and role != "admin":
        raise RuntimeError("Seed admin email is already used by a non-admin account")
    if not role:
        try:
            await create_user(ctx, "admin", "Admin", s.admin_email, s.admin_password)
        except AppError:
            pass  # another instance created it first


@router.post("/register", response_model=AuthOut, status_code=201, summary="Create an account",
             dependencies=[rate_limit(AUTH)])
async def register(body: RegisterIn, ctx: Ctx):
    if ctx.settings.admin_email and body.email.lower() == ctx.settings.admin_email.lower():
        raise AppError(409, "EMAIL_TAKEN", "An account with this email already exists")
    user = await create_user(
        ctx, body.role, body.name, body.email, body.password, body.lat, body.lng, body.capacity
    )
    return AuthOut(token=create_token(user.id, user.role), user=user)


@router.post("/login", response_model=AuthOut, summary="Exchange email + password for a JWT",
             dependencies=[rate_limit(AUTH)])
async def login(body: LoginIn, ctx: Ctx):
    row = await ctx.db.fetchrow(
        "SELECT id, role, name, email, password_hash FROM users WHERE email = $1", body.email.lower()
    )
    if not row or not row["password_hash"] or not await verify_password(row["password_hash"], body.password):
        raise AppError(401, "INVALID_CREDENTIALS", "Wrong email or password")
    user = UserOut(id=row["id"], role=row["role"], name=row["name"], email=row["email"])
    return AuthOut(token=create_token(user.id, user.role), user=user)


@router.get("/me", response_model=UserOut, summary="The caller's profile")
async def me(ctx: Ctx, principal: Principal = Depends(current_user)):
    row = await ctx.db.fetchrow("SELECT id, role, name, email FROM users WHERE id = $1", principal.id)
    if not row:
        raise AppError(404, "USER_NOT_FOUND", "User no longer exists")
    return UserOut(**dict(row))
