import asyncio
import json
import logging
from contextlib import asynccontextmanager
from pathlib import Path

import asyncpg

log = logging.getLogger("tomato.db")
SCHEMA = (Path(__file__).parent / "schema.sql").read_text()


async def _keep_session(conn: asyncpg.Connection) -> None:
    """Skip asyncpg's RESET round trip on release: no session state is ever set
    (locks and settings are all transaction-scoped)."""


async def _init_connection(conn: asyncpg.Connection) -> None:
    await conn.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")


class Database:
    def __init__(self, pool: asyncpg.Pool):
        self.pool = pool

    @classmethod
    async def connect(cls, dsn: str, max_size: int, attempts: int = 30) -> "Database":
        for attempt in range(1, attempts + 1):
            try:
                pool = await asyncpg.create_pool(
                    dsn, min_size=1, max_size=max_size, init=_init_connection, command_timeout=15,
                    reset=_keep_session,
                )
                return cls(pool)
            except (OSError, asyncpg.PostgresError) as exc:  # database still booting
                if attempt == attempts:
                    raise
                log.warning("database not ready (%s), retry %d/%d", exc, attempt, attempts)
                await asyncio.sleep(1)
        raise RuntimeError("unreachable")

    async def migrate(self) -> None:
        async with self.tx() as conn:
            # Serialise concurrent boots (several instances starting at once).
            await conn.execute("SELECT pg_advisory_xact_lock(727274)")
            await conn.execute(SCHEMA)

    @asynccontextmanager
    async def tx(self):
        """A READ COMMITTED transaction. Callers take row locks explicitly."""
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                yield conn

    async def fetch(self, sql: str, *args):
        return await self.pool.fetch(sql, *args)

    async def fetchrow(self, sql: str, *args):
        return await self.pool.fetchrow(sql, *args)

    async def fetchval(self, sql: str, *args):
        return await self.pool.fetchval(sql, *args)

    async def execute(self, sql: str, *args):
        return await self.pool.execute(sql, *args)

    async def close(self) -> None:
        await self.pool.close()
