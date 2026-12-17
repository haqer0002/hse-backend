from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg

from observability.metrics import pool_in_use

DATABASE_URL = "postgresql://postgres:postgres@localhost:5435/hw"
_pool: asyncpg.Pool | None = None


class DatabaseUnavailable(ConnectionError):
    pass


@asynccontextmanager
async def connection_pool():
    global _pool
    async with asyncpg.create_pool(DATABASE_URL, min_size=0, max_size=10) as pool:
        _pool = pool
        try:
            yield
        finally:
            _pool = None


@asynccontextmanager
async def connect_db() -> AsyncIterator[asyncpg.Connection]:
    pool = _pool
    if pool is None:
        connection = await asyncpg.connect(DATABASE_URL)
        try:
            yield connection
        finally:
            await connection.close()
        return

    try:
        connection = await pool.acquire(timeout=0.3)
    except (OSError, asyncpg.PostgresError) as error:
        raise DatabaseUnavailable("PostgreSQL unavailable") from error
    try:
        with pool_in_use.track_inprogress():
            yield connection
    finally:
        await pool.release(connection)
