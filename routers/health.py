import asyncio

import asyncpg
from fastapi import APIRouter
from fastapi.responses import JSONResponse
from redis.exceptions import RedisError

import database
from cache import prediction_cache

router = APIRouter(prefix="/health")


@router.get("/live")
async def live():
    return {"status": "ok"}


@router.get("/ready")
async def ready():
    try:
        async with database.connect_db() as connection:
            await connection.fetchval("SELECT 1", timeout=0.5)
    except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError):
        return JSONResponse({"status": "unavailable", "dependency": "postgres"}, status_code=503)

    try:
        async with asyncio.timeout(0.3):
            await prediction_cache.client.ping()
    except (RedisError, OSError):
        return {"status": "degraded", "dependency": "redis"}
    return {"status": "ok"}
