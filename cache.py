import asyncio
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import RedisError

from observability.metrics import cache_requests
from observability.tracing import logger

REDIS_URL = "redis://127.0.0.1:6379/0"
GENERATION_DIR = Path("logs")

# Пяти минут хватает для повторных запросов, а невостребованные результаты не копятся
TTL_SECONDS = 300


@contextmanager
def cache_operation(operation: str):
    try:
        yield
    except (RedisError, OSError, UnicodeDecodeError) as error:
        cache_requests.labels("error").inc()
        logger.warning("Redis %s: %s", operation, error)


@dataclass(frozen=True)
class CacheKey:
    name: str


class PredictionCache:
    def __init__(self, client: Redis, prefix: str = "prediction") -> None:
        self.client = client
        self.prefix = prefix

    @property
    def generation_file(self) -> Path:
        return GENERATION_DIR / f"{self.prefix}.generation"

    def _namespace(self) -> str:
        try:
            return f"{self.prefix}:{self.generation_file.read_text()}"
        except FileNotFoundError:
            return self.prefix

    def _reset_namespace(self) -> None:
        # При сбое Redis API и воркер на одном хосте должны отказаться от старых ключей
        path = self.generation_file
        path.parent.mkdir(exist_ok=True)
        temporary = path.with_suffix(f".{uuid4().hex}")
        temporary.write_text(uuid4().hex)
        temporary.replace(path)

    async def resolve(self, key: str) -> CacheKey:
        # Фиксируем версию до чтения БД, чтобы запоздавший SET не отменил удаление
        prefix = await asyncio.to_thread(self._namespace)
        name = f"{prefix}:{key}"
        version = await self.client.get(f"{name}:version")
        return CacheKey(f"{name}:{version}" if version else name)

    async def get(self, key: str | CacheKey) -> str | None:
        if isinstance(key, str):
            key = await self.resolve(key)
        return await self.client.get(key.name)

    async def set(self, key: str | CacheKey, value: str) -> None:
        with cache_operation("SET"):
            if isinstance(key, str):
                key = await self.resolve(key)
            await self.client.set(key.name, value, ex=TTL_SECONDS)

    async def delete(self, *keys: str) -> None:
        with cache_operation("DEL"):
            prefix = await asyncio.to_thread(self._namespace)
            names = [f"{prefix}:{key}" for key in keys]
            async with self.client.pipeline() as pipe:
                for name in names:
                    pipe.set(f"{name}:version", uuid4().hex, ex=2 * TTL_SECONDS, get=True)
                versions = await pipe.execute()
            await self.client.delete(*(
                f"{name}:{old}" if old else name
                for name, old in zip(names, versions)
            ))
            return
        await asyncio.to_thread(self._reset_namespace)


prediction_cache = PredictionCache(
    Redis.from_url(
        REDIS_URL,
        decode_responses=True,
        socket_timeout=0.15,
        socket_connect_timeout=0.15,
        retry=Retry(NoBackoff(), retries=0),
    )
)
