from redis.asyncio import Redis

REDIS_URL = "redis://127.0.0.1:6379/0"

# Пяти минут хватает для повторных запросов, а невостребованные результаты не копятся
TTL_SECONDS = 300


class PredictionCache:
    def __init__(self, client: Redis, prefix: str = "prediction") -> None:
        self.client = client
        self.prefix = prefix

    async def get(self, key: str) -> str | None:
        return await self.client.get(f"{self.prefix}:{key}")

    async def set(self, key: str, value: str) -> None:
        await self.client.set(f"{self.prefix}:{key}", value, ex=TTL_SECONDS)

    async def delete(self, *keys: str) -> None:
        await self.client.delete(*(f"{self.prefix}:{key}" for key in keys))


prediction_cache = PredictionCache(Redis.from_url(REDIS_URL, decode_responses=True))
