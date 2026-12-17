import json
from collections.abc import Awaitable, Callable
from typing import TypeVar

from pydantic import StrictBool, TypeAdapter, ValidationError

import database
from cache import CacheKey, PredictionCache, cache_operation, prediction_cache
from observability.metrics import cache_requests
from observability.tracing import logger
from repositories.items import ItemRepository
from schemas.moderation import ModerationResult
from schemas.prediction import CachedPrediction, PredictRequest

T = TypeVar("T")
cached_bool = TypeAdapter(StrictBool)


class PredictionRepository:
    def __init__(self, cache: PredictionCache) -> None:
        self._cache = cache

    async def _lookup(
        self, key: str, decode: Callable[[str], T | None]
    ) -> tuple[CacheKey | None, T | None]:
        with cache_operation("GET"):
            version = await self._cache.resolve(key)
            try:
                raw = await self._cache.get(version)
                cached = decode(raw) if raw is not None else None
            except (UnicodeDecodeError, ValidationError) as error:
                cache_requests.labels("error").inc()
                logger.warning("Повреждённая запись Redis %s: %s", key, type(error).__name__)
                return version, None
            cache_requests.labels("hit" if cached is not None else "miss").inc()
            return version, cached
        return None, None

    async def get_result(self, task_id: int) -> ModerationResult | None:
        name, cached = await self._lookup(f"task:{task_id}", ModerationResult.model_validate_json)
        if cached is not None:
            return cached

        async with database.connect_db() as connection:
            row = await connection.fetchrow(
                """
                SELECT id AS task_id, status, is_violation, error_message
                FROM moderation_results WHERE id = $1
                """,
                task_id,
            )
        if row is None:
            return None

        result = ModerationResult(**row)
        if name is not None:
            await self._cache.set(name, result.model_dump_json())
        return result

    async def get_or_predict_item(
        self, item_id: int, predict: Callable[[PredictRequest], Awaitable[bool]]
    ) -> bool | None:
        name, cached = await self._lookup(f"item:{item_id}", cached_bool.validate_json)
        if cached is not None:
            return cached

        async with database.connect_db() as connection:
            item = await ItemRepository(connection).get_for_prediction(item_id)
        if item is None:
            return None

        result = await predict(item)
        async with database.connect_db() as connection:
            if await ItemRepository(connection).is_closed(item_id):
                return None
        if name is not None:
            await self._cache.set(name, json.dumps(result))
        return result

    async def get_for_request(
        self, advertisement: PredictRequest
    ) -> tuple[CacheKey | None, bool | None]:
        def decode(raw: str) -> bool | None:
            record = CachedPrediction.model_validate_json(raw)
            if record.input == advertisement:
                return record.result
            return None

        return await self._lookup(f"request:{advertisement.item_id}", decode)

    async def save(self, name: CacheKey, advertisement: PredictRequest, result: bool) -> None:
        async with database.connect_db() as connection:
            if await ItemRepository(connection).is_closed(advertisement.item_id):
                return
        record = CachedPrediction(input=advertisement, result=result)
        await self._cache.set(name, record.model_dump_json())

    async def close(self, item_id: int) -> bool:
        async with database.connect_db() as connection, connection.transaction():
            task_ids = await ItemRepository(connection).close(item_id)
        if task_ids is None:
            return False

        await self._cache.delete(
            f"item:{item_id}",
            f"request:{item_id}",
            *(f"task:{task_id}" for task_id in task_ids),
        )
        return True


predictions = PredictionRepository(prediction_cache)
