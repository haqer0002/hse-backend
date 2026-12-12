import json
from collections.abc import Awaitable, Callable

import database
from cache import PredictionCache, prediction_cache
from repositories.items import ItemRepository
from schemas.moderation import ModerationResult
from schemas.prediction import PredictRequest


class PredictionRepository:
    def __init__(self, cache: PredictionCache) -> None:
        self._cache = cache

    async def get_result(self, task_id: int) -> ModerationResult | None:
        key = f"task:{task_id}"
        cached = await self._cache.get(key)
        if cached is not None:
            return ModerationResult.model_validate_json(cached)

        async with database.connect_db() as connection, connection.transaction():
            row = await connection.fetchrow(
                """
                SELECT id AS task_id, status, is_violation, error_message
                FROM moderation_results
                WHERE id = $1 FOR SHARE
                """,
                task_id,
            )
            if row is None:
                return None

            result = ModerationResult(**row)
            await self._cache.set(key, result.model_dump_json())
            return result

    async def get_or_predict_item(
        self, item_id: int, predict: Callable[[PredictRequest], Awaitable[bool]]
    ) -> bool | None:
        key = f"item:{item_id}"
        cached = await self._cache.get(key)
        if cached is not None:
            return json.loads(cached)

        async with database.connect_db() as connection, connection.transaction():
            item = await ItemRepository(connection).get_for_prediction(item_id)
            if item is None:
                return None

            result = await predict(item)
            await self._cache.set(key, json.dumps(result))
            return result

    async def get_for_request(self, advertisement: PredictRequest) -> bool | None:
        cached = await self._cache.get(f"request:{advertisement.item_id}")
        if cached is not None:
            record = json.loads(cached)
            if record["input"] == advertisement.model_dump():
                return record["result"]
        return None

    async def save(self, advertisement: PredictRequest, result: bool) -> None:
        item_id = advertisement.item_id
        async with database.connect_db() as connection, connection.transaction():
            if await ItemRepository(connection).is_closed(item_id):
                return
            record = {"input": advertisement.model_dump(), "result": result}
            await self._cache.set(f"request:{item_id}", json.dumps(record))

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
