from uuid import UUID, uuid4

from asyncpg import Connection

from cache import PredictionCache, prediction_cache
from schemas.moderation import ModerationEvent

REQUESTS_TOPIC = "moderation.requests"


class ModerationRepository:
    def __init__(
        self, connection: Connection, cache: PredictionCache = prediction_cache
    ) -> None:
        self._connection = connection
        self._cache = cache

    async def create(self, item_id: int) -> int | None:
        async with self._connection.transaction():
            row = await self._connection.fetchrow(
                """
                INSERT INTO moderation_results (item_id)
                SELECT id FROM items WHERE id = $1 AND NOT is_closed FOR SHARE
                RETURNING id AS task_id, item_id, created_at
                """,
                item_id,
            )
            if row is None:
                return None

            event = ModerationEvent(event_id=uuid4(), **row)
            await self._connection.execute(
                """
                INSERT INTO outbox (event_id, topic, key, payload)
                VALUES ($1, $2, $3, $4)
                """,
                event.event_id,
                REQUESTS_TOPIC,
                str(item_id),
                event.model_dump_json(),
            )
            return event.task_id

    async def mark_processed(self, event_id: UUID) -> bool:
        inserted = await self._connection.fetchval(
            """
            INSERT INTO processed_events (event_id) VALUES ($1)
            ON CONFLICT DO NOTHING RETURNING event_id
            """,
            event_id,
        )
        return inserted is not None

    async def complete(self, event: ModerationEvent, result: bool) -> bool:
        task_id = await self._connection.fetchval(
            """
            UPDATE moderation_results
            SET status = 'completed', is_violation = $3, processed_at = now()
            WHERE id = $1 AND item_id = $2 AND status = 'pending'
            RETURNING id
            """,
            event.task_id,
            event.item_id,
            result,
        )
        if task_id is None:
            return False
        await self._cache.delete(f"task:{task_id}", f"item:{event.item_id}")
        return True

    async def fail(self, task_id: int, error: str) -> None:
        updated = await self._connection.fetchval(
            """
            UPDATE moderation_results
            SET status = 'failed', error_message = $2, processed_at = now()
            WHERE id = $1 AND status = 'pending'
            RETURNING id
            """,
            task_id,
            error,
        )
        if updated is not None:
            await self._cache.delete(f"task:{task_id}")
