from uuid import UUID, uuid4

from asyncpg import Connection

from schemas.moderation import ModerationEvent, ModerationResult

REQUESTS_TOPIC = "moderation.requests"


class ModerationRepository:
    def __init__(self, connection: Connection) -> None:
        self._connection = connection

    async def create(self, item_id: int) -> int | None:
        async with self._connection.transaction():
            row = await self._connection.fetchrow(
                """
                INSERT INTO moderation_results (item_id)
                SELECT id FROM items WHERE id = $1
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

    async def get(self, task_id: int) -> ModerationResult | None:
        row = await self._connection.fetchrow(
            """
            SELECT id AS task_id, status, is_violation, error_message
            FROM moderation_results
            WHERE id = $1
            """,
            task_id,
        )
        return ModerationResult(**row) if row else None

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
        return task_id is not None

    async def fail(self, task_id: int, error: str) -> None:
        await self._connection.execute(
            """
            UPDATE moderation_results
            SET status = 'failed', error_message = $2, processed_at = now()
            WHERE id = $1 AND status = 'pending'
            """,
            task_id,
            error,
        )
