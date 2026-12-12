from asyncpg import Connection

from schemas.moderation import MAX_DATABASE_ID
from schemas.prediction import PredictRequest


class ItemRepository:
    def __init__(self, connection: Connection) -> None:
        self._connection = connection

    async def create(
        self,
        seller_id: int,
        name: str,
        description: str,
        category: int,
        images_qty: int,
    ) -> int:
        return await self._connection.fetchval(
            """
            INSERT INTO items (seller_id, name, description, category, images_qty)
            VALUES ($1, $2, $3, $4, $5)
            RETURNING id
            """,
            seller_id,
            name,
            description,
            category,
            images_qty,
        )

    async def get_for_prediction(self, item_id: int) -> PredictRequest | None:
        row = await self._connection.fetchrow(
            """
            SELECT items.seller_id, users.is_verified AS is_verified_seller,
                   items.id AS item_id, items.name, items.description,
                   items.category, items.images_qty
            FROM items
            JOIN users ON users.id = items.seller_id
            WHERE items.id = $1 AND NOT items.is_closed
            FOR SHARE OF items
            """,
            item_id,
        )
        if row is None:
            return None
        return PredictRequest(**dict(row))

    async def is_closed(self, item_id: int) -> bool:
        if not 0 < item_id <= MAX_DATABASE_ID:
            return False
        closed = await self._connection.fetchval(
            "SELECT is_closed FROM items WHERE id = $1 FOR SHARE", item_id
        )
        return bool(closed)

    async def close(self, item_id: int) -> list[int] | None:
        updated = await self._connection.fetchval(
            "UPDATE items SET is_closed = TRUE WHERE id = $1 RETURNING id",
            item_id,
        )
        if updated is None:
            return None

        rows = await self._connection.fetch(
            "DELETE FROM moderation_results WHERE item_id = $1 RETURNING id",
            item_id,
        )
        return [row["id"] for row in rows]
