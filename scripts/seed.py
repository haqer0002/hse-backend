import asyncio
import json
import sys
from pathlib import Path

import database
from repositories.users import UserRepository


async def seed(count: int) -> None:
    async with database.connect_db() as connection, connection.transaction():
        seller = await UserRepository(connection).create("Иван", "Петров", False)
        rows = await connection.fetch(
            """
            INSERT INTO items (seller_id, name, description, category, images_qty)
            SELECT $1, 'Объявление ' || n, 'Тест k6', 1, n % 3
            FROM generate_series(1, $2::int) AS n
            RETURNING id
            """,
            seller,
            count,
        )
    Path("load/items.json").write_text(json.dumps([row["id"] for row in rows]))


if __name__ == "__main__":
    asyncio.run(seed(int(sys.argv[1]) if len(sys.argv) > 1 else 1000))
