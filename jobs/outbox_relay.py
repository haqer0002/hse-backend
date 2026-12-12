import asyncio
import logging

import asyncpg
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

import database

logger = logging.getLogger(__name__)


async def publish_batch(producer: AIOKafkaProducer, limit: int = 100) -> int:
    async with database.connect_db() as connection, connection.transaction():
        rows = await connection.fetch(
            """
            SELECT id, topic, key, payload FROM outbox
            WHERE published_at IS NULL
            ORDER BY id
            LIMIT $1
            FOR UPDATE SKIP LOCKED
            """,
            limit,
        )
        for row in rows:
            await producer.send_and_wait(
                row["topic"], key=row["key"].encode(), value=row["payload"].encode()
            )
        if rows:
            await connection.execute(
                "UPDATE outbox SET published_at = now() WHERE id = ANY($1)",
                [row["id"] for row in rows],
            )
        return len(rows)


async def main() -> None:
    while True:
        producer = AIOKafkaProducer(bootstrap_servers="localhost:9092")
        try:
            await producer.start()
            while True:
                if await publish_batch(producer) == 0:
                    await asyncio.sleep(1)
        except (KafkaError, OSError, asyncpg.PostgresError) as error:
            logger.warning("Ошибка публикации в Kafka, повтор через 5 с: %s", error)
            await asyncio.sleep(5)
        finally:
            await producer.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
