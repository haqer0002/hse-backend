import asyncio

import asyncpg
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from prometheus_client import Gauge, start_http_server

import database
from observability.tracing import configure_logging, logger, trace

unpublished = Gauge("outbox_unpublished", "Неотправленные события")
oldest_age = Gauge("outbox_oldest_unpublished_age_seconds", "Возраст самого старого события")


async def monitor_outbox() -> None:
    while True:
        try:
            async with database.connect_db() as connection:
                count, age = await connection.fetchrow(
                    """
                    SELECT count(*), coalesce(extract(epoch FROM now() - min(created_at)), 0)
                    FROM outbox WHERE published_at IS NULL
                    """
                )
            unpublished.set(count)
            oldest_age.set(age)
        except (OSError, asyncpg.PostgresError) as error:
            logger.warning("Не удалось прочитать outbox: %s", error)
        await asyncio.sleep(1)


async def publish_batch(producer: AIOKafkaProducer, limit: int = 100) -> int:
    async with database.connect_db() as connection, connection.transaction():
        rows = await connection.fetch(
            """
            SELECT id, topic, key, payload, trace_id FROM outbox
            WHERE published_at IS NULL
            ORDER BY id
            LIMIT $1
            FOR UPDATE SKIP LOCKED
            """,
            limit,
        )
        for row in rows:
            with trace(row["trace_id"]) as request_id:
                await producer.send_and_wait(
                    row["topic"],
                    key=row["key"].encode(),
                    value=row["payload"].encode(),
                    headers=[("trace_id", request_id.encode())],
                )
                logger.info("Событие outbox %s отправлено в %s", row["id"], row["topic"])
        if rows:
            await connection.execute(
                "UPDATE outbox SET published_at = now() WHERE id = ANY($1)",
                [row["id"] for row in rows],
            )
        return len(rows)


async def relay() -> None:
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


async def main() -> None:
    async with database.connection_pool():
        await asyncio.gather(relay(), monitor_outbox())


if __name__ == "__main__":
    configure_logging("relay")
    start_http_server(8002)
    asyncio.run(main())
