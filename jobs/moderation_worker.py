import asyncio
import json
import logging
import os
import random
import signal
from datetime import datetime, timezone

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRecord, TopicPartition
from pydantic import ValidationError

import database
from cache import prediction_cache
from repositories.items import ItemRepository
from repositories.moderation import REQUESTS_TOPIC, ModerationRepository
from schemas.moderation import ModerationEvent
from services.prediction import has_violations

MAX_ATTEMPTS = 3
BASE_DELAY = 0.5
MAX_DELAY = 10.0
JITTER = 0.5
CONNECTION_ERRORS = (
    OSError,
    asyncpg.PostgresConnectionError,
    asyncpg.CannotConnectNowError,
    asyncpg.TooManyConnectionsError,
)
logger = logging.getLogger(__name__)


class TemporaryModerationError(Exception):
    pass


class PermanentModerationError(Exception):
    pass


def backoff_delay(attempt: int) -> float:
    return min(BASE_DELAY * 2**attempt, MAX_DELAY) + random.uniform(0, JITTER)


def parse_event(value: bytes | None) -> ModerationEvent:
    try:
        return ModerationEvent.model_validate_json(value or b"", strict=True)
    except ValidationError as error:
        raise PermanentModerationError("Invalid moderation event") from error


async def handle_event(event: ModerationEvent) -> None:
    try:
        async with database.connect_db() as connection, connection.transaction():
            tasks = ModerationRepository(connection)
            if not await tasks.mark_processed(event.event_id):
                logger.info("Пропускаем повтор события %s", event.event_id)
                return

            item = await ItemRepository(connection).get_for_prediction(event.item_id)
            if item is None:
                raise PermanentModerationError("Item not found")
            result = await has_violations(item)
            if not await tasks.complete(event, result):
                raise PermanentModerationError("No matching pending task")
    except CONNECTION_ERRORS as error:
        raise TemporaryModerationError(str(error) or type(error).__name__) from error


async def handle_with_retry(event: ModerationEvent) -> None:
    for attempt in range(MAX_ATTEMPTS):
        try:
            await handle_event(event)
            return
        except TemporaryModerationError:
            if attempt == MAX_ATTEMPTS - 1:
                raise
            await asyncio.sleep(backoff_delay(attempt))


async def save_failure(event: ModerationEvent, error: str) -> None:
    while True:
        try:
            async with database.connect_db() as connection, connection.transaction():
                tasks = ModerationRepository(connection)
                if await tasks.mark_processed(event.event_id):
                    await tasks.fail(event.task_id, error)
            return
        except CONNECTION_ERRORS as exc:
            logger.warning(
                "Не удалось записать ошибку задачи %s: %s", event.task_id, exc
            )
            await asyncio.sleep(5)


async def send_to_dlq(
    producer: AIOKafkaProducer,
    msg: ConsumerRecord,
    error: PermanentModerationError | TemporaryModerationError,
    event: ModerationEvent | None,
) -> None:
    try:
        original = json.loads(msg.value) if msg.value is not None else None
    except ValueError:
        original = msg.value.decode(errors="replace")

    reason = str(error) or type(error).__name__
    payload = {
        "original": original,
        "error_type": type(error).__name__,
        "error": reason,
        "attempts": MAX_ATTEMPTS if isinstance(error, TemporaryModerationError) else 1,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "source": {
            "topic": msg.topic,
            "partition": msg.partition,
            "offset": msg.offset,
        },
    }
    await producer.send_and_wait(
        f"{REQUESTS_TOPIC}.dlq", key=msg.key, value=json.dumps(payload).encode()
    )

    if event is not None:
        await save_failure(event, reason)


async def process_message(
    consumer: AIOKafkaConsumer, producer: AIOKafkaProducer, msg: ConsumerRecord
) -> None:
    event = None
    try:
        event = parse_event(msg.value)
        await handle_with_retry(event)
    except (PermanentModerationError, TemporaryModerationError) as error:
        await send_to_dlq(producer, msg, error, event)

    partition = TopicPartition(msg.topic, msg.partition)
    await consumer.commit({partition: msg.offset + 1})


async def main() -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    async with (
        prediction_cache.client,
        AIOKafkaConsumer(
            REQUESTS_TOPIC,
            bootstrap_servers="localhost:9092",
            group_id="moderation-worker",
            client_id=f"worker-{os.getpid()}",
            enable_auto_commit=False,
            auto_offset_reset="earliest",
        ) as consumer,
        AIOKafkaProducer(bootstrap_servers="localhost:9092") as producer,
    ):
        while not stop.is_set():
            batch = await consumer.getmany(timeout_ms=500, max_records=1)
            for messages in batch.values():
                for msg in messages:
                    if stop.is_set():
                        return
                    await process_message(consumer, producer, msg)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
