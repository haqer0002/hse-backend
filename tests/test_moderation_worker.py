import asyncio
import json
import signal
from datetime import datetime
from unittest.mock import AsyncMock, Mock

import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRecord, TopicPartition
from prometheus_client import REGISTRY

from jobs import moderation_worker as worker
from services import prediction

pytestmark = pytest.mark.anyio


def messages(status):
    return REGISTRY.get_sample_value("moderation_messages_total", {"status": status})


@pytest.fixture
def consumer():
    return Mock(spec=AIOKafkaConsumer)


@pytest.fixture
def producer():
    return Mock(spec=AIOKafkaProducer)


@pytest.fixture
def message(pending_event):
    return Mock(
        spec=ConsumerRecord,
        topic="moderation.requests",
        partition=1,
        headers=[],
        offset=42,
        key=str(pending_event["item_id"]).encode(),
        value=json.dumps(pending_event).encode(),
    )


@pytest.fixture
def sleep(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr(worker.asyncio, "sleep", sleep)
    return sleep


@pytest.fixture
def predict(monkeypatch):
    predict = AsyncMock(wraps=worker.has_violations)
    monkeypatch.setattr(worker, "has_violations", predict)
    return predict


@pytest.mark.integration
@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGINT])
async def test_shutdown_finishes_current_message(sig, message, predict, monkeypatch):
    handlers = {}
    loop = asyncio.get_running_loop()
    monkeypatch.setattr(loop, "add_signal_handler", handlers.__setitem__)
    consumer = AsyncMock(spec=AIOKafkaConsumer)
    producer = AsyncMock(spec=AIOKafkaProducer)
    consumer.__aenter__.return_value = consumer
    producer.__aenter__.return_value = producer
    monkeypatch.setattr(worker, "AIOKafkaConsumer", Mock(return_value=consumer))
    monkeypatch.setattr(worker, "AIOKafkaProducer", Mock(return_value=producer))
    partition = TopicPartition(message.topic, message.partition)
    consumer.getmany.side_effect = [{partition: [message]}]

    def predict_and_stop(item):
        handlers[sig]()
        return True

    predict.side_effect = predict_and_stop
    await worker.main()

    consumer.getmany.assert_awaited_once()
    consumer.commit.assert_awaited_once_with({partition: message.offset + 1})
    consumer.__aexit__.assert_awaited_once()
    producer.__aexit__.assert_awaited_once()


@pytest.mark.integration
async def test_duplicate_event(db, consumer, producer, message, pending_event, predict):
    duplicate = messages("duplicate")
    completed = messages("completed")
    count = REGISTRY.get_sample_value("moderation_task_e2e_seconds_count")
    await worker.process_message(consumer, producer, message)
    await worker.process_message(consumer, producer, message)

    assert messages("duplicate") - duplicate == 1
    assert messages("completed") - completed == 1
    assert REGISTRY.get_sample_value("moderation_task_e2e_seconds_count") - count == 1
    predict.assert_called_once()
    producer.send_and_wait.assert_not_awaited()
    assert consumer.commit.await_count == 2
    consumer.commit.assert_awaited_with({TopicPartition(message.topic, 1): 43})
    row = await db.fetchrow(
        "SELECT * FROM moderation_results WHERE id = $1", pending_event["task_id"]
    )
    assert row["status"] == "completed"
    assert row["is_violation"] is True
    assert row["processed_at"] is not None


@pytest.mark.integration
async def test_temporary_errors_then_success(
    db, consumer, producer, message, pending_event, predict, sleep
):
    retries = REGISTRY.get_sample_value("moderation_retries_total")
    dlq = REGISTRY.get_sample_value("moderation_dlq_total")
    predict.side_effect = [TimeoutError(), worker.TemporaryModerationError(), False]
    await worker.process_message(consumer, producer, message)

    assert REGISTRY.get_sample_value("moderation_retries_total") - retries == 2
    assert REGISTRY.get_sample_value("moderation_dlq_total") == dlq
    assert predict.call_count == 3
    assert sleep.await_count == 2
    row = await db.fetchrow(
        "SELECT * FROM moderation_results WHERE id = $1", pending_event["task_id"]
    )
    assert row["status"] == "completed"
    assert row["is_violation"] is False
    producer.send_and_wait.assert_not_awaited()
    consumer.commit.assert_awaited_once()


@pytest.mark.integration
@pytest.mark.parametrize(
    ("error", "attempts"),
    [
        (worker.PermanentModerationError("Invalid item"), 1),
        (worker.TemporaryModerationError("Model timeout"), 3),
    ],
)
async def test_failed_moderation(
    db, consumer, producer, message, pending_event, predict, sleep, error, attempts
):
    retries = REGISTRY.get_sample_value("moderation_retries_total")
    dlq = REGISTRY.get_sample_value("moderation_dlq_total")
    failed = messages("failed")
    predict.side_effect = error
    await worker.process_message(consumer, producer, message)

    assert REGISTRY.get_sample_value("moderation_retries_total") - retries == attempts - 1
    assert REGISTRY.get_sample_value("moderation_dlq_total") - dlq == 1
    assert messages("failed") - failed == 1
    assert predict.call_count == attempts
    assert sleep.await_count == attempts - 1
    producer.send_and_wait.assert_awaited_once()
    args, kwargs = producer.send_and_wait.await_args
    assert args == ("moderation.requests.dlq",)
    assert kwargs["key"] == message.key
    payload = json.loads(kwargs["value"])
    assert payload["original"] == pending_event
    assert payload["error_type"] == type(error).__name__
    assert payload["error"] == str(error)
    assert payload["attempts"] == attempts
    assert datetime.fromisoformat(payload["failed_at"])
    assert payload["source"] == {"topic": message.topic, "partition": 1, "offset": 42}
    row = await db.fetchrow(
        "SELECT * FROM moderation_results WHERE id = $1", pending_event["task_id"]
    )
    assert row["status"] == "failed"
    assert row["error_message"] == str(error)
    assert row["is_violation"] is None
    assert row["processed_at"] is not None
    consumer.commit.assert_awaited_once_with({TopicPartition(message.topic, 1): 43})


@pytest.mark.integration
async def test_injected_model_error_then_success(
    db, consumer, producer, message, pending_event, sleep, monkeypatch
):
    monkeypatch.setattr(prediction, "MODEL_FAILURE_RATE", 0.2)
    monkeypatch.setattr(prediction, "random", Mock(side_effect=[0.1, 0.9]))
    errors = REGISTRY.get_sample_value("model_predictions_total", {"result": "error"})
    retries = REGISTRY.get_sample_value("moderation_retries_total")
    completed = messages("completed")

    await worker.process_message(consumer, producer, message)

    after = REGISTRY.get_sample_value("model_predictions_total", {"result": "error"})
    assert after - errors == 1
    assert REGISTRY.get_sample_value("moderation_retries_total") - retries == 1
    assert messages("completed") - completed == 1
    assert await db.fetchval(
        "SELECT status FROM moderation_results WHERE id = $1", pending_event["task_id"]
    ) == "completed"
    producer.send_and_wait.assert_not_awaited()
    consumer.commit.assert_awaited_once()


@pytest.mark.integration
async def test_worker_model_timeout(
    db, consumer, producer, message, pending_event, model_sleep, monkeypatch
):
    monkeypatch.setattr(prediction, "MODEL_DELAY_MIN_S", 0.05)
    monkeypatch.setattr(prediction, "MODEL_DELAY_MAX_S", 0.05)
    monkeypatch.setattr(prediction, "MODEL_TIMEOUT_S", 0.005)
    monkeypatch.setattr(worker, "backoff_delay", lambda attempt: 0)
    model_sleep.side_effect = asyncio.sleep
    timeouts = REGISTRY.get_sample_value("model_predictions_total", {"result": "timeout"})
    retries = REGISTRY.get_sample_value("moderation_retries_total")
    dlq = REGISTRY.get_sample_value("moderation_dlq_total")
    count = REGISTRY.get_sample_value("moderation_task_e2e_seconds_count")

    await worker.process_message(consumer, producer, message)

    after = REGISTRY.get_sample_value("model_predictions_total", {"result": "timeout"})
    assert after - timeouts == 3
    assert REGISTRY.get_sample_value("moderation_retries_total") - retries == 2
    assert REGISTRY.get_sample_value("moderation_dlq_total") - dlq == 1
    assert REGISTRY.get_sample_value("moderation_task_e2e_seconds_count") - count == 1
    assert await db.fetchval(
        "SELECT status FROM moderation_results WHERE id = $1", pending_event["task_id"]
    ) == "failed"


@pytest.mark.integration
async def test_model_timeout_then_permanent_error(consumer, producer, message, predict, sleep):
    retries = REGISTRY.get_sample_value("moderation_retries_total")
    dlq = REGISTRY.get_sample_value("moderation_dlq_total")
    predict.side_effect = [prediction.ModelTimeout(), worker.PermanentModerationError()]
    await worker.process_message(consumer, producer, message)

    assert REGISTRY.get_sample_value("moderation_retries_total") - retries == 1
    assert REGISTRY.get_sample_value("moderation_dlq_total") - dlq == 1
    assert predict.await_count == 2


@pytest.mark.integration
async def test_deleted_item(db, consumer, producer, message, pending_event, sleep):
    await db.execute("DELETE FROM items WHERE id = $1", pending_event["item_id"])
    await worker.process_message(consumer, producer, message)

    sleep.assert_not_awaited()
    producer.send_and_wait.assert_awaited_once()
    assert await db.fetchval(
        "SELECT status FROM moderation_results WHERE id = $1", pending_event["task_id"]
    ) == "failed"


@pytest.mark.integration
async def test_message_after_close(
    api_client, pending_event, consumer, producer, message, predict
):
    item_id = pending_event["item_id"]
    url = f"/moderation_result/{pending_event['task_id']}"
    assert (await api_client.get(url)).json()["status"] == "pending"
    response = await api_client.post("/close", json={"item_id": item_id})
    assert response.status_code == 204

    await worker.process_message(consumer, producer, message)

    predict.assert_not_awaited()
    consumer.commit.assert_awaited_once()
    assert (await api_client.get(url)).status_code == 404


@pytest.mark.integration
async def test_db_recovers_after_dlq(
    db, consumer, producer, message, pending_event, sleep, monkeypatch
):
    connection = worker.database.connect_db()
    connect = Mock(side_effect=[ConnectionError("offline")] * 4 + [connection])
    monkeypatch.setattr(worker.database, "connect_db", connect)
    await worker.process_message(consumer, producer, message)

    producer.send_and_wait.assert_awaited_once()
    payload = json.loads(producer.send_and_wait.await_args.kwargs["value"])
    assert payload["attempts"] == 3
    assert payload["error_type"] == "TemporaryModerationError"
    assert await db.fetchval(
        "SELECT status FROM moderation_results WHERE id = $1", pending_event["task_id"]
    ) == "failed"
    consumer.commit.assert_awaited_once()


@pytest.mark.integration
async def test_invalid_message(consumer, producer, message, sleep, predict):
    message.value = b"not json"
    await worker.process_message(consumer, producer, message)

    predict.assert_not_called()
    sleep.assert_not_awaited()
    payload = json.loads(producer.send_and_wait.await_args.kwargs["value"])
    assert payload["original"] == "not json"
    assert payload["error_type"] == "PermanentModerationError"
    assert payload["attempts"] == 1
    consumer.commit.assert_awaited_once()


@pytest.mark.integration
async def test_invalid_message_does_not_fail_pending_task(
    db, consumer, producer, message, pending_event, predict
):
    task_id = pending_event["task_id"]
    message.value = json.dumps({"task_id": task_id}).encode()
    await worker.process_message(consumer, producer, message)

    row = await db.fetchrow(
        "SELECT * FROM moderation_results WHERE id = $1", task_id
    )
    assert row["status"] == "pending"
    assert row["error_message"] is None
    assert row["processed_at"] is None
    predict.assert_not_called()
    producer.send_and_wait.assert_awaited_once()
    assert producer.send_and_wait.await_args.args == ("moderation.requests.dlq",)
    consumer.commit.assert_awaited_once_with({TopicPartition(message.topic, 1): 43})


@pytest.mark.integration
async def test_dlq_failure_does_not_commit(consumer, producer, message):
    dlq = REGISTRY.get_sample_value("moderation_dlq_total")
    message.value = b"{}"
    producer.send_and_wait.side_effect = ConnectionError()
    with pytest.raises(ConnectionError):
        await worker.process_message(consumer, producer, message)
    consumer.commit.assert_not_awaited()
    assert REGISTRY.get_sample_value("moderation_dlq_total") == dlq


@pytest.mark.parametrize(
    ("attempt", "delay"), [(0, 0.5), (1, 1), (2, 2), (3, 4), (4, 8), (5, 10), (9, 10)]
)
@pytest.mark.parametrize("jitter", [0.0, 0.2, 0.5])
def test_backoff_delay(monkeypatch, attempt, delay, jitter):
    uniform = Mock(return_value=jitter)
    monkeypatch.setattr(worker.random, "uniform", uniform)
    assert worker.backoff_delay(attempt) == pytest.approx(delay + jitter)
    uniform.assert_called_once_with(0, worker.JITTER)
