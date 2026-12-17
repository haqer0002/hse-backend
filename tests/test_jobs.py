import asyncio
import fcntl
import json
from datetime import timedelta
from unittest.mock import AsyncMock, Mock

import asyncpg
import pytest
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from prometheus_client import REGISTRY

import database
from jobs import moderation_monitor as monitor
from jobs import moderation_worker as worker
from jobs import outbox_cleanup, outbox_relay
from jobs.outbox_relay import publish_batch
from observability.tracing import trace_id

pytestmark = pytest.mark.anyio


@pytest.fixture
async def empty_queue(db):
    await db.execute(
        """
        CREATE TEMP TABLE moderation_results
            (LIKE public.moderation_results INCLUDING ALL) ON COMMIT DROP;
        CREATE TEMP TABLE outbox (LIKE public.outbox INCLUDING ALL) ON COMMIT DROP;
        """
    )


@pytest.mark.integration
async def test_relay(db, empty_queue, pending_event):
    producer = Mock(spec=AIOKafkaProducer)
    assert await publish_batch(producer) == 1
    published_at = await db.fetchval("SELECT published_at FROM outbox")
    assert published_at is not None
    assert await publish_batch(producer) == 0
    assert await db.fetchval("SELECT published_at FROM outbox") == published_at

    producer.send_and_wait.assert_awaited_once()
    args, kwargs = producer.send_and_wait.await_args
    assert args == ("moderation.requests",)
    assert kwargs["key"] == str(pending_event["item_id"]).encode()
    assert json.loads(kwargs["value"]) == pending_event


@pytest.mark.integration
async def test_relay_kafka_error(db, empty_queue, pending_event):
    producer = Mock(spec=AIOKafkaProducer)
    producer.send_and_wait.side_effect = KafkaError()
    with pytest.raises(KafkaError):
        await publish_batch(producer)
    assert await db.fetchval("SELECT published_at FROM outbox") is None


@pytest.mark.integration
async def test_outbox_metrics_after_publication(db, empty_queue, pending_event, monkeypatch):
    await db.execute("UPDATE outbox SET created_at = now() - interval '30 seconds'")
    clock = AsyncMock()
    clock.sleep.side_effect = asyncio.CancelledError
    monkeypatch.setattr(outbox_relay, "asyncio", clock)

    async def measure():
        with pytest.raises(asyncio.CancelledError):
            await outbox_relay.monitor_outbox()
        return (
            REGISTRY.get_sample_value("outbox_unpublished"),
            REGISTRY.get_sample_value("outbox_oldest_unpublished_age_seconds"),
        )

    count, age = await measure()
    await publish_batch(Mock(spec=AIOKafkaProducer))
    remaining, oldest = await measure()
    assert count - remaining == 1
    assert age - oldest == 30


@pytest.fixture
async def cleanup_data(db, empty_queue):
    await db.execute(
        """
        CREATE TEMP TABLE processed_events
            (LIKE public.processed_events INCLUDING ALL) ON COMMIT DROP;
        INSERT INTO outbox (event_id, topic, key, payload, created_at, published_at)
        SELECT gen_random_uuid(), 'moderation.requests', key, '{}',
               now() - interval '8 days', published_at
        FROM (VALUES
            ('pending', NULL),
            ('recent', now() - interval '1 hour'),
            ('boundary', now() - interval '24 hours'),
            ('old', now() - interval '25 hours')
        ) AS events(key, published_at);
        INSERT INTO processed_events (event_id, processed_at) VALUES
            (gen_random_uuid(), now() - interval '1 day'),
            (gen_random_uuid(), now() - interval '7 days'),
            (gen_random_uuid(), now() - interval '8 days');
        """
    )


@pytest.mark.integration
async def test_outbox_cleanup(db, cleanup_data):
    await outbox_cleanup.main()

    rows = await db.fetch("SELECT key FROM outbox")
    assert {row["key"] for row in rows} == {"pending", "recent", "boundary"}
    rows = await db.fetch("SELECT now() - processed_at AS age FROM processed_events")
    assert {row["age"] for row in rows} == {timedelta(days=1), timedelta(days=7)}


@pytest.mark.integration
async def test_cleanup_skips_locked_job(db, cleanup_data):
    other = await asyncpg.connect(database.DATABASE_URL)
    try:
        assert await other.fetchval(
            "SELECT pg_try_advisory_lock($1)", outbox_cleanup.LOCK_ID
        )
        await asyncio.wait_for(outbox_cleanup.main(), timeout=1)
        assert await db.fetchval("SELECT count(*) FROM outbox") == 4
        assert await db.fetchval("SELECT count(*) FROM processed_events") == 3
    finally:
        await other.close()


@pytest.fixture
def monitor_log(tmp_path, monkeypatch):
    path = tmp_path / "moderation_monitor.log"
    monkeypatch.setattr(monitor, "LOG_FILE", path)
    return path


@pytest.mark.integration
@pytest.mark.parametrize(("age", "alert"), [(600, False), (601, True)])
async def test_monitor(db, empty_queue, pending_event, monitor_log, age, alert):
    await db.execute(
        "UPDATE moderation_results SET created_at = now() - $1 * interval '1 second'",
        age,
    )
    await db.execute(
        """
        UPDATE outbox SET created_at = now() - interval '20 seconds';
        INSERT INTO moderation_results (status, processed_at) VALUES
            ('failed', now()), ('failed', now() - interval '2 hours');
        """
    )
    await monitor.main()
    record = json.loads(monitor_log.read_text())
    assert record["ok"] is True
    assert record["pending_count"] == 1
    assert record["oldest_pending_seconds"] == age
    assert record["unpublished_count"] == 1
    assert record["oldest_unpublished_seconds"] == 20
    assert record["failed_last_hour"] == 1
    assert record["alert"] is alert


async def test_monitor_db_error(monitor_log, monkeypatch):
    metrics = AsyncMock(side_effect=ConnectionError("DB unavailable"))
    monkeypatch.setattr(monitor, "collect_metrics", metrics)
    await monitor.main()
    record = json.loads(monitor_log.read_text())
    assert record["ok"] is False
    assert record["error"] == "DB unavailable"


async def test_monitor_already_running(monitor_log):
    with monitor_log.open("a") as log:
        fcntl.flock(log, fcntl.LOCK_EX)
        await monitor.main()
    assert monitor_log.read_text() == ""


@pytest.mark.integration
async def test_trace_from_api_to_worker(
    db, empty_queue, saved_advertisement, api_client, monkeypatch
):
    _, item_id = saved_advertisement
    response = await api_client.post(
        "/async_predict", json={"item_id": item_id}, headers={"X-Request-ID": "test-42"}
    )
    assert response.headers["X-Request-ID"] == "test-42"
    assert await db.fetchval("SELECT trace_id FROM outbox") == "test-42"

    producer = Mock(spec=AIOKafkaProducer)
    await publish_batch(producer)
    args, kwargs = producer.send_and_wait.await_args
    assert kwargs["headers"] == [("trace_id", b"test-42")]

    async def predict(item):
        assert trace_id.get() == "test-42"
        return False

    monkeypatch.setattr(worker, "has_violations", predict)
    message = Mock(topic=args[0], partition=0, offset=0, **kwargs)
    await worker.process_message(AsyncMock(), producer, message)
    assert trace_id.get() == "-"
    assert await db.fetchval("SELECT status FROM moderation_results") == "completed"
