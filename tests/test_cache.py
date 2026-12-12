from unittest.mock import AsyncMock, MagicMock

import pytest

import cache
import database
from repositories.moderation import ModerationRepository
from schemas.moderation import ModerationEvent, ModerationResult

pytestmark = pytest.mark.anyio


@pytest.fixture
def result():
    return ModerationResult(
        task_id=7, status="completed", is_violation=False, error_message=None
    )


async def test_cached_result_skips_db(repository, cache_mock, result, connection):
    cache_mock.get.return_value = result.model_dump_json()

    assert await repository.get_result(7) == result
    cache_mock.get.assert_awaited_once_with("task:7")
    database.connect_db.assert_not_called()
    cache_mock.set.assert_not_awaited()


async def test_result_cache_miss(repository, cache_mock, result, connection):
    connection.fetchrow.return_value = result.model_dump()

    assert await repository.get_result(7) == result
    cache_mock.get.assert_awaited_once_with("task:7")
    connection.fetchrow.assert_awaited_once()
    assert connection.fetchrow.await_args.args[1] == 7
    cache_mock.set.assert_awaited_once_with("task:7", result.model_dump_json())


async def test_missing_result_is_not_cached(repository, cache_mock, connection):
    connection.fetchrow.return_value = None

    assert await repository.get_result(7) is None
    cache_mock.set.assert_not_awaited()


async def test_cached_false_skips_db_and_model(repository, cache_mock, connection):
    cache_mock.get.return_value = "false"
    predict = AsyncMock()

    assert await repository.get_or_predict_item(10, predict) is False
    cache_mock.get.assert_awaited_once_with("item:10")
    database.connect_db.assert_not_called()
    predict.assert_not_awaited()


async def test_close_invalidates_all_keys(repository, cache_mock, connection):
    connection.fetchval.return_value = 10
    connection.fetch.return_value = [{"id": 7}, {"id": 8}]

    assert await repository.close(10)
    cache_mock.delete.assert_awaited_once_with(
        "item:10", "request:10", "task:7", "task:8"
    )


async def test_failed_task_invalidates_pending_result(connection, cache_mock):
    connection.fetchval.return_value = 7
    tasks = ModerationRepository(connection, cache_mock)
    await tasks.fail(7, "Model timeout")
    cache_mock.delete.assert_awaited_once_with("task:7")


@pytest.mark.integration
async def test_redis_storage(redis_cache):
    key = "task:7"
    assert await redis_cache.get(key) is None
    await redis_cache.set(key, "first")
    assert await redis_cache.get(key) == "first"
    ttl = await redis_cache.client.ttl(f"{redis_cache.prefix}:{key}")
    assert 0 < ttl <= cache.TTL_SECONDS

    await redis_cache.set(key, "second")
    assert await redis_cache.get(key) == "second"
    await redis_cache.delete(key)
    assert await redis_cache.get(key) is None


@pytest.mark.integration
@pytest.mark.parametrize("status", ["completed", "failed"])
async def test_pending_cache_invalidated(
    db, api_client, pending_event, redis_cache, status
):
    event = ModerationEvent.model_validate(pending_event)
    key = f"task:{event.task_id}"
    url = f"/moderation_result/{event.task_id}"
    assert (await api_client.get(url)).json()["status"] == "pending"
    assert await redis_cache.get(key) is not None

    tasks = ModerationRepository(db)
    if status == "completed":
        await tasks.complete(event, False)
    else:
        await tasks.fail(event.task_id, "Model timeout")

    assert await redis_cache.get(key) is None
    response = await api_client.get(url)
    assert response.json()["status"] == status
    cached = ModerationResult.model_validate_json(await redis_cache.get(key))
    assert cached.status == status


@pytest.mark.integration
async def test_repeat_requests_skip_db(
    api_client, pending_event, advertisement, monkeypatch, model_sleep
):
    item_url = f"/simple_predict?item_id={pending_event['item_id']}"
    task_url = f"/moderation_result/{pending_event['task_id']}"
    advertisement["item_id"] = pending_event["item_id"]
    assert (await api_client.post("/predict", json=advertisement)).json() is True
    assert (await api_client.get(item_url)).json() is True
    first = await api_client.get(task_url)
    assert first.status_code == 200

    connect = MagicMock(side_effect=AssertionError("Unexpected database access"))
    monkeypatch.setattr(database, "connect_db", connect)
    assert (await api_client.post("/predict", json=advertisement)).json() is True
    assert (await api_client.get(item_url)).json() is True
    assert (await api_client.get(task_url)).json() == first.json()
    connect.assert_not_called()
    assert model_sleep.await_count == 2
