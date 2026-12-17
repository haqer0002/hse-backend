import asyncio
import json
from unittest.mock import AsyncMock

import pytest
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

import database
from cache import PredictionCache, prediction_cache
from observability.tracing import trace_id
from repositories.predictions import predictions
from schemas.prediction import PredictRequest
from services import prediction

pytestmark = pytest.mark.anyio


def sample(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0


@pytest.mark.parametrize(
    ("paths", "template"),
    [
        (["/moderation_result/1", "/moderation_result/2"], "/moderation_result/{task_id}"),
        (["/does-not-exist"], "unmatched"),
    ],
)
async def test_http_labels(api_client, monkeypatch, paths, template):
    monkeypatch.setattr(predictions, "get_result", AsyncMock(return_value=None))
    labels = {"method": "GET", "path": template}
    count = sample("http_requests_total", status="404", **labels)
    duration = sample("http_request_duration_seconds_count", **labels)
    for path in paths:
        assert (await api_client.get(path)).status_code == 404

    assert sample("http_requests_total", status="404", **labels) - count == len(paths)
    assert sample("http_request_duration_seconds_count", **labels) - duration == len(paths)


@pytest.mark.parametrize("path", ["/docs", "/docs/oauth2-redirect", "/redoc", "/openapi.json"])
async def test_documentation_routes(api_client, path):
    labels = {"method": "GET", "status": "200"}
    before = sample("http_requests_total", path=path, **labels)
    unmatched = sample("http_requests_total", path="unmatched", **labels)

    response = await api_client.get(path)

    assert response.status_code == 200
    assert sample("http_requests_total", path=path, **labels) - before == 1
    assert sample("http_requests_total", path="unmatched", **labels) == unmatched


async def test_http_exception(api_client, monkeypatch):
    labels = {"method": "GET", "path": "/moderation_result/{task_id}", "status": "500"}
    count = sample("http_requests_total", **labels)
    active = sample("http_in_flight_requests")
    monkeypatch.setattr(predictions, "get_result", AsyncMock(side_effect=RuntimeError))
    response = await api_client.get("/moderation_result/7", headers={"X-Request-ID": "test"})

    assert response.status_code == 500
    assert response.headers["X-Request-ID"] == "test"
    assert sample("http_requests_total", **labels) - count == 1
    assert sample("http_in_flight_requests") == active


@pytest.mark.parametrize("path", ["/metrics", "/health/live", "/health/ready"])
async def test_excluded_routes(api_client, path, connection, monkeypatch):
    ping = AsyncMock(return_value=True)
    monkeypatch.setattr(prediction_cache.client, "ping", ping)
    before = sample("http_requests_total", method="GET", path=path, status="200")
    response = await api_client.get(path)
    assert response.status_code == 200
    assert response.headers["X-Request-ID"]
    assert sample("http_requests_total", method="GET", path=path, status="200") == before
    if path != "/health/ready":
        database.connect_db.assert_not_called()
        ping.assert_not_awaited()


@pytest.mark.parametrize(
    ("db_error", "redis_error", "code", "body"),
    [
        (None, None, 200, {"status": "ok"}),
        (TimeoutError(), None, 503, {"status": "unavailable", "dependency": "postgres"}),
        (ConnectionError(), None, 503, {"status": "unavailable", "dependency": "postgres"}),
        (None, RedisConnectionError(), 200, {"status": "degraded", "dependency": "redis"}),
    ],
)
async def test_ready(api_client, connection, monkeypatch, db_error, redis_error, code, body):
    connection.fetchval.side_effect = db_error
    ping = AsyncMock(side_effect=redis_error)
    monkeypatch.setattr(prediction_cache.client, "ping", ping)
    labels = {"method": "GET", "path": "/health/ready"}
    before = sample("http_requests_total", status=str(code), **labels)
    duration = sample("http_request_duration_seconds_count", **labels)
    response = await api_client.get("/health/ready")
    assert response.status_code == code
    assert response.json() == body
    connection.fetchval.assert_awaited_once_with("SELECT 1", timeout=0.5)
    assert sample("http_requests_total", status=str(code), **labels) == before
    assert sample("http_request_duration_seconds_count", **labels) == duration


async def test_pool_exhausted(api_client, monkeypatch):
    pool = AsyncMock()
    pool.acquire.side_effect = TimeoutError
    monkeypatch.setattr(database, "_pool", pool)
    response = await api_client.post("/async_predict", json={"item_id": 1})
    assert response.status_code == 503
    assert 0 < pool.acquire.await_args.kwargs["timeout"] < 1


@pytest.mark.parametrize("operation", ["get", "set"])
async def test_redis_failure(api_client, connection, advertisement, operation, monkeypatch):
    redis = AsyncMock()
    redis.get.return_value = None
    getattr(redis, operation).side_effect = RedisConnectionError("offline")
    monkeypatch.setattr(prediction_cache, "client", redis)
    connection.fetchrow.return_value = advertisement
    before = sample("cache_requests_total", result="error")

    response = await api_client.get("/simple_predict?item_id=10")

    assert response.status_code == 200
    assert response.json() is True
    assert sample("cache_requests_total", result="error") - before == 1
    connection.fetchrow.assert_awaited_once()


async def test_redis_timeout_after_version_read(
    api_client, connection, advertisement, monkeypatch
):
    redis = AsyncMock()
    redis.get.side_effect = ["v1", RedisTimeoutError("timeout")]
    monkeypatch.setattr(prediction_cache, "client", redis)
    connection.fetchrow.return_value = advertisement
    errors = sample("cache_requests_total", result="error")
    misses = sample("cache_requests_total", result="miss")
    hits = sample("cache_requests_total", result="hit")

    response = await api_client.get("/simple_predict?item_id=10")

    assert response.status_code == 200
    assert response.json() is True
    assert sample("cache_requests_total", result="error") - errors == 1
    assert sample("cache_requests_total", result="miss") == misses
    assert sample("cache_requests_total", result="hit") == hits


@pytest.mark.parametrize("endpoint", ["/predict", "/simple_predict"])
@pytest.mark.parametrize("result", ["timeout", "error", "rejected"])
async def test_model_unavailable(
    api_client, endpoint, result, connection, advertisement, monkeypatch, model_sleep
):
    connection.fetchrow.return_value = advertisement
    cache = AsyncMock(spec=PredictionCache)
    cache.get.return_value = None
    monkeypatch.setattr(predictions, "_cache", cache)
    slots = asyncio.Semaphore(1)
    monkeypatch.setattr(prediction, "model_slots", slots)
    monkeypatch.setattr(prediction, "MODEL_DELAY_MIN_S", 0.05)
    monkeypatch.setattr(prediction, "MODEL_DELAY_MAX_S", 0.05)
    monkeypatch.setattr(prediction, "MODEL_TIMEOUT_S", 0.005)
    monkeypatch.setattr(prediction, "MODEL_QUEUE_TIMEOUT_S", 0.005)

    if result == "timeout":
        model_sleep.side_effect = asyncio.sleep
    elif result == "error":
        monkeypatch.setattr(prediction, "MODEL_FAILURE_RATE", 1)
    else:
        await slots.acquire()

    active = sample("model_in_flight")
    rejected = sample("model_rejected_total")
    calls = sample("model_predictions_total", result=result)
    duration = sample("model_prediction_duration_seconds_count")
    if endpoint == "/predict":
        response = await api_client.post(endpoint, json=advertisement)
    else:
        response = await api_client.get(endpoint, params={"item_id": 10})

    assert response.status_code == 503
    assert sample("model_in_flight") == active
    cache.set.assert_not_awaited()
    if result == "rejected":
        assert response.headers["Retry-After"] == "1"
        assert sample("model_rejected_total") - rejected == 1
        assert sample("model_prediction_duration_seconds_count") == duration
        model_sleep.assert_not_awaited()
    else:
        assert "/async_predict" in response.json()["detail"]
        assert sample("model_predictions_total", result=result) - calls == 1
        assert sample("model_prediction_duration_seconds_count") - duration == 1
        assert not slots.locked()


@pytest.mark.integration
@pytest.mark.parametrize("value", [b"bad-json", b"\xff"], ids=["json", "utf8"])
async def test_corrupt_prediction_is_replaced(
    api_client, saved_advertisement, redis_cache, model_sleep, value
):
    _, item_id = saved_advertisement
    url = f"/simple_predict?item_id={item_id}"
    key = await redis_cache.resolve(f"item:{item_id}")
    await redis_cache.client.set(key.name, value, ex=30)
    errors = sample("cache_requests_total", result="error")
    misses = sample("cache_requests_total", result="miss")
    hits = sample("cache_requests_total", result="hit")

    response = await api_client.get(url)
    assert response.status_code == 200
    assert response.json() is True
    assert sample("cache_requests_total", result="error") - errors == 1
    assert sample("cache_requests_total", result="miss") == misses
    assert sample("cache_requests_total", result="hit") == hits
    assert await redis_cache.get(key) == "true"

    assert (await api_client.get(url)).json() is True
    assert sample("cache_requests_total", result="hit") - hits == 1
    model_sleep.assert_awaited_once()


@pytest.mark.integration
async def test_redis_wrong_type_falls_back_to_db(
    api_client, saved_advertisement, redis_cache, model_sleep
):
    _, item_id = saved_advertisement
    key = await redis_cache.resolve(f"item:{item_id}")
    await redis_cache.client.lpush(key.name, "invalid")
    errors = sample("cache_requests_total", result="error")

    response = await api_client.get("/simple_predict", params={"item_id": item_id})

    assert response.status_code == 200
    assert response.json() is True
    assert sample("cache_requests_total", result="error") - errors == 1
    model_sleep.assert_awaited_once()


@pytest.mark.integration
async def test_changed_request_counts_as_miss(
    api_client, saved_advertisement, advertisement, model_sleep
):
    _, item_id = saved_advertisement
    advertisement["item_id"] = item_id
    assert (await api_client.post("/predict", json=advertisement)).json() is True
    hits = sample("cache_requests_total", result="hit")
    misses = sample("cache_requests_total", result="miss")

    advertisement["images_qty"] = 1
    assert (await api_client.post("/predict", json=advertisement)).json() is False
    assert sample("cache_requests_total", result="miss") - misses == 1
    assert sample("cache_requests_total", result="hit") == hits

    assert (await api_client.post("/predict", json=advertisement)).json() is False
    assert sample("cache_requests_total", result="hit") - hits == 1
    assert model_sleep.await_count == 2


@pytest.mark.integration
@pytest.mark.parametrize(
    ("saved_advertisement", "result"), [((False, 0), "violation"), ((True, 0), "ok")],
    indirect=["saved_advertisement"],
)
async def test_cached_answer_when_model_busy(
    api_client, saved_advertisement, result, monkeypatch, model_sleep
):
    _, item_id = saved_advertisement
    url = f"/simple_predict?item_id={item_id}"
    slots = asyncio.Semaphore(1)
    monkeypatch.setattr(prediction, "model_slots", slots)
    hits = sample("cache_requests_total", result="hit")
    misses = sample("cache_requests_total", result="miss")
    calls = sample("model_predictions_total", result=result)

    first = await api_client.get(url)
    async with slots:
        cached = await api_client.get(url)

    assert first.status_code == cached.status_code == 200
    assert first.json() == cached.json() == (result == "violation")
    assert sample("cache_requests_total", result="hit") - hits == 1
    assert sample("cache_requests_total", result="miss") - misses == 1
    assert sample("model_predictions_total", result=result) - calls == 1
    model_sleep.assert_awaited_once()


async def test_shared_model_limit_and_recovery(
    api_client, advertisement, connection, cache_mock, model_sleep, monkeypatch
):
    connection.fetchrow.return_value = advertisement
    monkeypatch.setattr(predictions, "_cache", cache_mock)
    monkeypatch.setattr(prediction, "model_slots", asyncio.Semaphore(1))
    monkeypatch.setattr(prediction, "MODEL_QUEUE_TIMEOUT_S", 0.01)
    started = asyncio.Event()
    resume = asyncio.Event()

    async def pause(delay):
        started.set()
        await resume.wait()

    model_sleep.side_effect = pause
    active = sample("model_in_flight")
    requests = sample("http_in_flight_requests")
    first = asyncio.create_task(api_client.get("/simple_predict?item_id=10"))
    try:
        await asyncio.wait_for(started.wait(), timeout=1)
        database.connect_db.return_value.__aexit__.assert_awaited_once()
        assert sample("model_in_flight") - active == 1
        assert sample("http_in_flight_requests") - requests == 1
        rejected = await api_client.post("/predict", json=advertisement)
        assert rejected.status_code == 503
        assert rejected.headers["Retry-After"] == "1"
    finally:
        resume.set()
        response = await first

    assert response.status_code == 200
    assert (await api_client.post("/predict", json=advertisement)).status_code == 200
    assert sample("model_in_flight") == active
    assert sample("http_in_flight_requests") == requests


async def test_cancelled_prediction_releases_slot(advertisement, model_sleep, monkeypatch):
    slots = asyncio.Semaphore(1)
    monkeypatch.setattr(prediction, "model_slots", slots)
    started = asyncio.Event()

    async def pause(delay):
        started.set()
        await asyncio.Event().wait()

    model_sleep.side_effect = pause
    before = sample("model_in_flight")
    request = PredictRequest(**advertisement)
    task = asyncio.create_task(prediction.predict_sync(request))
    await asyncio.wait_for(started.wait(), timeout=1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert not slots.locked()
    assert sample("model_in_flight") == before
    model_sleep.side_effect = None
    assert await prediction.predict_sync(request) is True


async def test_concurrent_request_ids(
    api_client, advertisement, connection, cache_mock, audit_log, monkeypatch
):
    monkeypatch.setattr(predictions, "_cache", cache_mock)
    before = trace_id.get()
    responses = await asyncio.gather(
        api_client.post("/predict", json=advertisement, headers={"X-Request-ID": "bike"}),
        api_client.post("/predict", json={**advertisement, "item_id": 11}),
        api_client.post("/predict", json={**advertisement, "item_id": 12}),
    )
    ids = [response.headers["X-Request-ID"] for response in responses]
    assert ids[0] == "bike"
    assert all(ids) and len(set(ids)) == 3
    assert trace_id.get() == before
    records = [json.loads(line) for line in audit_log.read_text().splitlines()]
    assert {row["item_id"]: row["trace_id"] for row in records} == dict(enumerate(ids, 10))
