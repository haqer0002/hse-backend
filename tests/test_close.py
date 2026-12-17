import asyncio

import pytest

from repositories.items import ItemRepository
from repositories.moderation import ModerationRepository
from schemas.moderation import ModerationEvent

pytestmark = pytest.mark.anyio


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"item_id": None},
        {"item_id": True},
        {"item_id": "1"},
        {"item_id": 1.5},
        {"item_id": 0},
        {"item_id": -1},
        {"item_id": 2_147_483_648},
    ],
)
async def test_invalid_close_request(api_client, body):
    response = await api_client.post("/close", json=body)
    assert response.status_code == 400


@pytest.mark.integration
async def test_close_missing_item(api_client, missing_item_id):
    response = await api_client.post("/close", json={"item_id": missing_item_id})
    assert response.status_code == 404


@pytest.mark.integration
async def test_close_without_predictions(api_client, saved_advertisement):
    _, item_id = saved_advertisement
    for _ in range(2):
        response = await api_client.post("/close", json={"item_id": item_id})
        assert response.status_code == 204
        assert response.content == b""

    response = await api_client.get("/simple_predict", params={"item_id": item_id})
    assert response.status_code == 404
    response = await api_client.post("/async_predict", json={"item_id": item_id})
    assert response.status_code == 404


@pytest.mark.integration
async def test_close_removes_predictions(
    db, api_client, pending_event, redis_cache, advertisement
):
    event = ModerationEvent.model_validate(pending_event)
    item_id = event.item_id
    tasks = ModerationRepository(db)
    await tasks.complete(event, True)
    failed = await tasks.create(item_id)
    await tasks.fail(failed, "Model timeout")
    pending = await tasks.create(item_id)
    task_ids = [event.task_id, failed, pending]

    advertisement["item_id"] = item_id
    await api_client.post("/predict", json=advertisement)
    await api_client.get("/simple_predict", params={"item_id": item_id})
    for task_id in task_ids:
        await api_client.get(f"/moderation_result/{task_id}")

    keys = [f"request:{item_id}", f"item:{item_id}"]
    keys.extend(f"task:{task_id}" for task_id in task_ids)
    for key in keys:
        assert await redis_cache.get(key) is not None

    response = await api_client.post("/close", json={"item_id": item_id})
    assert response.status_code == 204
    assert await db.fetchval("SELECT is_closed FROM items WHERE id = $1", item_id)
    assert not await db.fetchval(
        "SELECT count(*) FROM moderation_results WHERE item_id = $1", item_id
    )
    for key in keys:
        assert await redis_cache.get(key) is None
    for task_id in task_ids:
        response = await api_client.get(f"/moderation_result/{task_id}")
        assert response.status_code == 404
    response = await api_client.get("/simple_predict", params={"item_id": item_id})
    assert response.status_code == 404


@pytest.mark.integration
async def test_close_during_predict(
    api_client, saved_advertisement, advertisement, redis_cache, model_sleep
):
    _, item_id = saved_advertisement
    advertisement["item_id"] = item_id
    started = asyncio.Event()
    resume = asyncio.Event()

    async def pause_model(delay):
        started.set()
        await resume.wait()

    model_sleep.side_effect = pause_model
    request = asyncio.create_task(api_client.post("/predict", json=advertisement))
    try:
        await asyncio.wait_for(started.wait(), timeout=2)
        response = await api_client.post("/close", json={"item_id": item_id})
        assert response.status_code == 204
    finally:
        resume.set()
        result = await request

    assert result.status_code == 200
    assert result.json() is True
    assert await redis_cache.get(f"request:{item_id}") is None

    repeat = await api_client.post("/predict", json=advertisement)
    assert repeat.status_code == 200
    assert await redis_cache.get(f"request:{item_id}") is None


@pytest.mark.integration
async def test_close_keeps_other_items(
    db, api_client, saved_advertisement, redis_cache
):
    seller_id, item_id = saved_advertisement
    other = await ItemRepository(db).create(seller_id, "Стол", "Дубовый", 2, 1)
    task_id = await ModerationRepository(db).create(other)
    url = f"/moderation_result/{task_id}"
    before = await api_client.get(url)
    assert before.status_code == 200

    await api_client.post("/close", json={"item_id": item_id})

    assert await redis_cache.get(f"task:{task_id}") is not None
    assert (await api_client.get(url)).json() == before.json()
    assert await db.fetchval(
        "SELECT item_id FROM moderation_results WHERE id = $1", task_id
    ) == other


@pytest.mark.integration
@pytest.mark.parametrize("endpoint", ["predict", "simple_predict"])
async def test_close_before_cache_write(
    api_client, saved_advertisement, advertisement, redis_cache, monkeypatch, endpoint
):
    _, item_id = saved_advertisement
    advertisement["item_id"] = item_id
    write = redis_cache.set

    async def close_before_write(name, value):
        response = await api_client.post("/close", json={"item_id": item_id})
        assert response.status_code == 204
        await write(name, value)

    url = f"/simple_predict?item_id={item_id}"
    with monkeypatch.context() as race:
        race.setattr(redis_cache, "set", close_before_write)
        if endpoint == "predict":
            await api_client.post("/predict", json=advertisement)
        else:
            await api_client.get(url)

    assert await redis_cache.get(f"request:{item_id}") is None
    assert await redis_cache.get(f"item:{item_id}") is None
    assert (await api_client.get(url)).status_code == 404


@pytest.mark.integration
async def test_close_during_simple_predict(
    api_client, saved_advertisement, redis_cache, model_sleep
):
    _, item_id = saved_advertisement

    async def close_during_prediction(delay):
        response = await api_client.post("/close", json={"item_id": item_id})
        assert response.status_code == 204

    model_sleep.side_effect = close_during_prediction
    response = await api_client.get("/simple_predict", params={"item_id": item_id})
    assert response.status_code == 404
    assert await redis_cache.get(f"item:{item_id}") is None
