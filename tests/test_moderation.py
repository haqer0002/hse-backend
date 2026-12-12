import json
from datetime import datetime
from uuid import UUID

import asyncpg
import pytest

from repositories import moderation

pytestmark = pytest.mark.anyio


@pytest.mark.integration
async def test_async_predict(db, api_client, saved_advertisement):
    _, item_id = saved_advertisement
    response = await api_client.post("/async_predict", json={"item_id": item_id})

    task = await db.fetchrow(
        "SELECT * FROM moderation_results WHERE item_id = $1", item_id
    )
    assert response.status_code == 200
    assert response.json() == {"task_id": task["id"], "status": "pending"}
    assert task["status"] == "pending"
    assert task["processed_at"] is None

    row = await db.fetchrow("SELECT * FROM outbox WHERE key = $1", str(item_id))
    assert row["topic"] == "moderation.requests"
    assert row["published_at"] is None
    payload = json.loads(row["payload"])
    assert set(payload) == {"event_id", "task_id", "item_id", "created_at"}
    assert payload["event_id"] == str(row["event_id"])
    assert payload["task_id"] == task["id"]
    assert payload["item_id"] == item_id
    assert datetime.fromisoformat(payload["created_at"]) == task["created_at"]


@pytest.mark.integration
async def test_async_predict_item_not_found(api_client, missing_item_id):
    response = await api_client.post(
        "/async_predict", json={"item_id": missing_item_id}
    )
    assert response.status_code == 404


@pytest.mark.parametrize(
    "value", [None, True, 0, -1, 2_147_483_648, 1.5, "1", "bike"]
)
async def test_invalid_item_id(api_client, value):
    response = await api_client.post("/async_predict", json={"item_id": value})
    assert response.status_code == 400


async def test_missing_item_id(api_client):
    response = await api_client.post("/async_predict", json={})
    assert response.status_code == 400


@pytest.mark.integration
async def test_outbox_failure_rolls_back_task(db, pending_event, monkeypatch):
    item_id = pending_event["item_id"]
    monkeypatch.setattr(moderation, "uuid4", lambda: UUID(pending_event["event_id"]))

    with pytest.raises(asyncpg.UniqueViolationError):
        await moderation.ModerationRepository(db).create(item_id)

    assert await db.fetchval(
        "SELECT count(*) FROM moderation_results WHERE item_id = $1", item_id
    ) == 1


@pytest.mark.integration
@pytest.mark.parametrize(
    ("status", "result", "error"),
    [
        ("pending", None, None),
        ("completed", False, None),
        ("failed", None, "Item not found"),
    ],
)
async def test_moderation_result(db, api_client, pending_event, status, result, error):
    task_id = pending_event["task_id"]
    if status != "pending":
        await db.execute(
            """
            UPDATE moderation_results
            SET status = $2, is_violation = $3, error_message = $4, processed_at = now()
            WHERE id = $1
            """,
            task_id,
            status,
            result,
            error,
        )
    response = await api_client.get(f"/moderation_result/{task_id}")

    assert response.status_code == 200
    assert response.json() == {
        "task_id": task_id,
        "status": status,
        "is_violation": result,
        "error_message": error,
    }


@pytest.mark.integration
async def test_missing_task(db, api_client, pending_event):
    task_id = pending_event["task_id"]
    await db.execute("DELETE FROM moderation_results WHERE id = $1", task_id)
    response = await api_client.get(f"/moderation_result/{task_id}")
    assert response.status_code == 404


@pytest.mark.parametrize("task_id", ["bike", "1.5", 0, -1, 2_147_483_648])
async def test_invalid_task_id(api_client, task_id):
    response = await api_client.get(f"/moderation_result/{task_id}")
    assert response.status_code == 400
