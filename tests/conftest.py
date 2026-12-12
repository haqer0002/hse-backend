import json
from contextlib import asynccontextmanager

import pytest
from fastapi.testclient import TestClient
from httpx import ASGITransport, AsyncClient

import database
from main import app
from repositories.items import ItemRepository
from repositories.predictions import PredictionRepository
from repositories.users import UserRepository
from routers.users import get_prediction_service
from services import audit
from services.prediction import PredictionService


@pytest.fixture
def advertisement():
    return {
        "seller_id": 1,
        "is_verified_seller": False,
        "item_id": 10,
        "name": "Велосипед",
        "description": "Городской велосипед",
        "category": 2,
        "images_qty": 0,
    }


@pytest.fixture
def repository():
    return PredictionRepository()


@pytest.fixture
def service(repository):
    return PredictionService(repository)


@pytest.fixture
def client(service, audit_log):
    app.dependency_overrides[get_prediction_service] = lambda: service
    try:
        with TestClient(app, raise_server_exceptions=False) as test_client:
            yield test_client
    finally:
        app.dependency_overrides.clear()


@pytest.fixture
def audit_log(tmp_path, monkeypatch):
    path = tmp_path / "predictions.jsonl"
    monkeypatch.setattr(audit, "AUDIT_LOG", path)
    return path


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
async def db(monkeypatch):
    async with database.connect_db() as connection:

        @asynccontextmanager
        async def test_connection():
            yield connection

        monkeypatch.setattr(database, "connect_db", test_connection)
        transaction = connection.transaction()
        await transaction.start()
        try:
            yield connection
        finally:
            await transaction.rollback()


@pytest.fixture
async def saved_advertisement(db, request):
    is_verified, images_qty = getattr(request, "param", (False, 0))
    seller_id = await UserRepository(db).create(
        first_name="Иван",
        last_name="Петров",
        is_verified=is_verified,
        violations_qty=2,
    )
    item_id = await ItemRepository(db).create(
        seller_id=seller_id,
        name="Велосипед",
        description="Городской велосипед",
        category=2,
        images_qty=images_qty,
    )
    return seller_id, item_id


@pytest.fixture
async def missing_item_id(db, saved_advertisement):
    _, item_id = saved_advertisement
    await db.execute("DELETE FROM items WHERE id = $1", item_id)
    return item_id


@pytest.fixture
async def api_client(audit_log):
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        yield client


@pytest.fixture
async def pending_event(db, api_client, saved_advertisement):
    _, item_id = saved_advertisement
    response = await api_client.post("/async_predict", json={"item_id": item_id})
    assert response.status_code == 200
    payload = await db.fetchval(
        "SELECT payload FROM outbox WHERE key = $1", str(item_id)
    )
    return json.loads(payload)
