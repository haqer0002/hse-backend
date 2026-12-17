import json
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from asyncpg import Connection
from fastapi.testclient import TestClient
from httpx import ASGITransport, AsyncClient
from redis.asyncio import Redis

import cache
import database
from main import app
from repositories.items import ItemRepository
from repositories.predictions import PredictionRepository
from repositories.users import UserRepository
from routers.users import get_prediction_service
from services import audit, prediction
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
def cache_mock():
    storage = AsyncMock(spec=cache.PredictionCache)
    storage.resolve.side_effect = lambda key: key
    storage.get.return_value = None
    return storage


@pytest.fixture
def connection(monkeypatch):
    connection = MagicMock(spec=Connection)
    connection.fetchval.return_value = None
    connect = MagicMock()
    connect.return_value.__aenter__.return_value = connection
    monkeypatch.setattr(database, "connect_db", connect)
    return connection


@pytest.fixture
def repository(cache_mock, connection):
    return PredictionRepository(cache_mock)


@pytest.fixture(autouse=True)
def model_sleep(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr(prediction, "sleep", sleep)
    return sleep


@pytest.fixture
def service(repository):
    return PredictionService(repository)


@pytest.fixture
def client(service, audit_log, monkeypatch):
    monkeypatch.setattr("main.configure_logging", lambda process: None)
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
async def redis_cache(monkeypatch, tmp_path):
    prefix = f"test:{uuid4()}"
    async with Redis.from_url(cache.REDIS_URL, decode_responses=True) as client:
        monkeypatch.setattr(cache.prediction_cache, "client", client)
        monkeypatch.setattr(cache.prediction_cache, "prefix", prefix)
        monkeypatch.setattr(cache, "GENERATION_DIR", tmp_path)
        try:
            yield cache.prediction_cache
        finally:
            keys = [key async for key in client.scan_iter(match=f"{prefix}:*")]
            if keys:
                await client.delete(*keys)


@pytest.fixture
async def db(monkeypatch, redis_cache):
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
