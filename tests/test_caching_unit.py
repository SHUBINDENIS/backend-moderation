"""Юнит-тесты кэширования на уровне хранилища, репозиториев, API и воркера."""

from contextlib import asynccontextmanager
from datetime import UTC, datetime
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from aiokafka.structs import ConsumerRecord
from fastapi import FastAPI
from fastapi.testclient import TestClient

from dependencies import (
    get_advertisement_repository,
    get_moderation_service,
    get_prediction_cache,
)
from jobs import moderation_worker as worker
from repositories.advertisements import AdvertisementRepository
from repositories.moderation_tasks import REQUESTS_TOPIC, ModerationTaskRepository
from schemas import ModerationResult, PredictionRequest
from services.moderation import ModerationService
from storages.prediction_cache import (
    FINAL_RESULT_TTL_SECONDS,
    ITEM_PREDICTION_TTL_SECONDS,
    PENDING_RESULT_TTL_SECONDS,
    RedisPredictionCache,
)


def _mock_pool_with_connection(connection: AsyncMock) -> Mock:
    @asynccontextmanager
    async def transaction():
        yield

    @asynccontextmanager
    async def acquire():
        yield connection

    connection.transaction = transaction
    pool = Mock()
    pool.acquire = acquire
    pool.fetchrow = AsyncMock()
    return pool


@pytest.mark.anyio
async def test_task_repository_returns_cached_result_without_db_query() -> None:
    expected = ModerationResult(
        task_id=7, status="completed", is_violation=True, error_message=None
    )
    pool = Mock()
    pool.fetchrow = AsyncMock()
    cache = AsyncMock()
    cache.get_task_result.return_value = expected

    result = await ModerationTaskRepository(pool, cache=cache).get(7)

    assert result == expected
    cache.get_task_result.assert_awaited_once_with(7)
    pool.fetchrow.assert_not_awaited()
    cache.set_task_result.assert_not_awaited()


@pytest.mark.anyio
async def test_task_repository_reads_db_and_populates_cache_on_miss() -> None:
    pool = Mock()
    pool.fetchrow = AsyncMock(
        return_value={
            "task_id": 8,
            "status": "completed",
            "is_violation": False,
            "error_message": None,
        }
    )
    cache = AsyncMock()
    cache.get_task_result.return_value = None

    result = await ModerationTaskRepository(pool, cache=cache).get(8)

    expected = ModerationResult(
        task_id=8, status="completed", is_violation=False, error_message=None
    )
    assert result == expected
    cache.get_task_result.assert_awaited_once_with(8)
    pool.fetchrow.assert_awaited_once()
    cache.set_task_result.assert_awaited_once_with(expected)


@pytest.mark.anyio
async def test_task_repository_does_not_cache_missing_task() -> None:
    pool = Mock()
    pool.fetchrow = AsyncMock(return_value=None)
    cache = AsyncMock()
    cache.get_task_result.return_value = None

    result = await ModerationTaskRepository(pool, cache=cache).get(999)

    assert result is None
    cache.get_task_result.assert_awaited_once_with(999)
    pool.fetchrow.assert_awaited_once()
    cache.set_task_result.assert_not_awaited()


@pytest.mark.anyio
async def test_task_repository_create_invalidates_item_cache() -> None:
    connection = AsyncMock()
    connection.fetchrow.return_value = {"id": 15, "created_at": datetime.now(UTC)}
    pool = _mock_pool_with_connection(connection)
    cache = AsyncMock()

    task_id = await ModerationTaskRepository(pool, cache=cache).create(42)

    assert task_id == 15
    cache.delete_item_prediction.assert_awaited_once_with(42)


@pytest.mark.anyio
async def test_advertisement_close_invalidates_item_and_task_caches() -> None:
    connection = AsyncMock()
    connection.fetchval.return_value = 55
    connection.fetch.return_value = [{"id": 101}, {"id": 102}]
    pool = _mock_pool_with_connection(connection)
    cache = AsyncMock()

    deleted = await AdvertisementRepository(pool, cache=cache).close(55)

    assert deleted == [101, 102]
    cache.delete_item_prediction.assert_awaited_once_with(55)
    cache.delete_task_results.assert_awaited_once_with([101, 102])


@pytest.mark.anyio
async def test_advertisement_close_skips_invalidation_when_not_found() -> None:
    connection = AsyncMock()
    connection.fetchval.return_value = None
    pool = _mock_pool_with_connection(connection)
    cache = AsyncMock()

    deleted = await AdvertisementRepository(pool, cache=cache).close(55)

    assert deleted is None
    cache.delete_item_prediction.assert_not_awaited()
    cache.delete_task_results.assert_not_awaited()


@pytest.mark.parametrize("cached_verdict", [True, False])
def test_simple_predict_uses_cache_hit_and_skips_db_and_model(
    app: FastAPI, client: TestClient, cached_verdict: bool
) -> None:
    repository = AsyncMock(spec=AdvertisementRepository)
    repository.get_cached_prediction.return_value = cached_verdict
    service = Mock(spec=ModerationService)
    app.dependency_overrides[get_advertisement_repository] = lambda: repository
    app.dependency_overrides[get_moderation_service] = lambda: service

    response = client.get("/simple_predict", params={"item_id": 77})

    assert response.status_code == 200
    assert response.json() is cached_verdict
    repository.get_cached_prediction.assert_awaited_once_with(77)
    repository.get_prediction_data.assert_not_awaited()
    service.predict.assert_not_called()
    repository.save_cached_prediction.assert_not_awaited()


def test_simple_predict_populates_cache_on_miss(
    app: FastAPI, client: TestClient, payload: dict
) -> None:
    repository = AsyncMock(spec=AdvertisementRepository)
    repository.get_cached_prediction.return_value = None
    advertisement = PredictionRequest(**payload)
    repository.get_prediction_data.return_value = advertisement
    service = Mock(spec=ModerationService)
    service.predict.return_value = True
    app.dependency_overrides[get_advertisement_repository] = lambda: repository
    app.dependency_overrides[get_moderation_service] = lambda: service

    response = client.get("/simple_predict", params={"item_id": payload["item_id"]})

    assert response.status_code == 200
    assert response.json() is True
    repository.get_cached_prediction.assert_awaited_once_with(payload["item_id"])
    repository.get_prediction_data.assert_awaited_once_with(payload["item_id"])
    service.predict.assert_called_once_with(advertisement)
    repository.save_cached_prediction.assert_awaited_once_with(payload["item_id"], True)


def test_predict_updates_cache_when_configured(
    app: FastAPI, client: TestClient, payload: dict
) -> None:
    cache = AsyncMock()
    app.dependency_overrides[get_prediction_cache] = lambda: cache

    response = client.post("/predict", json=payload)

    assert response.status_code == 200
    assert response.json() is True
    cache.set_item_prediction.assert_awaited_once_with(payload["item_id"], True)


@pytest.mark.anyio
async def test_redis_storage_uses_expected_keys_and_ttls() -> None:
    redis_client = AsyncMock()
    storage = RedisPredictionCache(redis_client, key_prefix="mod")

    pending = ModerationResult(
        task_id=1, status="pending", is_violation=None, error_message=None
    )
    completed = ModerationResult(
        task_id=2, status="completed", is_violation=True, error_message=None
    )

    await storage.set_task_result(pending)
    await storage.set_task_result(completed)
    await storage.set_item_prediction(10, True)
    await storage.delete_task_result(1)
    await storage.delete_task_results([2, 3])
    await storage.delete_item_prediction(10)

    redis_client.set.assert_any_await(
        "mod:task:1", pending.model_dump_json(), ex=PENDING_RESULT_TTL_SECONDS
    )
    redis_client.set.assert_any_await(
        "mod:task:2", completed.model_dump_json(), ex=FINAL_RESULT_TTL_SECONDS
    )
    redis_client.set.assert_any_await("mod:item:10", "1", ex=ITEM_PREDICTION_TTL_SECONDS)
    redis_client.delete.assert_any_await("mod:task:1")
    redis_client.delete.assert_any_await("mod:task:2", "mod:task:3")
    redis_client.delete.assert_any_await("mod:item:10")


@pytest.mark.anyio
async def test_worker_process_event_invalidates_task_and_item_cache(payload: dict) -> None:
    connection = AsyncMock()
    connection.fetchval.side_effect = [uuid4(), "pending"]
    connection.fetchrow.return_value = payload
    pool = _mock_pool_with_connection(connection)
    service = Mock(spec=ModerationService)
    service.predict.return_value = True
    cache = AsyncMock()
    event = worker.ModerationEvent(
        event_id=uuid4(),
        task_id=33,
        item_id=payload["item_id"],
        created_at=datetime.now(UTC),
    )

    await worker.process_event(pool, service, event, cache=cache)

    cache.delete_task_result.assert_awaited_once_with(33)
    cache.delete_item_prediction.assert_awaited_once_with(payload["item_id"])


@pytest.mark.anyio
async def test_worker_send_to_dlq_invalidates_task_cache() -> None:
    connection = AsyncMock()
    connection.fetchval.return_value = uuid4()
    pool = _mock_pool_with_connection(connection)
    producer = AsyncMock()
    cache = AsyncMock()
    identity = worker.TaskIdentity(event_id=uuid4(), task_id=44, item_id=10)
    message = ConsumerRecord(
        REQUESTS_TOPIC, 0, 1, 0, 0, b"10", b'{"bad": 1}', None, 2, 10, ()
    )

    await worker.send_to_dlq(
        pool, producer, message, identity, RuntimeError("boom"), attempts=1, cache=cache
    )

    cache.delete_task_result.assert_awaited_once_with(44)
