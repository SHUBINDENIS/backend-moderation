"""Интеграционные тесты Redis-кэша, инвалидации и закрытия объявлений (/close)."""

from unittest.mock import AsyncMock, Mock

import asyncpg
import pytest
from aiokafka.structs import ConsumerRecord
from fastapi import FastAPI
from httpx import AsyncClient
from redis.asyncio import Redis

from dependencies import get_moderation_service
from jobs import moderation_worker as worker
from repositories.advertisements import AdvertisementRepository
from repositories.moderation_tasks import REQUESTS_TOPIC, ModerationTaskRepository
from repositories.users import UserRepository
from schemas import ModerationResult
from services.moderation import ModerationService
from storages.prediction_cache import (
    FINAL_RESULT_TTL_SECONDS,
    ITEM_PREDICTION_TTL_SECONDS,
    PENDING_RESULT_TTL_SECONDS,
    RedisPredictionCache,
)

pytestmark = [pytest.mark.anyio, pytest.mark.integration]


async def test_redis_storage_task_result_crud_and_ttl(
    redis_client: Redis, redis_cache: RedisPredictionCache
) -> None:
    pending = ModerationResult(
        task_id=101, status="pending", is_violation=None, error_message=None
    )
    completed = ModerationResult(
        task_id=102, status="completed", is_violation=True, error_message=None
    )
    failed = ModerationResult(
        task_id=103, status="failed", is_violation=None, error_message="missing item"
    )

    assert await redis_cache.get_task_result(101) is None

    await redis_cache.set_task_result(pending)
    await redis_cache.set_task_result(completed)
    await redis_cache.set_task_result(failed)

    assert await redis_cache.get_task_result(101) == pending
    assert await redis_cache.get_task_result(102) == completed
    assert await redis_cache.get_task_result(103) == failed

    pending_ttl = await redis_client.ttl(redis_cache.task_key(101))
    completed_ttl = await redis_client.ttl(redis_cache.task_key(102))
    failed_ttl = await redis_client.ttl(redis_cache.task_key(103))
    assert 0 < pending_ttl <= PENDING_RESULT_TTL_SECONDS
    assert PENDING_RESULT_TTL_SECONDS < completed_ttl <= FINAL_RESULT_TTL_SECONDS
    assert PENDING_RESULT_TTL_SECONDS < failed_ttl <= FINAL_RESULT_TTL_SECONDS

    await redis_cache.delete_task_result(101)
    assert await redis_cache.get_task_result(101) is None

    await redis_cache.delete_task_results([102, 103])
    assert await redis_cache.get_task_result(102) is None
    assert await redis_cache.get_task_result(103) is None


async def test_redis_storage_item_prediction_crud_and_ttl(
    redis_client: Redis, redis_cache: RedisPredictionCache
) -> None:
    assert await redis_cache.get_item_prediction(501) is None

    await redis_cache.set_item_prediction(501, True)
    await redis_cache.set_item_prediction(502, False)

    assert await redis_cache.get_item_prediction(501) is True
    assert await redis_cache.get_item_prediction(502) is False

    ttl = await redis_client.ttl(redis_cache.item_key(501))
    assert 0 < ttl <= ITEM_PREDICTION_TTL_SECONDS

    await redis_cache.delete_item_prediction(501)
    assert await redis_cache.get_item_prediction(501) is None


async def test_simple_predict_caches_in_redis_and_avoids_repeat_model_call(
    full_app: FastAPI,
    full_client: AsyncClient,
    redis_cache: RedisPredictionCache,
) -> None:
    pool: asyncpg.Pool = full_app.state.db_pool
    seller_id = await UserRepository(pool).create("Иван", "Петров", is_verified=False)
    item_id = await AdvertisementRepository(pool).create(seller_id, "Стол", "Дубовый", 10, 0)

    service = Mock(spec=ModerationService)
    service.predict.return_value = True
    full_app.dependency_overrides[get_moderation_service] = lambda: service

    first = await full_client.get("/simple_predict", params={"item_id": item_id})
    assert first.status_code == 200
    assert first.json() is True
    assert service.predict.call_count == 1
    assert await redis_cache.get_item_prediction(item_id) is True

    second = await full_client.get("/simple_predict", params={"item_id": item_id})
    assert second.status_code == 200
    assert second.json() is True
    assert service.predict.call_count == 1


async def test_moderation_result_cached_and_invalidated_by_worker(
    full_app: FastAPI,
    full_client: AsyncClient,
    redis_client: Redis,
    redis_cache: RedisPredictionCache,
) -> None:
    pool: asyncpg.Pool = full_app.state.db_pool
    seller_id = await UserRepository(pool).create("Иван", "Петров", is_verified=False)
    item_id = await AdvertisementRepository(pool).create(seller_id, "Стол", "Дубовый", 10, 0)

    created = await full_client.post("/async_predict", json={"item_id": item_id})
    assert created.status_code == 202
    task_id = created.json()["task_id"]

    # Первый запрос читает БД и кэширует pending-статус с коротким TTL.
    pending_resp = await full_client.get(f"/moderation_result/{task_id}")
    assert pending_resp.status_code == 200
    assert pending_resp.json()["status"] == "pending"
    cached_pending = await redis_cache.get_task_result(task_id)
    assert cached_pending is not None and cached_pending.status == "pending"
    assert 0 < await redis_client.ttl(redis_cache.task_key(task_id)) <= PENDING_RESULT_TTL_SECONDS

    # Воркер завершает задачу и явно инвалидирует кэш.
    row = await pool.fetchrow("SELECT key, payload FROM outbox")
    message = ConsumerRecord(
        REQUESTS_TOPIC, 0, 1, 0, 0, row["key"].encode(), row["payload"].encode(), None, 1, 1, ()
    )
    service = Mock(spec=ModerationService)
    service.predict.return_value = True
    await worker.handle_with_retry(pool, service, AsyncMock(), message, cache=redis_cache)
    assert await redis_cache.get_task_result(task_id) is None

    # Следующий запрос читает свежий completed-результат и кэширует его с финальным TTL.
    completed_resp = await full_client.get(f"/moderation_result/{task_id}")
    assert completed_resp.status_code == 200
    assert completed_resp.json() == {
        "task_id": task_id,
        "status": "completed",
        "is_violation": True,
        "error_message": None,
    }
    cached_completed = await redis_cache.get_task_result(task_id)
    assert cached_completed is not None and cached_completed.status == "completed"
    assert (
        PENDING_RESULT_TTL_SECONDS
        < await redis_client.ttl(redis_cache.task_key(task_id))
        <= FINAL_RESULT_TTL_SECONDS
    )


async def test_close_advertisement_marks_closed_deletes_results_and_invalidates_cache(
    full_app: FastAPI,
    full_client: AsyncClient,
    redis_cache: RedisPredictionCache,
) -> None:
    pool: asyncpg.Pool = full_app.state.db_pool
    seller_id = await UserRepository(pool).create("Ольга", "Смирнова", is_verified=False)
    item_id = await AdvertisementRepository(pool).create(seller_id, "Стул", "Деревянный", 5, 0)

    # Заполняем кэш объявления и кэш задачи модерации.
    pred = await full_client.get("/simple_predict", params={"item_id": item_id})
    assert pred.status_code == 200
    assert await redis_cache.get_item_prediction(item_id) is True

    task_id = await ModerationTaskRepository(pool, cache=redis_cache).create(item_id)
    assert task_id is not None
    # Перезаписываем кэш объявления и кэш задачи, чтобы проверить полную очистку при /close.
    await redis_cache.set_item_prediction(item_id, True)
    task_resp = await full_client.get(f"/moderation_result/{task_id}")
    assert task_resp.status_code == 200
    assert await redis_cache.get_task_result(task_id) is not None

    close_resp = await full_client.post("/close", json={"item_id": item_id})
    assert close_resp.status_code == 200
    assert close_resp.json() == {
        "item_id": item_id,
        "is_closed": True,
        "deleted_tasks": 1,
    }

    assert (
        await pool.fetchval("SELECT is_closed FROM advertisements WHERE id = $1", item_id)
        is True
    )
    assert (
        await pool.fetchval(
            "SELECT count(*) FROM moderation_results WHERE item_id = $1", item_id
        )
        == 0
    )
    assert await redis_cache.get_item_prediction(item_id) is None
    assert await redis_cache.get_task_result(task_id) is None

    # После закрытия ни кэш, ни БД не отдают результаты по объявлению и его задачам.
    simple_after = await full_client.get("/simple_predict", params={"item_id": item_id})
    assert simple_after.status_code == 404
    assert (await full_client.post("/async_predict", json={"item_id": item_id})).status_code == 404
    assert (await full_client.get(f"/moderation_result/{task_id}")).status_code == 404


async def test_close_unknown_advertisement_returns_404_integration(
    full_client: AsyncClient,
) -> None:
    response = await full_client.post("/close", json={"item_id": 2**63 - 1})
    assert response.status_code == 404
    assert response.json() == {"detail": "Advertisement not found"}
