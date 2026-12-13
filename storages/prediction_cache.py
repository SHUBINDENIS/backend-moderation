"""Redis-хранилище кэша результатов модерации объявлений."""

from collections.abc import Sequence
from typing import Protocol

from redis.asyncio import Redis

from schemas import ModerationResult

# Выбор TTL:
# 1. Финальные результаты модерации (`completed` и `failed`) и предсказания по `item_id`
#    редко меняются до закрытия объявления (/close) или повторной модерации, где кэш
#    инвалидируется явно. TTL 1 час (3600 с) разгружает PostgreSQL при повторных чтениях
#    и ограничивает рост памяти Redis для старых объявлений и задач.
# 2. Промежуточный статус `pending` быстро устаревает (воркер обрабатывает задачу за
#    0.1–6 с + задержка очереди). Короткий TTL 15 с сглаживает частый polling клиентов,
#    сохраняя жёсткую верхнюю границу устаревания даже при сбое явной инвалидации.
FINAL_RESULT_TTL_SECONDS = 3600
PENDING_RESULT_TTL_SECONDS = 15
ITEM_PREDICTION_TTL_SECONDS = 3600


class PredictionCache(Protocol):
    async def get_task_result(self, task_id: int) -> ModerationResult | None: ...

    async def set_task_result(
        self, result: ModerationResult, ttl: int | None = None
    ) -> None: ...

    async def delete_task_result(self, task_id: int) -> None: ...

    async def delete_task_results(self, task_ids: Sequence[int]) -> None: ...

    async def get_item_prediction(self, item_id: int) -> bool | None: ...

    async def set_item_prediction(
        self, item_id: int, is_violation: bool, ttl: int | None = None
    ) -> None: ...

    async def delete_item_prediction(self, item_id: int) -> None: ...


class RedisPredictionCache:
    """Хранит результаты асинхронных задач и предсказаний по объявлениям в Redis."""

    def __init__(
        self,
        client: Redis,
        *,
        key_prefix: str = "moderation",
        final_ttl: int = FINAL_RESULT_TTL_SECONDS,
        pending_ttl: int = PENDING_RESULT_TTL_SECONDS,
        item_ttl: int = ITEM_PREDICTION_TTL_SECONDS,
    ) -> None:
        self._client = client
        self._key_prefix = key_prefix
        self._final_ttl = final_ttl
        self._pending_ttl = pending_ttl
        self._item_ttl = item_ttl

    def task_key(self, task_id: int) -> str:
        return f"{self._key_prefix}:task:{task_id}"

    def item_key(self, item_id: int) -> str:
        return f"{self._key_prefix}:item:{item_id}"

    def ttl_for_result(self, result: ModerationResult) -> int:
        if result.status == "pending":
            return self._pending_ttl
        return self._final_ttl

    async def get_task_result(self, task_id: int) -> ModerationResult | None:
        raw = await self._client.get(self.task_key(task_id))
        if raw is None:
            return None
        return ModerationResult.model_validate_json(raw)

    async def set_task_result(
        self, result: ModerationResult, ttl: int | None = None
    ) -> None:
        effective_ttl = self.ttl_for_result(result) if ttl is None else ttl
        await self._client.set(
            self.task_key(result.task_id),
            result.model_dump_json(),
            ex=effective_ttl,
        )

    async def delete_task_result(self, task_id: int) -> None:
        await self._client.delete(self.task_key(task_id))

    async def delete_task_results(self, task_ids: Sequence[int]) -> None:
        keys = [self.task_key(task_id) for task_id in task_ids]
        if keys:
            await self._client.delete(*keys)

    async def get_item_prediction(self, item_id: int) -> bool | None:
        raw = await self._client.get(self.item_key(item_id))
        if raw is None:
            return None
        value = raw.decode() if isinstance(raw, bytes) else str(raw)
        if value == "1":
            return True
        if value == "0":
            return False
        return None

    async def set_item_prediction(
        self, item_id: int, is_violation: bool, ttl: int | None = None
    ) -> None:
        effective_ttl = self._item_ttl if ttl is None else ttl
        await self._client.set(
            self.item_key(item_id),
            "1" if is_violation else "0",
            ex=effective_ttl,
        )

    async def delete_item_prediction(self, item_id: int) -> None:
        await self._client.delete(self.item_key(item_id))
