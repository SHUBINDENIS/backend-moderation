import json
from uuid import uuid4

from asyncpg import Pool

from schemas import ModerationResult
from storages.prediction_cache import PredictionCache

REQUESTS_TOPIC = "moderation.requests"
DLQ_TOPIC = f"{REQUESTS_TOPIC}.dlq"


class ModerationTaskRepository:
    def __init__(self, pool: Pool, cache: PredictionCache | None = None) -> None:
        self._pool = pool
        self._cache = cache

    async def create(self, item_id: int) -> int | None:
        async with self._pool.acquire() as connection, connection.transaction():
            task = await connection.fetchrow(
                """
                INSERT INTO moderation_results (item_id)
                SELECT id FROM advertisements WHERE id = $1 AND NOT is_closed
                RETURNING id, created_at
                """,
                item_id,
            )
            if task is None:
                return None

            event_id = uuid4()
            payload = {
                "event_id": str(event_id),
                "task_id": task["id"],
                "item_id": item_id,
                "created_at": task["created_at"].isoformat(),
            }
            await connection.execute(
                """
                INSERT INTO outbox (event_id, topic, key, payload)
                VALUES ($1, $2, $3, $4::jsonb)
                """,
                event_id,
                REQUESTS_TOPIC,
                str(item_id),
                json.dumps(payload),
            )
            task_id: int = task["id"]

        if self._cache is not None:
            await self._cache.delete_item_prediction(item_id)
        return task_id

    async def get(self, task_id: int) -> ModerationResult | None:
        if self._cache is not None:
            cached = await self._cache.get_task_result(task_id)
            if cached is not None:
                return cached

        row = await self._pool.fetchrow(
            """
            SELECT id AS task_id, status, is_violation, error_message
            FROM moderation_results WHERE id = $1
            """,
            task_id,
        )
        if row is None:
            return None

        result = ModerationResult(**dict(row))
        if self._cache is not None:
            await self._cache.set_task_result(result)
        return result

    async def invalidate(self, task_id: int, item_id: int | None = None) -> None:
        if self._cache is None:
            return
        await self._cache.delete_task_result(task_id)
        if item_id is not None:
            await self._cache.delete_item_prediction(item_id)
