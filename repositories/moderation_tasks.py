import json
from uuid import uuid4

from asyncpg import Pool

from schemas import ModerationResult

REQUESTS_TOPIC = "moderation.requests"
DLQ_TOPIC = f"{REQUESTS_TOPIC}.dlq"


class ModerationTaskRepository:
    def __init__(self, pool: Pool) -> None:
        self._pool = pool

    async def create(self, item_id: int) -> int | None:
        async with self._pool.acquire() as connection, connection.transaction():
            task = await connection.fetchrow(
                """
                INSERT INTO moderation_results (item_id)
                SELECT id FROM advertisements WHERE id = $1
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
            return task["id"]

    async def get(self, task_id: int) -> ModerationResult | None:
        row = await self._pool.fetchrow(
            """
            SELECT id AS task_id, status, is_violation, error_message
            FROM moderation_results WHERE id = $1
            """,
            task_id,
        )
        return ModerationResult(**dict(row)) if row is not None else None
