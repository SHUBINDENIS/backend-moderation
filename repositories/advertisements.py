from asyncpg import Connection, Pool

from schemas import PredictionRequest
from storages.prediction_cache import PredictionCache


class AdvertisementRepository:
    def __init__(
        self,
        database: Pool | Connection,
        cache: PredictionCache | None = None,
    ) -> None:
        self._database = database
        self._cache = cache

    async def create(
        self,
        seller_id: int,
        name: str,
        description: str,
        category: int,
        images_qty: int,
    ) -> int:
        return await self._database.fetchval(
            """
            INSERT INTO advertisements (seller_id, name, description, category, images_qty)
            VALUES ($1, $2, $3, $4, $5)
            RETURNING id
            """,
            seller_id,
            name,
            description,
            category,
            images_qty,
        )

    async def get_prediction_data(self, item_id: int) -> PredictionRequest | None:
        record = await self._database.fetchrow(
            """
            SELECT a.id AS item_id, a.seller_id, u.is_verified AS is_verified_seller,
                   a.name, a.description, a.category, a.images_qty
            FROM advertisements AS a
            JOIN users AS u ON u.id = a.seller_id
            WHERE a.id = $1 AND NOT a.is_closed
            """,
            item_id,
        )
        return PredictionRequest(**dict(record)) if record is not None else None

    async def get_cached_prediction(self, item_id: int) -> bool | None:
        if self._cache is None:
            return None
        return await self._cache.get_item_prediction(item_id)

    async def save_cached_prediction(self, item_id: int, is_violation: bool) -> None:
        if self._cache is not None:
            await self._cache.set_item_prediction(item_id, is_violation)

    async def invalidate_cached_prediction(self, item_id: int) -> None:
        if self._cache is not None:
            await self._cache.delete_item_prediction(item_id)

    async def close(self, item_id: int) -> list[int] | None:
        """Отмечает объявление закрытым, удаляет результаты предсказаний и сбрасывает кэш."""
        deleted_task_ids = await self._close_in_db(item_id)
        if deleted_task_ids is None:
            return None
        if self._cache is not None:
            await self._cache.delete_item_prediction(item_id)
            await self._cache.delete_task_results(deleted_task_ids)
        return deleted_task_ids

    async def _close_in_db(self, item_id: int) -> list[int] | None:
        if isinstance(self._database, Connection):
            async with self._database.transaction():
                return await self._execute_close(self._database, item_id)
        async with self._database.acquire() as connection, connection.transaction():
            return await self._execute_close(connection, item_id)

    async def _execute_close(
        self, connection: Connection, item_id: int
    ) -> list[int] | None:
        closed_id = await connection.fetchval(
            """
            UPDATE advertisements
            SET is_closed = TRUE
            WHERE id = $1
            RETURNING id
            """,
            item_id,
        )
        if closed_id is None:
            return None
        rows = await connection.fetch(
            """
            DELETE FROM moderation_results
            WHERE item_id = $1
            RETURNING id
            """,
            item_id,
        )
        return [row["id"] for row in rows]
