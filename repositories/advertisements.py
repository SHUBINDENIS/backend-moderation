from asyncpg import Pool

from schemas import PredictionRequest


class AdvertisementRepository:
    def __init__(self, pool: Pool) -> None:
        self._pool = pool

    async def create(
        self,
        seller_id: int,
        name: str,
        description: str,
        category: int,
        images_qty: int,
    ) -> int:
        return await self._pool.fetchval(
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
        record = await self._pool.fetchrow(
            """
            SELECT a.id AS item_id, a.seller_id, u.is_verified AS is_verified_seller,
                   a.name, a.description, a.category, a.images_qty
            FROM advertisements AS a
            JOIN users AS u ON u.id = a.seller_id
            WHERE a.id = $1
            """,
            item_id,
        )
        return PredictionRequest(**dict(record)) if record is not None else None
