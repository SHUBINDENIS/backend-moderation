from asyncpg import Connection, Pool

from schemas import PredictionRequest


class AdvertisementRepository:
    def __init__(self, database: Pool | Connection) -> None:
        self._database = database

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
            WHERE a.id = $1
            """,
            item_id,
        )
        return PredictionRequest(**dict(record)) if record is not None else None
