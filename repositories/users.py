from asyncpg import Pool


class UserRepository:
    def __init__(self, pool: Pool) -> None:
        self._pool = pool

    async def create(
        self,
        first_name: str,
        last_name: str,
        *,
        is_verified: bool = False,
        violations_qty: int = 0,
    ) -> int:
        return await self._pool.fetchval(
            """
            INSERT INTO users (first_name, last_name, is_verified, violations_qty)
            VALUES ($1, $2, $3, $4)
            RETURNING id
            """,
            first_name,
            last_name,
            is_verified,
            violations_qty,
        )
