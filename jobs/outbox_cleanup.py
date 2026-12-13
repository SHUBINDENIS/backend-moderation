import asyncio
import logging

import asyncpg

from config import database_url

LOCK_ID = 1725334641
logger = logging.getLogger(__name__)


async def cleanup(connection: asyncpg.Connection) -> bool:
    if not await connection.fetchval("SELECT pg_try_advisory_lock($1::bigint)", LOCK_ID):
        logger.info("Skipping cleanup: lock is held by another session")
        return False
    try:
        async with connection.transaction():
            outbox = await connection.execute(
                "DELETE FROM outbox WHERE published_at < now() - interval '1 day'"
            )
            processed = await connection.execute(
                "DELETE FROM processed_events WHERE processed_at < now() - interval '7 days'"
            )
        logger.info("Cleanup finished: outbox %s, processed_events %s", outbox, processed)
    finally:
        await connection.execute("SELECT pg_advisory_unlock($1::bigint)", LOCK_ID)
    return True


async def main() -> None:
    connection = await asyncpg.connect(database_url(), timeout=5, command_timeout=5)
    try:
        await cleanup(connection)
    finally:
        await connection.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    asyncio.run(main())
