import asyncio
import logging

import asyncpg
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

from config import database_url
from jobs.runtime import kafka_producer, pause_or_stop, shutdown_event

logger = logging.getLogger(__name__)


async def publish_next(pool: asyncpg.Pool, producer: AIOKafkaProducer) -> bool:
    async with pool.acquire() as connection, connection.transaction():
        event = await connection.fetchrow(
            """
            SELECT event_id, topic, key, payload FROM outbox AS current
            WHERE published_at IS NULL
              AND NOT EXISTS (
                  SELECT 1 FROM outbox AS earlier
                  WHERE earlier.published_at IS NULL
                    AND (earlier.topic, earlier.key) = (current.topic, current.key)
                    AND (earlier.created_at, earlier.event_id)
                        < (current.created_at, current.event_id)
              )
            ORDER BY created_at, event_id
            LIMIT 1
            FOR UPDATE SKIP LOCKED
            """
        )
        if event is None:
            return False

        await asyncio.wait_for(
            producer.send_and_wait(
                event["topic"], key=event["key"].encode(), value=event["payload"].encode()
            ),
            timeout=5,
        )
        await connection.execute(
            "UPDATE outbox SET published_at = now() WHERE event_id = $1", event["event_id"]
        )
        logger.info("Published event %s", event["event_id"])
    return True


async def run_relay(pool: asyncpg.Pool, stop: asyncio.Event) -> None:
    while not stop.is_set():
        producer = kafka_producer()
        try:
            await producer.start()
            while not stop.is_set():
                if not await publish_next(pool, producer):
                    await pause_or_stop(stop, 0.25)
        except (KafkaError, asyncpg.PostgresError, OSError, TimeoutError):
            logger.exception("Could not publish an outbox event. Retrying in 2 seconds")
        finally:
            await producer.stop()

        await pause_or_stop(stop, 2)


async def main() -> None:
    stop = shutdown_event()
    async with asyncpg.create_pool(
        database_url(), min_size=0, max_size=2, timeout=5, command_timeout=5
    ) as pool:
        await run_relay(pool, stop)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    asyncio.run(main())
