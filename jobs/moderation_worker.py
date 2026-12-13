import asyncio
import base64
import json
import logging
import random
from datetime import UTC, datetime
from uuid import UUID

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import CommitFailedError
from aiokafka.structs import ConsumerRecord
from pydantic import AwareDatetime, BaseModel, ConfigDict, ValidationError
from redis.asyncio import Redis

from config import database_url, redis_url
from jobs.runtime import kafka_bootstrap_servers, kafka_producer, shutdown_event
from repositories.advertisements import AdvertisementRepository
from repositories.moderation_tasks import DLQ_TOPIC, REQUESTS_TOPIC
from repositories.predictions import InMemoryPredictionRepository
from schemas import PositiveId
from services.moderation import ModerationService
from storages.prediction_cache import PredictionCache, RedisPredictionCache

logger = logging.getLogger(__name__)
GROUP_ID = "moderation-worker"
MAX_ATTEMPTS = 3
BASE_DELAY = 0.25
MAX_DELAY = 4.0
JITTER = 0.25
MODEL_TIMEOUT = 10


class TemporaryModerationError(Exception):
    pass


class PermanentModerationError(Exception):
    pass


class TaskIdentity(BaseModel):
    model_config = ConfigDict(strict=True)

    event_id: UUID
    task_id: PositiveId
    item_id: PositiveId


class ModerationEvent(TaskIdentity):
    model_config = ConfigDict(extra="forbid")

    created_at: AwareDatetime


def backoff_delay(attempt: int) -> float:
    return min(BASE_DELAY * 2**attempt, MAX_DELAY) + random.uniform(0, JITTER)


async def claim_event(connection: asyncpg.Connection, event_id: UUID) -> bool:
    return (
        await connection.fetchval(
            """
        INSERT INTO processed_events (event_id) VALUES ($1)
        ON CONFLICT DO NOTHING RETURNING event_id
        """,
            event_id,
        )
        is not None
    )


async def process_event(
    pool: asyncpg.Pool,
    service: ModerationService,
    event: ModerationEvent,
    cache: PredictionCache | None = None,
) -> None:
    updated = False
    try:
        async with pool.acquire() as connection, connection.transaction():
            if not await claim_event(connection, event.event_id):
                logger.info("Skipping duplicate event %s", event.event_id)
                return

            status = await connection.fetchval(
                """
                SELECT status FROM moderation_results
                WHERE id = $1 AND item_id = $2 FOR UPDATE
                """,
                event.task_id,
                event.item_id,
            )
            if status is None:
                raise PermanentModerationError("Moderation task not found for this item")
            if status != "pending":
                logger.info("Skipping finalized task %s", event.task_id)
                return

            advertisement = await AdvertisementRepository(connection).get_prediction_data(
                event.item_id
            )
            if advertisement is None:
                raise PermanentModerationError("Advertisement not found")

            result = await asyncio.wait_for(
                asyncio.to_thread(service.predict, advertisement), timeout=MODEL_TIMEOUT
            )
            await connection.execute(
                """
                UPDATE moderation_results
                SET status = 'completed', is_violation = $2, processed_at = now()
                WHERE id = $1
                """,
                event.task_id,
                result,
            )
            updated = True
    except (
        OSError,
        asyncpg.PostgresConnectionError,
        asyncpg.CannotConnectNowError,
        asyncpg.TooManyConnectionsError,
        asyncpg.QueryCanceledError,
        asyncpg.TransactionRollbackError,
    ) as error:
        raise TemporaryModerationError(str(error) or type(error).__name__) from error

    if updated and cache is not None:
        await cache.delete_task_result(event.task_id)
        await cache.delete_item_prediction(event.item_id)


async def send_to_dlq(
    pool: asyncpg.Pool,
    producer: AIOKafkaProducer,
    message: ConsumerRecord,
    identity: TaskIdentity | None,
    error: Exception,
    attempts: int,
    cache: PredictionCache | None = None,
) -> None:
    try:
        original = json.loads(message.value)
    except (TypeError, ValueError):
        original = {"base64": base64.b64encode(message.value).decode()} if message.value else None
    payload = json.dumps(
        {
            "original_message": original,
            "error_type": type(error).__name__,
            "error_message": str(error),
            "attempts": attempts,
            "failed_at": datetime.now(UTC).isoformat(),
            "topic": message.topic,
            "partition": message.partition,
            "offset": message.offset,
        }
    ).encode()

    if identity is None:
        await asyncio.wait_for(
            producer.send_and_wait(DLQ_TOPIC, key=message.key, value=payload), timeout=5
        )
        return

    updated = False
    async with pool.acquire() as connection, connection.transaction():
        if not await claim_event(connection, identity.event_id):
            logger.info("Skipping duplicate event %s", identity.event_id)
            return

        await connection.execute(
            """
            UPDATE moderation_results
            SET status = 'failed', error_message = $3, processed_at = now()
            WHERE id = $1 AND item_id = $2 AND status = 'pending'
            """,
            identity.task_id,
            identity.item_id,
            str(error),
        )
        await asyncio.wait_for(
            producer.send_and_wait(DLQ_TOPIC, key=message.key, value=payload), timeout=5
        )
        updated = True
    if updated and cache is not None:
        await cache.delete_task_result(identity.task_id)
    logger.warning("Sent task %s to DLQ after %s attempt(s)", identity.task_id, attempts)


async def handle_with_retry(
    pool: asyncpg.Pool,
    service: ModerationService,
    producer: AIOKafkaProducer,
    message: ConsumerRecord,
    cache: PredictionCache | None = None,
) -> None:
    try:
        event = ModerationEvent.model_validate_json(message.value)
    except ValidationError:
        error = PermanentModerationError("Invalid moderation event")
        try:
            identity = TaskIdentity.model_validate_json(message.value)
        except ValidationError:
            identity = None
        await send_to_dlq(pool, producer, message, identity, error, attempts=1, cache=cache)
        return

    for attempt in range(MAX_ATTEMPTS):
        try:
            await process_event(pool, service, event, cache=cache)
            return
        except PermanentModerationError as error:
            await send_to_dlq(
                pool, producer, message, event, error, attempts=attempt + 1, cache=cache
            )
            return
        except TemporaryModerationError as error:
            if attempt == MAX_ATTEMPTS - 1:
                await send_to_dlq(
                    pool, producer, message, event, error, attempts=attempt + 1, cache=cache
                )
                return
            logger.warning("Temporary error on task %s: %s", event.task_id, error)
            await asyncio.sleep(backoff_delay(attempt))


async def consume(
    pool: asyncpg.Pool,
    service: ModerationService,
    consumer: AIOKafkaConsumer,
    producer: AIOKafkaProducer,
    stop: asyncio.Event,
    cache: PredictionCache | None = None,
) -> None:
    while not stop.is_set():
        records = await consumer.getmany(timeout_ms=500, max_records=1)
        for partition, messages in records.items():
            for message in messages:
                if stop.is_set():
                    return
                await handle_with_retry(pool, service, producer, message, cache=cache)
                try:
                    await consumer.commit({partition: message.offset + 1})
                except CommitFailedError:
                    logger.warning(
                        "Could not commit %s offset %s after rebalance; it can be redelivered",
                        partition,
                        message.offset,
                    )


async def main() -> None:
    stop = shutdown_event()
    producer = kafka_producer()
    consumer = AIOKafkaConsumer(
        REQUESTS_TOPIC,
        bootstrap_servers=kafka_bootstrap_servers(),
        group_id=GROUP_ID,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    service = ModerationService(InMemoryPredictionRepository())
    redis_client = Redis.from_url(
        redis_url(),
        decode_responses=True,
        socket_connect_timeout=5,
        socket_timeout=5,
    )
    cache = RedisPredictionCache(redis_client)
    try:
        await producer.start()
        await consumer.start()
        async with asyncpg.create_pool(
            database_url(), min_size=0, max_size=2, timeout=5, command_timeout=5
        ) as pool:
            logger.info("Moderation worker is ready")
            await consume(pool, service, consumer, producer, stop, cache=cache)
    finally:
        try:
            await consumer.stop()
        finally:
            try:
                await producer.stop()
            finally:
                await redis_client.aclose()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    asyncio.run(main())
