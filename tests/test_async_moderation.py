import asyncio
import json
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import asyncpg
import pytest
from aiokafka import TopicPartition
from aiokafka.errors import KafkaConnectionError
from aiokafka.structs import ConsumerRecord
from fastapi import FastAPI
from fastapi.testclient import TestClient
from httpx import AsyncClient

from jobs import moderation_worker as worker
from jobs.outbox_relay import publish_next
from repositories.moderation_tasks import DLQ_TOPIC, REQUESTS_TOPIC, ModerationTaskRepository


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"item_id": 0},
        {"item_id": 2**63},
        {"item_id": True},
        {"item_id": "1"},
        {"item_id": 1.0},
        {"item_id": None},
    ],
)
def test_async_predict_rejects_bad_body(client: TestClient, body: dict) -> None:
    assert client.post("/async_predict", json=body).status_code == 400


@pytest.mark.parametrize("task_id", ["0", "bad", str(2**63)])
def test_result_rejects_bad_id(client: TestClient, task_id: str) -> None:
    assert client.get(f"/moderation_result/{task_id}").status_code == 400


@pytest.fixture
async def queued_task(pool: asyncpg.Pool, advertisement_id: int) -> tuple[int, ConsumerRecord]:
    task_id = await ModerationTaskRepository(pool).create(advertisement_id)
    row = await pool.fetchrow("SELECT key, payload FROM outbox")
    key, value = row["key"].encode(), row["payload"].encode()
    message = ConsumerRecord(
        REQUESTS_TOPIC, 2, 27, 0, 0, key, value, None, len(key), len(value), ()
    )
    return task_id, message


@pytest.mark.integration
@pytest.mark.anyio
async def test_create_and_read_pending(
    postgres_client: AsyncClient, pool: asyncpg.Pool, advertisement_id: int
) -> None:
    response = await postgres_client.post("/async_predict", json={"item_id": advertisement_id})
    assert response.status_code == 202
    result = response.json()
    assert result == {"task_id": result["task_id"], "status": "pending"}
    row = await pool.fetchrow("SELECT event_id, topic, key, payload, published_at FROM outbox")
    event = worker.ModerationEvent.model_validate_json(row["payload"])
    assert event.event_id == row["event_id"]
    assert event.task_id == result["task_id"]
    assert event.item_id == advertisement_id
    assert row["key"] == str(advertisement_id)
    assert row["topic"] == REQUESTS_TOPIC
    assert row["published_at"] is None

    response = await postgres_client.get(f"/moderation_result/{event.task_id}")
    assert response.status_code == 200
    assert response.json() == {**result, "is_violation": None, "error_message": None}


@pytest.mark.integration
@pytest.mark.anyio
async def test_unknown_item_and_task(postgres_client: AsyncClient) -> None:
    assert (await postgres_client.post("/async_predict", json={"item_id": 1})).status_code == 404
    assert (await postgres_client.get("/moderation_result/1")).status_code == 404


@pytest.mark.integration
@pytest.mark.anyio
async def test_outbox_insert_failure_rolls_back_task(
    postgres_client: AsyncClient, pool: asyncpg.Pool, advertisement_id: int
) -> None:
    await pool.execute("ALTER TABLE outbox ADD CONSTRAINT reject_insert CHECK (false)")
    response = await postgres_client.post("/async_predict", json={"item_id": advertisement_id})
    assert response.status_code == 500
    assert await pool.fetchval("SELECT count(*) FROM moderation_results") == 0
    assert await pool.fetchval("SELECT count(*) FROM outbox") == 0


@pytest.mark.integration
@pytest.mark.anyio
async def test_relay_marks_only_acknowledged_outbox_rows(
    pool: asyncpg.Pool, queued_task: tuple[int, ConsumerRecord]
) -> None:
    _, message = queued_task
    producer = AsyncMock()
    producer.send_and_wait.side_effect = KafkaConnectionError("offline")
    with pytest.raises(KafkaConnectionError):
        await publish_next(pool, producer)
    assert await pool.fetchval("SELECT published_at FROM outbox") is None

    producer.reset_mock()
    producer.send_and_wait.side_effect = None
    assert await publish_next(pool, producer)
    producer.send_and_wait.assert_awaited_once()
    args, kwargs = producer.send_and_wait.call_args
    assert args == (REQUESTS_TOPIC,)
    assert kwargs["key"] == message.key
    assert json.loads(kwargs["value"]) == json.loads(message.value)
    assert await pool.fetchval("SELECT published_at FROM outbox") is not None
    assert not await publish_next(pool, producer)


@pytest.mark.integration
@pytest.mark.anyio
async def test_relay_does_not_skip_locked_head_for_same_key(
    pool: asyncpg.Pool, advertisement_id: int, queued_task: tuple[int, ConsumerRecord]
) -> None:
    _, first = queued_task
    await ModerationTaskRepository(pool).create(advertisement_id)
    event_id = worker.ModerationEvent.model_validate_json(first.value).event_id
    producer = AsyncMock()
    async with pool.acquire() as connection, connection.transaction():
        await connection.execute("SELECT FROM outbox WHERE event_id = $1 FOR UPDATE", event_id)
        assert not await publish_next(pool, producer)
    producer.send_and_wait.assert_not_awaited()


@pytest.mark.integration
@pytest.mark.anyio
@pytest.mark.parametrize("temporary_failures", [0, 2])
async def test_worker_recovers_and_deduplicates(
    pool: asyncpg.Pool,
    postgres_client: AsyncClient,
    queued_task: tuple[int, ConsumerRecord],
    monkeypatch: pytest.MonkeyPatch,
    temporary_failures: int,
) -> None:
    task_id, message = queued_task
    service = Mock()
    service.predict.side_effect = [TimeoutError("timeout")] * temporary_failures + [True]
    producer = AsyncMock()
    sleep = AsyncMock()
    with monkeypatch.context() as patch:
        patch.setattr(worker.asyncio, "sleep", sleep)
        await worker.handle_with_retry(pool, service, producer, message)
        await worker.handle_with_retry(pool, service, producer, message)

    assert sleep.await_count == temporary_failures
    assert service.predict.call_count == temporary_failures + 1
    producer.send_and_wait.assert_not_awaited()
    assert await pool.fetchval("SELECT count(*) FROM processed_events") == 1
    response = await postgres_client.get(f"/moderation_result/{task_id}")
    assert response.status_code == 200
    assert response.json() == {
        "task_id": task_id,
        "status": "completed",
        "is_violation": True,
        "error_message": None,
    }


@pytest.mark.integration
@pytest.mark.anyio
@pytest.mark.parametrize("permanent", [True, False])
async def test_worker_sends_failures_to_dlq(
    pool: asyncpg.Pool,
    postgres_client: AsyncClient,
    queued_task: tuple[int, ConsumerRecord],
    advertisement_id: int,
    monkeypatch: pytest.MonkeyPatch,
    permanent: bool,
) -> None:
    task_id, message = queued_task
    if permanent:
        await pool.execute("DELETE FROM advertisements WHERE id = $1", advertisement_id)
    service = Mock()
    service.predict.side_effect = TimeoutError("timeout")
    producer = AsyncMock()
    sleep = AsyncMock()
    with monkeypatch.context() as patch:
        patch.setattr(worker.asyncio, "sleep", sleep)
        await worker.handle_with_retry(pool, service, producer, message)
        await worker.handle_with_retry(pool, service, producer, message)

    expected_error = "PermanentModerationError" if permanent else "TemporaryModerationError"
    expected_attempts = 1 if permanent else 3
    producer.send_and_wait.assert_awaited_once()
    assert sleep.await_count == expected_attempts - 1
    assert service.predict.call_count == (0 if permanent else 3)
    args, kwargs = producer.send_and_wait.call_args
    assert args == (DLQ_TOPIC,)
    assert kwargs["key"] == message.key
    dlq = json.loads(kwargs["value"])
    assert dlq["original_message"] == json.loads(message.value)
    assert (dlq["topic"], dlq["partition"], dlq["offset"]) == (REQUESTS_TOPIC, 2, 27)
    assert dlq["attempts"] == expected_attempts
    assert dlq["error_type"] == expected_error
    assert dlq["failed_at"]

    response = await postgres_client.get(f"/moderation_result/{task_id}")
    assert response.status_code == 200
    assert response.json() == {
        "task_id": task_id,
        "status": "failed",
        "is_violation": None,
        "error_message": dlq["error_message"],
    }


@pytest.mark.anyio
async def test_poison_message_is_forwarded_without_accessing_db() -> None:
    service = Mock()
    producer = AsyncMock()
    message = ConsumerRecord(REQUESTS_TOPIC, 0, 3, 0, 0, b"1", b"\xff", None, 1, 1, ())
    await worker.handle_with_retry(None, service, producer, message)
    dlq = json.loads(producer.send_and_wait.call_args.kwargs["value"])
    assert dlq["original_message"] == {"base64": "/w=="}
    assert dlq["attempts"] == 1
    service.predict.assert_not_called()


@pytest.mark.anyio
async def test_worker_finishes_and_commits_current_message_on_shutdown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stop = asyncio.Event()
    partition = TopicPartition(REQUESTS_TOPIC, 1)
    consumer = AsyncMock()
    message = Mock(offset=5)
    consumer.getmany.return_value = {partition: [message]}

    async def finish_processing(*args: object, **kwargs: object) -> None:
        stop.set()
        consumer.commit.assert_not_awaited()

    handle = AsyncMock(side_effect=finish_processing)
    monkeypatch.setattr(worker, "handle_with_retry", handle)
    await worker.consume(None, Mock(), consumer, Mock(), stop)
    handle.assert_awaited_once()
    consumer.commit.assert_awaited_once_with({partition: 6})


@pytest.mark.integration
@pytest.mark.anyio
async def test_worker_does_not_commit_when_dlq_is_unavailable(
    pool: asyncpg.Pool, queued_task: tuple[int, ConsumerRecord], advertisement_id: int
) -> None:
    _, message = queued_task
    await pool.execute("DELETE FROM advertisements WHERE id = $1", advertisement_id)
    consumer = AsyncMock()
    consumer.getmany.return_value = {TopicPartition(message.topic, message.partition): [message]}
    producer = AsyncMock()
    producer.send_and_wait.side_effect = KafkaConnectionError("DLQ unavailable")
    with pytest.raises(KafkaConnectionError):
        await worker.consume(pool, Mock(), consumer, producer, asyncio.Event())
    consumer.commit.assert_not_awaited()
    assert await pool.fetchval("SELECT status FROM moderation_results") == "pending"
    assert await pool.fetchval("SELECT count(*) FROM processed_events") == 0


@pytest.mark.parametrize("attempt", [0, 1, 2, 4, 5, 10])
@pytest.mark.parametrize("jitter_fraction", [0, 1])
def test_backoff_growth_cap_and_jitter(
    monkeypatch: pytest.MonkeyPatch, attempt: int, jitter_fraction: int
) -> None:
    uniform = Mock(return_value=jitter_fraction * worker.JITTER)
    monkeypatch.setattr(worker.random, "uniform", uniform)
    delay = worker.backoff_delay(attempt)
    assert delay == min(0.25 * 2**attempt, 4) + jitter_fraction * 0.25
    assert 0 < delay <= worker.MAX_DELAY + worker.JITTER
    uniform.assert_called_once_with(0, worker.JITTER)


@pytest.mark.integration
@pytest.mark.anyio
async def test_simple_predict_writes_audit_log(
    postgres_client: AsyncClient, postgres_app: FastAPI, advertisement_id: int
) -> None:
    response = await postgres_client.get("/simple_predict", params={"item_id": advertisement_id})
    assert response.json() is True
    record = json.loads(postgres_app.state.audit_log_path.read_text(encoding="utf-8"))
    assert record.pop("timestamp")
    assert record == {
        "item_id": advertisement_id,
        "is_violation": True,
        "endpoint": "/simple_predict",
    }


def test_predict_remains_successful_when_audit_log_cannot_be_written(
    app: FastAPI, client: TestClient, payload: dict, tmp_path: Path
) -> None:
    app.state.audit_log_path = tmp_path
    response = client.post("/predict", json=payload)
    assert response.status_code == 200
    assert response.json() is True
