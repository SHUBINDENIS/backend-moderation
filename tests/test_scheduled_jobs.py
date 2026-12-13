from uuid import uuid4

import asyncpg
import pytest

from jobs import moderation_monitor, outbox_cleanup
from repositories.moderation_tasks import ModerationTaskRepository

pytestmark = pytest.mark.anyio


@pytest.mark.integration
async def test_monitor_reports_age_backlog_and_recent_failures(
    pool: asyncpg.Pool,
    advertisement_id: int,
    test_database_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DATABASE_URL", test_database_url)
    tasks = ModerationTaskRepository(pool)
    await tasks.create(advertisement_id)
    failed_task_id = await tasks.create(advertisement_id)
    await pool.execute(
        """
        UPDATE moderation_results
        SET status = 'failed', error_message = 'missing item', processed_at = now()
        WHERE id = $1
        """,
        failed_task_id,
    )
    await pool.execute(
        "UPDATE moderation_results SET created_at = now() - interval '11 minutes' "
        "WHERE status = 'pending'"
    )
    await pool.execute("UPDATE outbox SET created_at = now() - interval '2 minutes'")

    metrics = await moderation_monitor.collect_metrics()
    assert metrics["ok"] is True
    assert metrics["alert"] is True
    assert metrics["pending_count"] == 1
    assert metrics["unpublished_outbox_count"] == 2
    assert metrics["failed_last_hour"] == 1
    assert 655 < metrics["oldest_pending_age_seconds"] < 700
    assert 115 < metrics["oldest_unpublished_outbox_age_seconds"] < 160


async def test_monitor_reports_connection_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    async def unavailable(*args: object, **kwargs: object) -> None:
        raise OSError("database unavailable")

    monkeypatch.setattr(moderation_monitor.asyncpg, "connect", unavailable)
    assert await moderation_monitor.collect_metrics() == {
        "ok": False,
        "error": "database unavailable",
    }


@pytest.mark.integration
async def test_cleanup_respects_lock_and_retention(
    pool: asyncpg.Pool,
    advertisement_id: int,
) -> None:
    tasks = ModerationTaskRepository(pool)
    old_id = await tasks.create(advertisement_id)
    recent_id = await tasks.create(advertisement_id)
    pending_id = await tasks.create(advertisement_id)
    old_event, recent_event = uuid4(), uuid4()
    await pool.execute(
        """
        UPDATE outbox SET published_at = now() - interval '25 hours'
        WHERE (payload->>'task_id')::bigint = $1
        """,
        old_id,
    )
    await pool.execute(
        "UPDATE outbox SET published_at = now() WHERE (payload->>'task_id')::bigint = $1",
        recent_id,
    )
    await pool.execute("UPDATE outbox SET created_at = now() - interval '25 hours'")
    await pool.execute(
        """
        INSERT INTO processed_events (event_id, processed_at)
        VALUES ($1, now() - interval '8 days'), ($2, now())
        """,
        old_event,
        recent_event,
    )

    async with pool.acquire() as first, pool.acquire() as second:
        await first.execute("SELECT pg_advisory_lock($1::bigint)", outbox_cleanup.LOCK_ID)
        assert not await outbox_cleanup.cleanup(second)
        await first.execute("SELECT pg_advisory_unlock($1::bigint)", outbox_cleanup.LOCK_ID)
        assert await outbox_cleanup.cleanup(second)

    rows = await pool.fetch("SELECT (payload->>'task_id')::bigint AS task_id FROM outbox")
    assert {row["task_id"] for row in rows} == {recent_id, pending_id}
    assert await pool.fetchval("SELECT event_id FROM processed_events") == recent_event
