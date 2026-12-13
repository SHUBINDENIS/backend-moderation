import asyncio
import json
from datetime import UTC, datetime

import asyncpg

from config import PROJECT_ROOT, database_url

LOG_DIR = PROJECT_ROOT / "logs"
ALERT_SECONDS = 600


async def collect_metrics() -> dict:
    try:
        connection = await asyncpg.connect(database_url(), timeout=5, command_timeout=5)
        try:
            row = await connection.fetchrow(
                """
                SELECT
                    (SELECT count(*) FROM moderation_results WHERE status = 'pending')
                        AS pending_count,
                    (SELECT EXTRACT(epoch FROM now() - min(created_at))::double precision
                     FROM moderation_results WHERE status = 'pending')
                        AS oldest_pending_age_seconds,
                    (SELECT count(*) FROM outbox WHERE published_at IS NULL)
                        AS unpublished_outbox_count,
                    (SELECT EXTRACT(epoch FROM now() - min(created_at))::double precision
                     FROM outbox WHERE published_at IS NULL)
                        AS oldest_unpublished_outbox_age_seconds,
                    (SELECT count(*) FROM moderation_results
                     WHERE status = 'failed' AND processed_at >= now() - interval '1 hour')
                        AS failed_last_hour
                """
            )
        finally:
            await connection.close()
    except (asyncpg.PostgresError, OSError) as error:
        return {"ok": False, "error": str(error) or type(error).__name__}

    metrics = dict(row)
    return {
        "ok": True,
        **metrics,
        "alert": (metrics["oldest_pending_age_seconds"] or 0) > ALERT_SECONDS,
    }


def main() -> None:
    import fcntl  # cron и flock запускаются в Linux/WSL.

    LOG_DIR.mkdir(parents=True, exist_ok=True)
    with (LOG_DIR / "moderation_monitor.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return

        record = {"timestamp": datetime.now(UTC).isoformat(), **asyncio.run(collect_metrics())}
        with (LOG_DIR / "moderation_monitor.log").open("a", encoding="utf-8") as log:
            log.write(json.dumps(record) + "\n")


if __name__ == "__main__":
    main()
