import asyncio
import fcntl
import json
from datetime import datetime, timezone
from pathlib import Path

import asyncpg

import database

LOG_FILE = Path("logs/moderation_monitor.log")


async def collect_metrics() -> dict:
    async with database.connect_db() as connection:
        tasks = await connection.fetchrow(
            """
            SELECT count(*) FILTER (WHERE status = 'pending') AS pending_count,
                   coalesce(extract(epoch FROM now() - min(created_at)
                       FILTER (WHERE status = 'pending')), 0)::float
                       AS oldest_pending_seconds,
                   count(*) FILTER (
                       WHERE status = 'failed' AND processed_at >= now() - interval '1 hour'
                   ) AS failed_last_hour
            FROM moderation_results
            """
        )
        outbox = await connection.fetchrow(
            """
            SELECT count(*) AS unpublished_count,
                   coalesce(extract(epoch FROM now() - min(created_at)), 0)::float
                       AS oldest_unpublished_seconds
            FROM outbox WHERE published_at IS NULL
            """
        )
    return {**tasks, **outbox, "alert": tasks["oldest_pending_seconds"] > 600}


async def main() -> None:
    LOG_FILE.parent.mkdir(exist_ok=True)
    with LOG_FILE.open("a", encoding="utf-8") as log:
        try:
            fcntl.flock(log, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return

        record = {"checked_at": datetime.now(timezone.utc).isoformat()}
        try:
            record.update(ok=True, **await collect_metrics())
        except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as error:
            record.update(ok=False, error=str(error) or type(error).__name__)
        log.write(json.dumps(record, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    asyncio.run(main())
