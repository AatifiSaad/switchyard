"""Outbox relay: publishes committed outbox rows to the event bus.

Leader election: every replica tries to take a Postgres advisory lock; one wins and publishes,
the others wait on standby. The lock belongs to a database session, so if the leader dies its
connection drops, the lock is released, and a standby takes over within seconds. Running one
publisher at a time keeps rows going out in commit order.

Delivery guarantee: rows are marked published only after the broker acknowledged them. A crash
between the ack and the UPDATE republishes those rows, so the bus is at-least-once and every
consumer is idempotent.
"""

from __future__ import annotations

import asyncio
import contextlib

import asyncpg

from .bus import OutMessage, Publisher, make_publisher
from .config import Settings, get_settings
from .db import create_pool
from .log import get_logger
from .metrics import RELAY_BACKLOG, RELAY_IS_LEADER, RELAY_OLDEST_AGE, RELAY_PUBLISHED
from .runtime import bootstrap, stop_event

log = get_logger(__name__)

LEADER_LOCK_ID = 724_100


async def publish_batch(pool: asyncpg.Pool, publisher: Publisher, batch_size: int = 500) -> int:
    async with pool.acquire() as conn, conn.transaction():
        rows = await conn.fetch(
            """
            SELECT id, topic, key, payload, headers FROM outbox
            WHERE published_at IS NULL ORDER BY id LIMIT $1
            FOR UPDATE SKIP LOCKED
            """,
            batch_size,
        )
        if not rows:
            return 0
        await publisher.publish_many(
            [OutMessage(r["topic"], r["key"], r["payload"], r["headers"] or {}) for r in rows]
        )
        await conn.execute("UPDATE outbox SET published_at = now() WHERE id = ANY($1::bigint[])", [r["id"] for r in rows])
    for r in rows:
        RELAY_PUBLISHED.labels(r["topic"]).inc()
    return len(rows)


async def _report_backlog(pool: asyncpg.Pool) -> None:
    row = await pool.fetchrow(
        "SELECT count(*) AS n, coalesce(extract(epoch FROM now() - min(created_at)), 0) AS age"
        " FROM outbox WHERE published_at IS NULL"
    )
    RELAY_BACKLOG.set(row["n"])
    RELAY_OLDEST_AGE.set(float(row["age"]))


async def _cleanup(pool: asyncpg.Pool) -> None:
    await pool.execute(
        "DELETE FROM outbox WHERE id IN (SELECT id FROM outbox WHERE published_at < now() - interval '1 hour'"
        " LIMIT 10000)"
    )


async def run(settings: Settings | None = None, poll_interval_s: float = 0.1) -> None:
    settings = settings or get_settings()
    bootstrap(settings, "relay")
    stop = stop_event()
    pool = await create_pool(settings.database_url, max_size=4)
    publisher = make_publisher(settings)
    await publisher.start()
    lock_conn = await asyncpg.connect(settings.database_url)
    try:
        log.info("relay waiting for leadership")
        while not stop.is_set():
            if await lock_conn.fetchval("SELECT pg_try_advisory_lock($1)", LEADER_LOCK_ID):
                break
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=2.0)
        if stop.is_set():
            return
        RELAY_IS_LEADER.set(1)
        log.info("relay is leader; publishing")
        last_report = last_cleanup = last_lock_check = 0.0
        loop = asyncio.get_running_loop()
        while not stop.is_set():
            now = loop.time()
            if now - last_lock_check > 5:
                await lock_conn.fetchval("SELECT 1")  # raises if our session (and lock) is gone
                last_lock_check = now
            if now - last_report > 5:
                await _report_backlog(pool)
                last_report = now
            if now - last_cleanup > 60:
                await _cleanup(pool)
                last_cleanup = now
            try:
                published = await publish_batch(pool, publisher)
            except Exception:
                log.exception("publish failed; will retry")
                await asyncio.sleep(1.0)
                continue
            if published == 0:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(stop.wait(), timeout=poll_interval_s)
    finally:
        RELAY_IS_LEADER.set(0)
        await lock_conn.close()
        await publisher.stop()
        await pool.close()
        log.info("relay stopped")


def main() -> None:
    asyncio.run(run())
