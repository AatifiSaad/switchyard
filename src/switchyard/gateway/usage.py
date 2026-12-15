"""Spend tracking and usage logging.

Budget enforcement reads a Redis counter per tenant per month (fast, shared by all replicas).
The detailed usage_log table is written by a background task in batches, so a slow database
never adds latency to the request path. If the queue fills up, rows are dropped and counted
rather than blocking requests. Budgets still hold because they use the Redis counter.

The budget is a soft cap: concurrent requests that pass the check together can overshoot it by
roughly (concurrency x cost of one request). A hard cap would reserve estimated cost up front,
the same way the rate limiter reserves tokens.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from decimal import Decimal

import asyncpg
import redis.asyncio as aioredis

from ..log import get_logger
from ..metrics import GW_USAGE_DROPPED

log = get_logger(__name__)

COLUMNS = (
    "tenant_id", "request_id", "route", "provider", "provider_model", "prompt_tokens",
    "completion_tokens", "cost_usd", "cache", "failover", "latency_ms", "status",
)


def month_key(tenant_id: str) -> str:
    return f"sy:spend:{tenant_id}:{time.strftime('%Y%m', time.gmtime())}"


class UsageRecorder:
    def __init__(self, pool: asyncpg.Pool, redis: aioredis.Redis, max_batch: int = 500,
                 flush_interval_s: float = 1.0, max_queue: int = 20_000):
        self._pool = pool
        self._redis = redis
        self._queue: asyncio.Queue[tuple] = asyncio.Queue(maxsize=max_queue)
        self._max_batch = max_batch
        self._interval = flush_interval_s
        self._task: asyncio.Task | None = None

    async def start(self) -> None:
        self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
        await self._flush()

    def record(self, **row) -> None:
        row["cost_usd"] = Decimal(f"{float(row.get('cost_usd') or 0):.8f}")
        try:
            self._queue.put_nowait(tuple(row.get(c) for c in COLUMNS))
        except asyncio.QueueFull:
            GW_USAGE_DROPPED.inc()

    async def add_spend(self, tenant_id: str, usd: float) -> float:
        if usd <= 0:
            return await self.get_spend(tenant_id)
        key = month_key(tenant_id)
        pipe = self._redis.pipeline()
        pipe.incrbyfloat(key, usd)
        pipe.expire(key, 40 * 86400)
        total, _ = await pipe.execute()
        return float(total)

    async def get_spend(self, tenant_id: str) -> float:
        raw = await self._redis.get(month_key(tenant_id))
        return float(raw) if raw else 0.0

    async def _loop(self) -> None:
        while True:
            await asyncio.sleep(self._interval)
            await self._flush()

    async def _flush(self) -> None:
        rows = []
        while not self._queue.empty() and len(rows) < self._max_batch * 10:
            rows.append(self._queue.get_nowait())
        if not rows:
            return
        try:
            async with self._pool.acquire() as conn:
                await conn.copy_records_to_table("usage_log", records=rows, columns=list(COLUMNS))
        except Exception:
            log.exception("failed to write usage rows", extra={"fields": {"rows": len(rows)}})
