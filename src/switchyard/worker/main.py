"""Worker: consumes job items from the bus and processes them exactly once *in effect*.

Delivery is at-least-once, so the same item can arrive twice (redelivery after a crash, a
rebalance, or a relay retry). Correctness comes from the database, not the bus:

  1. claim:    UPDATE ... SET status='running' WHERE status IN ('pending','running')
               -> an item that already finished is skipped
  2. process:  gateway calls carry an idempotency key, so a retry after a crash gets the
               stored answer instead of a new (billed) one
  3. finalize: UPDATE ... WHERE status='running' in the same transaction as the job counters
               -> only one finalize can win; counters can't double count
  4. the transaction that finalizes the job's last item also writes job.completed to the outbox
"""

from __future__ import annotations

import asyncio
import time
import uuid
from datetime import UTC, datetime

import asyncpg

from ..bus import Message, make_consumer
from ..config import Settings, get_settings
from ..db import check_embed_dim, create_pool
from ..gateway_client import GatewayClient, GatewayOverloaded, GatewayPermanent, GatewayTransient
from ..log import get_logger
from ..metrics import WORKER_DUPLICATES, WORKER_ITEM_SECONDS, WORKER_ITEMS, WORKER_OVERLOAD, WORKER_RETRIES
from ..resilience import AIMDLimiter, full_jitter_backoff
from ..runtime import bootstrap, stop_event
from ..telemetry import extract_trace_context, inject_trace_headers, tracer
from .handlers import Handlers, ItemContext, PermanentItemError

log = get_logger(__name__)

CLAIM_SQL = """
UPDATE job_items i
SET status = 'running', attempts = i.attempts + 1, updated_at = now()
FROM jobs j
WHERE i.id = $1 AND j.id = i.job_id AND i.status IN ('pending', 'running')
RETURNING i.attempts, i.input, i.generation, j.id AS job_id, j.tenant_id, j.type, j.params, j.status AS job_status
"""


class ItemProcessor:
    def __init__(self, pool: asyncpg.Pool, gateway: GatewayClient, limiter: AIMDLimiter, settings: Settings):
        self.pool = pool
        self.limiter = limiter
        self.s = settings
        self.handlers = Handlers(pool, gateway, settings)

    async def handle(self, msg: Message) -> None:
        item_id = msg.value["item_id"]
        with tracer.start_as_current_span(
            "worker.item", context=extract_trace_context(msg.headers),
            attributes={"item_id": item_id, "job_type": msg.value.get("type", "")},
        ):
            claim = await self.pool.fetchrow(CLAIM_SQL, uuid.UUID(item_id))
            if claim is None:
                WORKER_DUPLICATES.inc()  # already finished: a duplicate delivery
                return
            if claim["job_status"] == "queued":
                await self.pool.execute(
                    "UPDATE jobs SET status = 'running', updated_at = now() WHERE id = $1 AND status = 'queued'",
                    claim["job_id"],
                )
            ctx = ItemContext(item_id=item_id, job_id=str(claim["job_id"]), tenant_id=claim["tenant_id"],
                              type=claim["type"], input=claim["input"], params=claim["params"] or {},
                              generation=claim["generation"])
            started = time.perf_counter()
            if claim["attempts"] > self.s.worker_max_deliveries:
                await self.finalize(ctx, "failed", None,
                                    f"poison item: delivered {claim['attempts']} times without finishing")
                WORKER_ITEMS.labels(ctx.type, "failed").inc()
                return
            try:
                output, status, error = await self._with_retries(ctx), "succeeded", None
            except PermanentItemError as exc:
                output, status, error = None, "failed", str(exc)
            await self.finalize(ctx, status, output, error)
            WORKER_ITEMS.labels(ctx.type, status).inc()
            WORKER_ITEM_SECONDS.labels(ctx.type).observe(time.perf_counter() - started)

    async def _with_retries(self, ctx: ItemContext) -> dict:
        """Two retry budgets, because the two kinds of failure mean different things.

        * Overload (429/503): flow control. The whole worker slows down (AIMD halves its
          concurrency) and the item keeps waiting, honouring Retry-After, for up to
          worker_overload_budget_s. A short outage is absorbed instead of failing items.
        * Transient errors (5xx, timeouts): limited to worker_item_attempts tries.
        """
        attempts = self.s.worker_item_attempts
        deadline = time.monotonic() + self.s.worker_overload_budget_s
        transient_failures = overloads = 0
        while True:
            try:
                result = await self.handlers.run(ctx)
                self.limiter.on_success()
                return result
            except GatewayOverloaded as exc:
                WORKER_OVERLOAD.inc()
                WORKER_RETRIES.labels("overloaded").inc()
                self.limiter.on_overload()
                overloads += 1
                if time.monotonic() >= deadline:
                    raise PermanentItemError(
                        f"still overloaded after {self.s.worker_overload_budget_s:.0f}s: {exc}") from exc
                delay = max(exc.retry_after or 0.0, full_jitter_backoff(min(overloads, 6), 0.5, 30.0))
            except GatewayTransient as exc:
                WORKER_RETRIES.labels("transient").inc()
                transient_failures += 1
                if transient_failures >= attempts:
                    raise PermanentItemError(f"gave up after {attempts} attempts: {exc}") from exc
                delay = full_jitter_backoff(transient_failures, 0.5, 20.0)
            except GatewayPermanent as exc:
                raise PermanentItemError(f"gateway rejected the request: {exc.code}: {exc.message}") from exc
            await asyncio.sleep(min(delay, max(0.0, deadline - time.monotonic()) + 0.1))

    async def finalize(self, ctx: ItemContext, status: str, output: dict | None, error: str | None) -> None:
        item_uuid, job_uuid = uuid.UUID(ctx.item_id), uuid.UUID(ctx.job_id)
        ok = status == "succeeded"
        async with self.pool.acquire() as conn, conn.transaction():
            row = await conn.fetchrow(
                "UPDATE job_items SET status = $2, output = $3, error = $4, updated_at = now()"
                " WHERE id = $1 AND status = 'running' RETURNING job_id",
                item_uuid, status, output, error,
            )
            if row is None:
                return  # a concurrent duplicate already finalized this item
            if not ok:
                await conn.execute(
                    "INSERT INTO dead_letters (kind, ref_id, tenant_id, reason, payload) VALUES ('job_item', $1, $2, $3, $4)",
                    ctx.item_id, ctx.tenant_id, error or "failed",
                    {"job_id": ctx.job_id, "type": ctx.type, "input": ctx.input},
                )
            job = await conn.fetchrow(
                """
                UPDATE jobs SET succeeded_items = succeeded_items + $2, failed_items = failed_items + $3,
                       updated_at = now()
                WHERE id = $1
                RETURNING tenant_id, type, total_items, succeeded_items, failed_items
                """,
                job_uuid, int(ok), int(not ok),
            )
            if job["succeeded_items"] + job["failed_items"] < job["total_items"]:
                return
            # This transaction finished the job's last item: exactly one transaction gets here,
            # because the jobs row lock serializes the counter updates.
            if job["failed_items"] == 0:
                final = "succeeded"
            elif job["succeeded_items"] == 0:
                final = "failed"
            else:
                final = "partial"
            await conn.execute("UPDATE jobs SET status = $2, completed_at = now() WHERE id = $1", job_uuid, final)
            event = {
                "event_id": str(uuid.uuid4()),
                "type": "job.completed",
                "tenant_id": job["tenant_id"],
                "created_at": datetime.now(UTC).isoformat(),
                "data": {"job_id": ctx.job_id, "status": final, "type": job["type"],
                         "total_items": job["total_items"], "succeeded_items": job["succeeded_items"],
                         "failed_items": job["failed_items"]},
            }
            await conn.execute(
                "INSERT INTO outbox (topic, key, payload, headers) VALUES ($1, $2, $3, $4)",
                self.s.topic_events, job["tenant_id"], event, inject_trace_headers(),
            )
        log.info("job completed", extra={"fields": {"job_id": ctx.job_id, "status": final}})

    async def on_poison(self, msg: Message, exc: BaseException) -> None:
        await self.pool.execute(
            "INSERT INTO dead_letters (kind, ref_id, tenant_id, reason, payload) VALUES ('message', $1, $2, $3, $4)",
            msg.key or "", msg.value.get("tenant_id"), repr(exc)[:500],
            {"topic": msg.topic, "key": msg.key, "value": msg.value, "headers": msg.headers},
        )


async def run(settings: Settings | None = None) -> None:
    settings = settings or get_settings()
    bootstrap(settings, "worker")
    stop = stop_event()
    pool = await create_pool(settings.database_url, max_size=20)
    await check_embed_dim(pool, settings.embed_dim)
    gateway = GatewayClient(settings.gateway_url, settings.internal_token)
    limiter = AIMDLimiter(settings.worker_initial_concurrency, 1, settings.worker_max_concurrency)
    processor = ItemProcessor(pool, gateway, limiter, settings)
    consumer = make_consumer(settings, name="worker", topic=settings.topic_job_items, group_id="sy-workers",
                             handler=processor.handle, limiter=limiter, on_poison=processor.on_poison)
    try:
        await consumer.run(stop)
    finally:
        await gateway.aclose()
        await pool.close()
        log.info("worker stopped")


def main() -> None:
    asyncio.run(run())
