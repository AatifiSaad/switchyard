"""Webhook dispatcher.

Two loops in one process:
  * event consumer: reads job.completed events from the bus and creates one delivery row per
    subscribed endpoint (idempotent: UNIQUE(event_id, endpoint_id));
  * scheduler: claims due deliveries with a *lease* and sends them.

Lease pattern: claiming a delivery pushes its next_attempt_at 30s into the future. If this
process dies mid-request, the lease simply expires and any dispatcher picks the delivery up
again. No coordinator, no lost deliveries; the price is a possible duplicate, which receivers
handle by de-duplicating on the webhook-id header.

Ordering: retries make strict per-endpoint ordering impossible without head-of-line blocking
(one failing event would stall every later one). Like Stripe, we don't promise order; the
payload carries created_at so receivers can order if they need to.
"""

from __future__ import annotations

import asyncio
import contextlib
import ipaddress
import json
import time
import uuid

import asyncpg
import httpx

from .bus import Message, make_consumer
from .config import Settings, get_settings
from .db import create_pool
from .log import get_logger
from .metrics import WEBHOOK_ATTEMPTS, WEBHOOK_BREAKER_SKIPS, WEBHOOK_DEAD, WEBHOOK_DUE, WEBHOOK_LATENCY
from .resilience import AIMDLimiter, CircuitBreaker, equal_jitter_backoff
from .runtime import bootstrap, stop_event
from .signing import sign

log = get_logger(__name__)

CLAIM_SQL = """
WITH due AS (
    SELECT id FROM webhook_deliveries
    WHERE status = 'pending' AND next_attempt_at <= now()
    ORDER BY next_attempt_at
    LIMIT $1
    FOR UPDATE SKIP LOCKED
), claimed AS (
    UPDATE webhook_deliveries d
    SET attempts = d.attempts + 1, next_attempt_at = now() + make_interval(secs => $2)
    FROM due WHERE d.id = due.id
    RETURNING d.id, d.event_id, d.endpoint_id, d.tenant_id, d.event_type, d.payload, d.attempts
)
SELECT c.*, e.url, e.secret, e.enabled
FROM claimed c JOIN webhook_endpoints e ON e.id = c.endpoint_id
"""


async def is_public_target(url: str) -> bool:
    """SSRF guard: refuse to call private, loopback, link-local or otherwise internal addresses.

    Note the gap: httpx resolves the name again when connecting, so a DNS-rebinding attacker could
    answer differently the second time. A production system pins the resolved IP or sends
    webhooks through an egress proxy that enforces this rule.
    """
    parsed = httpx.URL(url)
    host = parsed.host
    if not host:
        return False
    try:
        infos = await asyncio.get_running_loop().getaddrinfo(host, parsed.port or 443)
    except OSError:
        return True  # unresolvable: let the HTTP call fail normally and be retried
    for info in infos:
        ip = ipaddress.ip_address(info[4][0])
        if (ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_reserved or ip.is_multicast
                or ip.is_unspecified):
            return False
    return True


class Dispatcher:
    def __init__(self, pool: asyncpg.Pool, settings: Settings, http: httpx.AsyncClient | None = None):
        self.pool = pool
        self.s = settings
        self.http = http or httpx.AsyncClient(timeout=settings.webhook_timeout_s, follow_redirects=False)
        self.breakers: dict[str, CircuitBreaker] = {}
        self.endpoint_slots: dict[str, asyncio.Semaphore] = {}
        self.nudge = asyncio.Event()
        self._tasks: set[asyncio.Task] = set()

    # --- event consumer ----------------------------------------------------------------------------
    async def on_event(self, msg: Message) -> None:
        event = msg.value
        endpoints = await self.pool.fetch(
            "SELECT id FROM webhook_endpoints WHERE tenant_id = $1 AND enabled AND $2 = ANY(event_types)",
            event["tenant_id"], event["type"],
        )
        if not endpoints:
            return
        await self.pool.executemany(
            """
            INSERT INTO webhook_deliveries (id, event_id, endpoint_id, tenant_id, event_type, payload)
            VALUES ($1, $2, $3, $4, $5, $6)
            ON CONFLICT (event_id, endpoint_id) DO NOTHING
            """,
            [(uuid.uuid4(), uuid.UUID(event["event_id"]), ep["id"], event["tenant_id"], event["type"], event)
             for ep in endpoints],
        )
        self.nudge.set()

    async def on_poison(self, msg: Message, exc: BaseException) -> None:
        await self.pool.execute(
            "INSERT INTO dead_letters (kind, ref_id, tenant_id, reason, payload) VALUES ('message', $1, $2, $3, $4)",
            msg.key or "", msg.value.get("tenant_id"), repr(exc)[:500],
            {"topic": msg.topic, "key": msg.key, "value": msg.value, "headers": msg.headers},
        )

    # --- scheduler -------------------------------------------------------------------------------------
    async def scheduler(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            free = self.s.webhook_max_inflight - len(self._tasks)
            if free <= 0:
                await asyncio.wait(set(self._tasks), timeout=0.5, return_when=asyncio.FIRST_COMPLETED)
                continue
            try:
                rows = await self.pool.fetch(CLAIM_SQL, min(free, 100), float(self.s.webhook_lease_s))
            except Exception:
                log.exception("claiming deliveries failed")
                await asyncio.sleep(1.0)
                continue
            for row in rows:
                task = asyncio.create_task(self.deliver(row))
                self._tasks.add(task)
                task.add_done_callback(self._tasks.discard)
            if not rows:
                self.nudge.clear()
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self.nudge.wait(), timeout=0.5)
        if self._tasks:
            await asyncio.wait(set(self._tasks), timeout=self.s.webhook_timeout_s + 2)

    async def report_backlog(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            with contextlib.suppress(Exception):
                WEBHOOK_DUE.set(await self.pool.fetchval(
                    "SELECT count(*) FROM webhook_deliveries WHERE status = 'pending' AND next_attempt_at <= now()"
                ))
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=5)

    # --- delivery --------------------------------------------------------------------------------------
    def _breaker(self, endpoint_id: str) -> CircuitBreaker:
        br = self.breakers.get(endpoint_id)
        if br is None:
            br = self.breakers[endpoint_id] = CircuitBreaker(failure_threshold=5, reset_timeout_s=30.0)
        return br

    async def deliver(self, row: asyncpg.Record) -> None:
        endpoint_id = str(row["endpoint_id"])
        try:
            if not row["enabled"]:
                await self._dead(row, None, "endpoint disabled")
                return
            br = self._breaker(endpoint_id)
            if not br.allow():
                # Endpoint is known to be down: don't waste an attempt, come back after the cooldown.
                WEBHOOK_BREAKER_SKIPS.inc()
                await self.pool.execute(
                    "UPDATE webhook_deliveries SET attempts = attempts - 1,"
                    " next_attempt_at = now() + make_interval(secs => $2) WHERE id = $1",
                    row["id"], max(1.0, br.remaining_cooldown()),
                )
                return
            slots = self.endpoint_slots.setdefault(endpoint_id, asyncio.Semaphore(self.s.webhook_per_endpoint_inflight))
            async with slots:
                status, error, permanent = await self._send(row)
            if status is not None and 200 <= status < 300:
                br.record_success()
                WEBHOOK_ATTEMPTS.labels("success").inc()
                await self.pool.execute(
                    "UPDATE webhook_deliveries SET status = 'succeeded', delivered_at = now(), last_status_code = $2,"
                    " last_error = NULL WHERE id = $1",
                    row["id"], status,
                )
                return
            br.record_failure()
            WEBHOOK_ATTEMPTS.labels("failure").inc()
            if status == 410:  # "Gone": the receiver asked us to stop
                await self.pool.execute("UPDATE webhook_endpoints SET enabled = false WHERE id = $1", row["endpoint_id"])
                await self._dead(row, status, "endpoint returned 410 Gone; endpoint disabled")
            elif permanent or row["attempts"] >= self.s.webhook_max_attempts:
                await self._dead(row, status, error or f"HTTP {status}")
            else:
                delay = equal_jitter_backoff(row["attempts"] - 1, self.s.webhook_backoff_base_s,
                                             self.s.webhook_backoff_max_s)
                await self.pool.execute(
                    "UPDATE webhook_deliveries SET next_attempt_at = now() + make_interval(secs => $2),"
                    " last_status_code = $3, last_error = $4 WHERE id = $1",
                    row["id"], delay, status, (error or f"HTTP {status}")[:500],
                )
        except Exception:
            # The lease will expire and the delivery will be retried.
            log.exception("delivery bookkeeping failed", extra={"fields": {"delivery_id": str(row["id"])}})

    async def _send(self, row: asyncpg.Record) -> tuple[int | None, str | None, bool]:
        """Returns (status code, error, permanent)."""
        url = row["url"]
        if self.s.webhook_block_private_targets and not await is_public_target(url):
            return None, "blocked: target resolves to a private address", True
        payload = row["payload"]
        msg_id = str(row["event_id"])
        body = json.dumps({"id": msg_id, "type": row["event_type"], "created_at": payload.get("created_at"),
                           "data": payload.get("data")}).encode()
        timestamp = int(time.time())
        headers = {
            "content-type": "application/json",
            "user-agent": "Switchyard-Webhooks/0.1",
            "webhook-id": msg_id,
            "webhook-timestamp": str(timestamp),
            "webhook-signature": sign(row["secret"], msg_id, timestamp, body),
        }
        started = time.perf_counter()
        try:
            resp = await self.http.post(url, content=body, headers=headers)
            ok = 200 <= resp.status_code < 300
            return resp.status_code, None if ok else f"HTTP {resp.status_code}", False
        except httpx.HTTPError as exc:
            return None, f"{type(exc).__name__}: {exc}"[:300], False
        finally:
            WEBHOOK_LATENCY.observe(time.perf_counter() - started)

    async def _dead(self, row: asyncpg.Record, status: int | None, reason: str) -> None:
        WEBHOOK_DEAD.inc()
        async with self.pool.acquire() as conn, conn.transaction():
            await conn.execute(
                "UPDATE webhook_deliveries SET status = 'dead', last_status_code = $2, last_error = $3 WHERE id = $1",
                row["id"], status, reason[:500],
            )
            await conn.execute(
                "INSERT INTO dead_letters (kind, ref_id, tenant_id, reason, payload) VALUES ('webhook', $1, $2, $3, $4)",
                str(row["id"]), row["tenant_id"], reason[:500],
                {"event_id": str(row["event_id"]), "endpoint_id": str(row["endpoint_id"]), "url": row["url"],
                 "attempts": row["attempts"]},
            )


async def run(settings: Settings | None = None) -> None:
    settings = settings or get_settings()
    bootstrap(settings, "dispatcher")
    stop = stop_event()
    pool = await create_pool(settings.database_url, max_size=20)
    dispatcher = Dispatcher(pool, settings)
    consumer = make_consumer(settings, name="dispatcher", topic=settings.topic_events, group_id="sy-dispatcher",
                             handler=dispatcher.on_event, limiter=AIMDLimiter(16, 16, 16),
                             on_poison=dispatcher.on_poison)
    try:
        await asyncio.gather(consumer.run(stop), dispatcher.scheduler(stop), dispatcher.report_backlog(stop))
    finally:
        await dispatcher.http.aclose()
        await pool.close()
        log.info("dispatcher stopped")


def main() -> None:
    asyncio.run(run())
