"""Token bucket Lua scripts against a real Redis (skipped if none is running)."""

import pytest

from switchyard.auth import Tenant
from switchyard.gateway.idempotency import IdempotencyStore
from switchyard.gateway.ratelimit import TokenRateLimiter

pytestmark = pytest.mark.redis

TENANT = Tenant(id="t1", name="t", tokens_per_minute=600, burst_tokens=1000, monthly_budget_usd=1)  # 10 tokens/s


async def test_reserve_until_empty_then_reject_with_wait(redis_client):
    rl = TokenRateLimiter(redis_client)
    now = 1_000_000
    d = await rl.reserve(TENANT, 700, now_ms=now)
    assert d.allowed and d.remaining == pytest.approx(300)
    d = await rl.reserve(TENANT, 400, now_ms=now)
    assert not d.allowed
    assert d.retry_after == pytest.approx(10.0)  # needs 100 more tokens at 10 tokens/s
    assert d.remaining == pytest.approx(300)  # a rejected request costs nothing


async def test_refill_over_time_is_capped_at_burst(redis_client):
    rl = TokenRateLimiter(redis_client)
    now = 1_000_000
    await rl.reserve(TENANT, 1000, now_ms=now)
    d = await rl.reserve(TENANT, 50, now_ms=now + 5_000)  # 5s * 10/s = 50 tokens refilled
    assert d.allowed and d.remaining == pytest.approx(0)
    d = await rl.reserve(TENANT, 1, now_ms=now + 10_000_000)
    assert d.remaining == pytest.approx(999)  # capped at burst, not 100k


async def test_reconcile_refunds_and_charges_debt(redis_client):
    rl = TokenRateLimiter(redis_client)
    now = 1_000_000
    await rl.reserve(TENANT, 600, now_ms=now)  # reserved prompt estimate + max_tokens
    remaining = await rl.adjust(TENANT, 600 - 150, now_ms=now)  # real usage was only 150
    assert remaining == pytest.approx(850)
    remaining = await rl.adjust(TENANT, -1000, now_ms=now)  # usage beyond the reservation
    assert remaining == pytest.approx(-150)  # in debt: next requests wait longer
    d = await rl.reserve(TENANT, 10, now_ms=now)
    assert not d.allowed and d.retry_after == pytest.approx(16.0)


async def test_server_time_mode_works(redis_client):
    rl = TokenRateLimiter(redis_client)
    d = await rl.reserve(TENANT, 10)
    assert d.allowed
    assert await rl.peek(TENANT) <= 1000


async def test_idempotency_store_lifecycle(redis_client):
    store = IdempotencyStore(redis_client, ttl_s=60)
    assert (await store.begin("t1", "k1", "fp")).state == "new"
    assert (await store.begin("t1", "k1", "fp")).state == "in_progress"
    assert (await store.begin("t1", "k1", "other")).state == "mismatch"
    await store.complete("t1", "k1", "fp", {"body": {"x": 1}, "headers": {}})
    res = await store.begin("t1", "k1", "fp")
    assert res.state == "replay" and res.stored["body"] == {"x": 1}
    assert (await store.begin("t2", "k1", "fp")).state == "new"  # keys are per tenant
    await store.abandon("t2", "k1")
    assert (await store.begin("t2", "k1", "fp")).state == "new"
