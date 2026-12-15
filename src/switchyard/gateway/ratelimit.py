"""Per-tenant token-bucket rate limiting in *tokens*, not requests.

One request can cost 50 tokens or 50,000, so limiting requests per second says little about
the load placed on providers. Each tenant's bucket holds `burst_tokens` and refills at
`tokens_per_minute / 60` per second.

Reserve-then-reconcile: before calling a provider we don't know the output length, so we reserve
`estimated_prompt + max_tokens`. When the response arrives we adjust the bucket by the
difference (usually a refund). If the real usage exceeds the reservation the bucket can go
negative: the tenant is in debt and waits a bit longer next time.

Both operations run as Lua scripts so the read-modify-write is atomic in Redis, and they use
Redis server time so gateway replicas with skewed clocks agree.
"""

from __future__ import annotations

from dataclasses import dataclass

import redis.asyncio as aioredis

from ..auth import Tenant

_NOW = """
local now_ms
if ARGV[4] ~= nil and ARGV[4] ~= '' then
  now_ms = tonumber(ARGV[4])
else
  local t = redis.call('TIME')
  now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end
"""

_REFILL = """
local capacity = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])            -- tokens per second
local state = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(state[1])
local ts = tonumber(state[2])
if tokens == nil then tokens = capacity; ts = now_ms end
tokens = math.min(capacity, tokens + math.max(0, now_ms - ts) / 1000.0 * rate)
"""

_SAVE = """
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(now_ms))
redis.call('PEXPIRE', KEYS[1], math.ceil(capacity / rate * 1000) + 60000)
"""

RESERVE_LUA = _NOW + _REFILL + """
local cost = tonumber(ARGV[3])
local allowed = 0
local wait = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  wait = (cost - tokens) / rate
end
""" + _SAVE + """
return {allowed, tostring(tokens), tostring(wait)}
"""

ADJUST_LUA = _NOW + _REFILL + """
local delta = tonumber(ARGV[3])            -- > 0 refunds, < 0 charges extra usage
tokens = math.min(capacity, tokens + delta)
""" + _SAVE + """
return tostring(tokens)
"""


@dataclass
class RateDecision:
    allowed: bool
    remaining: float
    retry_after: float


class TokenRateLimiter:
    def __init__(self, redis: aioredis.Redis, prefix: str = "sy:rl"):
        self._redis = redis
        self._prefix = prefix
        self._reserve = redis.register_script(RESERVE_LUA)
        self._adjust = redis.register_script(ADJUST_LUA)

    def _key(self, tenant: Tenant) -> str:
        return f"{self._prefix}:{tenant.id}"

    @staticmethod
    def _args(tenant: Tenant, amount: float, now_ms: int | None) -> list:
        rate = max(tenant.tokens_per_minute, 1) / 60.0
        return [tenant.burst_tokens, rate, amount, "" if now_ms is None else now_ms]

    async def reserve(self, tenant: Tenant, cost: int, now_ms: int | None = None) -> RateDecision:
        allowed, remaining, wait = await self._reserve(keys=[self._key(tenant)],
                                                       args=self._args(tenant, cost, now_ms))
        return RateDecision(bool(int(allowed)), float(remaining), float(wait))

    async def adjust(self, tenant: Tenant, delta: float, now_ms: int | None = None) -> float:
        """Positive delta refunds tokens, negative charges more. Returns the new balance."""
        remaining = await self._adjust(keys=[self._key(tenant)], args=self._args(tenant, delta, now_ms))
        return float(remaining)

    async def peek(self, tenant: Tenant) -> float:
        return await self.adjust(tenant, 0)
