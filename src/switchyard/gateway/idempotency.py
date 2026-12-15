"""Idempotency keys for non-streaming chat requests (same semantics as Stripe's API).

LLM calls are not deterministic and cost money. If a client times out and retries, the retry
must return the *first* answer instead of generating (and billing) a second, different one.

  first request   -> SET key {pending, fingerprint} NX, run, store response
  retry (done)    -> replay the stored response
  retry (running) -> 409, try again shortly
  same key, different body -> 422 (almost always a client bug)
  failed request  -> key deleted, so the client may retry
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Literal

import redis.asyncio as aioredis


@dataclass
class IdemResult:
    state: Literal["new", "replay", "in_progress", "mismatch"]
    stored: dict | None = None


class IdempotencyStore:
    def __init__(self, redis: aioredis.Redis, ttl_s: int, pending_ttl_s: int = 120):
        self._redis = redis
        self._ttl = ttl_s
        self._pending_ttl = pending_ttl_s

    @staticmethod
    def _key(tenant_id: str, key: str) -> str:
        return f"sy:idem:{tenant_id}:{key}"

    async def begin(self, tenant_id: str, key: str, fingerprint: str) -> IdemResult:
        rkey = self._key(tenant_id, key)
        # pending_ttl bounds how long a crashed request can block its key
        claimed = await self._redis.set(
            rkey, json.dumps({"state": "pending", "fp": fingerprint}), nx=True, ex=self._pending_ttl
        )
        if claimed:
            return IdemResult("new")
        raw = await self._redis.get(rkey)
        if raw is None:  # expired between the two calls; let the caller retry
            return IdemResult("in_progress")
        data = json.loads(raw)
        if data.get("fp") != fingerprint:
            return IdemResult("mismatch")
        if data.get("state") == "pending":
            return IdemResult("in_progress")
        return IdemResult("replay", data.get("response"))

    async def complete(self, tenant_id: str, key: str, fingerprint: str, response: dict) -> None:
        await self._redis.set(
            self._key(tenant_id, key),
            json.dumps({"state": "done", "fp": fingerprint, "response": response}),
            ex=self._ttl,
        )

    async def abandon(self, tenant_id: str, key: str) -> None:
        await self._redis.delete(self._key(tenant_id, key))
