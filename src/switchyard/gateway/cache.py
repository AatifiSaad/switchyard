"""Two cache layers in front of the providers.

Exact cache (Redis): key = hash of tenant + model + every message + sampling parameters.
  Cheap and always correct, but only hits on byte-identical requests.

Semantic cache (pgvector): matches requests whose *last user message* means the same thing.
  Everything else (model, parameters, system prompt, earlier turns) must match exactly through
  `context_hash`, so a paraphrase only hits within the same conversation context.

Trade-offs (measured by evals/cache_sweep.py):
  * every cacheable miss pays an extra embedding call;
  * a threshold that's too low returns the answer to a *different* question
    ("enable SSO" vs "disable SSO" can embed very close together);
  * entries are scoped per tenant so one customer never receives another's answer.
Only deterministic requests (temperature 0) are cached; with sampling, a cached answer would
quietly remove the variety the caller asked for.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence

import asyncpg
import redis.asyncio as aioredis

from .providers import ChatMessage, ChatParams


def _digest(obj) -> str:
    return hashlib.sha256(json.dumps(obj, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _params(params: ChatParams) -> dict:
    return {"t": params.temperature, "m": params.max_tokens, "p": params.top_p, "s": params.stop}


def exact_key(tenant_id: str, route: str, messages: Sequence[ChatMessage], params: ChatParams) -> str:
    return "sy:cache:" + _digest(
        {"tenant": tenant_id, "route": route, "msgs": [[m.role, m.content] for m in messages], "params": _params(params)}
    )


def context_hash(route: str, messages: Sequence[ChatMessage], params: ChatParams) -> str:
    """Hash of everything except the final user message."""
    return _digest({"route": route, "ctx": [[m.role, m.content] for m in messages[:-1]], "params": _params(params)})


def is_cacheable(params: ChatParams, messages: Sequence[ChatMessage], opt_out: bool) -> bool:
    return not opt_out and params.temperature == 0 and bool(messages) and messages[-1].role == "user"


class ExactCache:
    def __init__(self, redis: aioredis.Redis, ttl_s: int):
        self._redis = redis
        self._ttl = ttl_s

    async def get(self, key: str) -> dict | None:
        raw = await self._redis.get(key)
        return json.loads(raw) if raw else None

    async def set(self, key: str, value: dict) -> None:
        await self._redis.set(key, json.dumps(value), ex=self._ttl)


class SemanticCache:
    def __init__(self, pool: asyncpg.Pool, threshold: float, ttl_s: int):
        self._pool = pool
        self.threshold = threshold
        self._ttl = ttl_s

    async def lookup(self, tenant_id: str, ctx_hash: str, embedding: list[float]) -> tuple[dict | None, float | None]:
        row = await self._pool.fetchrow(
            """
            SELECT response, 1 - (embedding <=> $3) AS similarity
            FROM semantic_cache
            WHERE tenant_id = $1 AND context_hash = $2 AND expires_at > now()
            ORDER BY embedding <=> $3
            LIMIT 1
            """,
            tenant_id, ctx_hash, embedding,
        )
        if row is None:
            return None, None
        similarity = float(row["similarity"])
        if similarity >= self.threshold:
            return row["response"], similarity
        return None, similarity

    async def store(self, tenant_id: str, ctx_hash: str, prompt: str, embedding: list[float], response: dict) -> None:
        await self._pool.execute(
            """
            INSERT INTO semantic_cache (tenant_id, context_hash, prompt, embedding, response, expires_at)
            VALUES ($1, $2, $3, $4, $5, now() + make_interval(secs => $6))
            """,
            tenant_id, ctx_hash, prompt, embedding, response, float(self._ttl),
        )

    async def purge_expired(self) -> int:
        result = await self._pool.execute("DELETE FROM semantic_cache WHERE expires_at < now()")
        return int(result.split()[-1])
