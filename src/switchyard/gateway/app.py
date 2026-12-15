"""LLM gateway: one OpenAI-compatible API in front of many model providers.

Request path for POST /v1/chat/completions:

  auth -> idempotency check -> budget check -> token reservation (rate limit)
       -> exact cache -> semantic cache -> router (failover + circuit breakers)
       -> reconcile tokens -> record cost -> store in caches -> respond
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import math
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Literal

import redis.asyncio as aioredis
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, ConfigDict, Field

from ..auth import Tenant, TenantStore, authenticate
from ..config import Settings, get_settings
from ..db import check_embed_dim, create_pool
from ..errors import ApiError, install_error_handlers
from ..log import get_logger, setup_logging
from ..metrics import (
    GW_CACHE,
    GW_COST,
    GW_LATENCY,
    GW_RATE_LIMITED,
    GW_REQUESTS,
    GW_STREAM_INTERRUPTED,
    GW_TOKENS,
    GW_TTFT,
)
from ..resilience import CircuitBreaker
from ..telemetry import instrument_fastapi, setup_tracing, tracer
from ..tokens import estimate_prompt_tokens, estimate_text_tokens
from .cache import ExactCache, SemanticCache, context_hash, exact_key, is_cacheable
from .idempotency import IdempotencyStore
from .providers import ChatMessage, ChatParams, ProviderError
from .ratelimit import TokenRateLimiter
from .registry import Registry, Route
from .router import AllTargetsFailed, Router, StreamHandle, _safe_aclose
from .usage import UsageRecorder

log = get_logger(__name__)


# --- request schemas (OpenAI-compatible subset) -------------------------------------------------
class MessageIn(BaseModel):
    model_config = ConfigDict(extra="ignore")
    role: Literal["system", "user", "assistant"]
    content: str


class ChatRequest(BaseModel):
    model_config = ConfigDict(extra="ignore")
    model: str
    messages: list[MessageIn] = Field(min_length=1)
    temperature: float | None = Field(default=None, ge=0, le=2)
    top_p: float | None = Field(default=None, gt=0, le=1)
    max_tokens: int | None = Field(default=None, ge=1, le=65536)
    stop: str | list[str] | None = None
    stream: bool = False


class EmbeddingRequest(BaseModel):
    model_config = ConfigDict(extra="ignore")
    model: str
    input: str | list[str]


class Gateway:
    def __init__(self, settings: Settings):
        self.s = settings
        self._bg: set[asyncio.Task] = set()

    # --- lifecycle -------------------------------------------------------------------------------
    async def start(self) -> None:
        s = self.s
        self.pool = await create_pool(s.database_url, max_size=20)
        await check_embed_dim(self.pool, s.embed_dim)
        self.redis = aioredis.from_url(s.redis_url, decode_responses=True)
        self.registry = Registry.load(s.models_config)
        self.providers = self.registry.build_providers(s.provider_timeout_s)
        self.router = Router(
            self.registry,
            self.providers,
            breaker_factory=lambda: CircuitBreaker(s.breaker_failure_threshold, s.breaker_reset_s),
            first_token_timeout_s=s.stream_first_token_timeout_s,
        )
        self.tenants = TenantStore(self.pool)
        self.limiter = TokenRateLimiter(self.redis)
        self.exact = ExactCache(self.redis, s.exact_cache_ttl_s)
        self.semantic = SemanticCache(self.pool, s.semantic_cache_threshold, s.semantic_cache_ttl_s)
        self.idem = IdempotencyStore(self.redis, s.idempotency_ttl_s)
        self.usage = UsageRecorder(self.pool, self.redis)
        await self.usage.start()
        self._spawn_bg(self._maintenance())
        log.info("gateway started", extra={"fields": {"routes": sorted(self.registry.routes),
                                                       "providers": sorted(self.providers)}})

    async def stop(self) -> None:
        for task in list(self._bg):
            task.cancel()
        await self.usage.stop()
        for p in self.providers.values():
            await p.aclose()
        await self.redis.aclose()
        await self.pool.close()

    def _spawn_bg(self, coro) -> None:
        task = asyncio.create_task(coro)
        self._bg.add(task)
        task.add_done_callback(self._bg.discard)

    async def _maintenance(self) -> None:
        while True:
            await asyncio.sleep(600)
            with contextlib.suppress(Exception):
                n = await self.semantic.purge_expired()
                log.info("purged expired semantic cache rows", extra={"fields": {"rows": n}})

    # --- helpers ---------------------------------------------------------------------------------
    def _route(self, name: str, kind: str) -> Route:
        route = self.registry.route(name)
        if route is None or route.kind != kind:
            raise ApiError(404, "model_not_found", f"Unknown {kind} model {name!r}. See GET /v1/models.")
        if not route.targets:
            raise ApiError(503, "model_unavailable", f"Model {name!r} has no enabled providers.")
        return route

    async def _admit(self, tenant: Tenant, reserved: int) -> float:
        """Budget check + token reservation. Returns the remaining token balance."""
        spend = await self.usage.get_spend(tenant.id)
        if spend >= tenant.monthly_budget_usd:
            raise ApiError(
                402, "budget_exceeded",
                f"Monthly budget of ${tenant.monthly_budget_usd:.2f} reached (spent ${spend:.4f}).",
            )
        if reserved > tenant.burst_tokens:
            raise ApiError(
                400, "request_too_large",
                f"Request may use {reserved} tokens but your limit allows {tenant.burst_tokens} at once. "
                "Lower max_tokens or shorten the prompt.",
            )
        decision = await self.limiter.reserve(tenant, reserved)
        if not decision.allowed:
            GW_RATE_LIMITED.labels(tenant.id).inc()
            raise ApiError(
                429, "rate_limited",
                f"Token rate limit exceeded ({tenant.tokens_per_minute} tokens/min).",
                {
                    "retry-after": str(max(1, math.ceil(decision.retry_after))),
                    "x-ratelimit-remaining-tokens": str(int(max(0.0, decision.remaining))),
                },
            )
        return decision.remaining

    @staticmethod
    def _upstream_unavailable(exc: AllTargetsFailed) -> ApiError:
        retry_after = str(max(1, math.ceil(exc.retry_after or 1)))
        if exc.all_rate_limited:
            return ApiError(429, "upstream_rate_limited", "All providers for this model are rate limiting us.",
                            {"retry-after": retry_after})
        return ApiError(503, "upstream_unavailable", f"No provider could serve {exc.route!r}: {exc.errors}",
                        {"retry-after": retry_after})

    @staticmethod
    def _upstream_rejected(exc: ProviderError) -> ApiError:
        status = 400 if exc.status and 400 <= exc.status < 500 else 502
        return ApiError(status, "upstream_rejected", str(exc))

    @staticmethod
    def _headers(request_id: str, provider: str, cache: str, failover: bool, remaining: float) -> dict[str, str]:
        return {
            "x-request-id": request_id,
            "x-switchyard-provider": provider,
            "x-switchyard-cache": cache,
            "x-switchyard-failover": "true" if failover else "false",
            "x-ratelimit-remaining-tokens": str(int(max(0.0, remaining))),
        }

    @staticmethod
    def _payload(request_id: str, route: str, content: str, finish: str, pt: int, ct: int, meta: dict) -> dict:
        return {
            "id": request_id,
            "object": "chat.completion",
            "created": int(time.time()),
            "model": route,
            "choices": [{"index": 0, "message": {"role": "assistant", "content": content}, "finish_reason": finish}],
            "usage": {"prompt_tokens": pt, "completion_tokens": ct, "total_tokens": pt + ct},
            "switchyard": meta,
        }

    def _observe(self, tenant: Tenant, route: str, endpoint: str, status: int, cache: str, started: float,
                 pt: int = 0, ct: int = 0, cost: float = 0.0, provider_model: str | None = None) -> None:
        GW_REQUESTS.labels(route, endpoint, str(status), cache).inc()
        GW_LATENCY.labels(endpoint, cache).observe(time.perf_counter() - started)
        if pt:
            GW_TOKENS.labels(tenant.id, "prompt").inc(pt)
        if ct:
            GW_TOKENS.labels(tenant.id, "completion").inc(ct)
        if cost and provider_model:
            GW_COST.labels(tenant.id, provider_model).inc(cost)

    # --- caching ---------------------------------------------------------------------------------
    async def _embed_for_cache(self, tenant: Tenant, text: str) -> list[float] | None:
        route = self.registry.route(self.s.embed_model)
        if route is None or not route.targets:
            return None
        started = time.perf_counter()
        try:
            routed = await self.router.embed(route, [text])
        except (AllTargetsFailed, ProviderError) as exc:
            log.warning("semantic cache embedding failed; skipping cache", extra={"fields": {"error": str(exc)}})
            return None
        res = routed.result
        cost = self.registry.price(routed.target.model).cost(res.prompt_tokens, 0)
        await self.usage.add_spend(tenant.id, cost)
        self.usage.record(
            tenant_id=tenant.id, request_id="cache-embed-" + uuid.uuid4().hex[:12], route=route.name,
            provider=routed.target.provider, provider_model=routed.target.model, prompt_tokens=res.prompt_tokens,
            completion_tokens=0, cost_usd=cost, cache="cache-embed", failover=routed.failover,
            latency_ms=int((time.perf_counter() - started) * 1000), status=200,
        )
        return res.vectors[0]

    async def _cache_lookup(self, tenant: Tenant, route: Route, messages: list[ChatMessage], params: ChatParams,
                            semantic_ok: bool = True):
        """Returns (hit or None, cache state, similarity, prompt embedding)."""
        with tracer.start_as_current_span("cache.lookup"):
            hit = await self.exact.get(exact_key(tenant.id, route.name, messages, params))
            GW_CACHE.labels("exact", "hit" if hit else "miss").inc()
            if hit:
                return hit, "exact", None, None
            if not (self.s.semantic_cache_enabled and semantic_ok):
                return None, "miss", None, None
            emb = await self._embed_for_cache(tenant, messages[-1].content)
            if emb is None:
                return None, "miss", None, None
            try:
                hit, similarity = await self.semantic.lookup(tenant.id, context_hash(route.name, messages, params), emb)
            except Exception as exc:  # the cache must never fail a request
                log.warning("semantic cache lookup failed", extra={"fields": {"error": str(exc)}})
                return None, "miss", None, None
            GW_CACHE.labels("semantic", "hit" if hit else "miss").inc()
            return hit, ("semantic" if hit else "miss"), similarity, emb

    async def _cache_store(self, tenant: Tenant, route: Route, messages: list[ChatMessage], params: ChatParams,
                           entry: dict, emb: list[float] | None) -> None:
        try:
            await self.exact.set(exact_key(tenant.id, route.name, messages, params), entry)
            if emb is not None and self.s.semantic_cache_enabled:
                await self.semantic.store(tenant.id, context_hash(route.name, messages, params),
                                          messages[-1].content, emb, entry)
        except Exception as exc:
            log.warning("cache store failed", extra={"fields": {"error": str(exc)}})

    # --- chat --------------------------------------------------------------------------------------
    async def chat(self, tenant: Tenant, body: ChatRequest, request: Request):
        route = self._route(body.model, "chat")
        messages = [ChatMessage(m.role, m.content) for m in body.messages]
        stop = [body.stop] if isinstance(body.stop, str) else body.stop
        params = ChatParams(max_tokens=body.max_tokens or self.s.default_max_tokens,
                            temperature=body.temperature, top_p=body.top_p, stop=stop)
        request_id = "chatcmpl-" + uuid.uuid4().hex
        # x-switchyard-cache: "off" disables caching, "exact" allows only byte-identical hits.
        # Templated prompts (RAG, extraction) must use "exact": the shared template dominates the
        # embedding, so two different documents can look "semantically identical".
        mode = request.headers.get("x-switchyard-cache", "").lower()
        cacheable = is_cacheable(params, messages, opt_out=mode in ("off", "bypass", "false"))
        semantic_ok = cacheable and mode != "exact"
        idem_key = request.headers.get("idempotency-key")

        if body.stream:
            if idem_key:
                raise ApiError(400, "idempotency_unsupported", "Idempotency-Key is not supported for streaming.")
            return await self._chat_stream(tenant, route, messages, params, request_id, cacheable, semantic_ok)

        if not idem_key:
            payload, headers = await self._chat_once(tenant, route, messages, params, request_id, cacheable,
                                                     semantic_ok)
            return JSONResponse(payload, headers=headers)

        fingerprint = hashlib.sha256(body.model_dump_json().encode()).hexdigest()
        res = await self.idem.begin(tenant.id, idem_key, fingerprint)
        if res.state == "replay" and res.stored:
            headers = {**res.stored["headers"], "x-switchyard-idempotent-replay": "true"}
            return JSONResponse(res.stored["body"], headers=headers)
        if res.state == "in_progress":
            raise ApiError(409, "idempotency_in_progress", "A request with this Idempotency-Key is still running.",
                           {"retry-after": "1"})
        if res.state == "mismatch":
            raise ApiError(422, "idempotency_key_reused", "This Idempotency-Key was already used with a different body.")
        try:
            payload, headers = await self._chat_once(tenant, route, messages, params, request_id, cacheable,
                                                     semantic_ok)
        except BaseException:
            await self.idem.abandon(tenant.id, idem_key)
            raise
        await self.idem.complete(tenant.id, idem_key, fingerprint, {"body": payload, "headers": headers})
        return JSONResponse(payload, headers=headers)

    async def _chat_once(self, tenant: Tenant, route: Route, messages: list[ChatMessage], params: ChatParams,
                         request_id: str, cacheable: bool, semantic_ok: bool) -> tuple[dict, dict]:
        started = time.perf_counter()
        reserved = estimate_prompt_tokens(messages) + params.max_tokens
        remaining = await self._admit(tenant, reserved)

        emb = similarity = None
        if cacheable:
            hit, state, similarity, emb = await self._cache_lookup(tenant, route, messages, params, semantic_ok)
            if hit:
                remaining = await self.limiter.adjust(tenant, reserved)  # nothing went upstream: refund
                meta = {"provider": hit["provider"], "provider_model": hit["provider_model"], "cache": state,
                        "similarity": similarity, "failover": False, "cost_usd": 0.0}
                payload = self._payload(request_id, route.name, hit["content"], hit["finish_reason"],
                                        hit["prompt_tokens"], hit["completion_tokens"], meta)
                self._observe(tenant, route.name, "chat", 200, state, started)
                self.usage.record(tenant_id=tenant.id, request_id=request_id, route=route.name,
                                  provider=hit["provider"], provider_model=hit["provider_model"], prompt_tokens=0,
                                  completion_tokens=0, cost_usd=0, cache=state, failover=False,
                                  latency_ms=int((time.perf_counter() - started) * 1000), status=200)
                return payload, self._headers(request_id, hit["provider"], state, False, remaining)

        try:
            with tracer.start_as_current_span("gateway.route", attributes={"route": route.name, "tenant": tenant.id}):
                routed = await self.router.chat(route, messages, params)
        except AllTargetsFailed as exc:
            await self.limiter.adjust(tenant, reserved)
            self._observe(tenant, route.name, "chat", 503, "miss", started)
            raise self._upstream_unavailable(exc) from exc
        except ProviderError as exc:
            await self.limiter.adjust(tenant, reserved)
            self._observe(tenant, route.name, "chat", 502, "miss", started)
            raise self._upstream_rejected(exc) from exc

        res = routed.result
        remaining = await self.limiter.adjust(tenant, reserved - (res.prompt_tokens + res.completion_tokens))
        cost = self.registry.price(routed.target.model).cost(res.prompt_tokens, res.completion_tokens)
        await self.usage.add_spend(tenant.id, cost)

        if cacheable and res.finish_reason == "stop":
            entry = {"content": res.content, "finish_reason": res.finish_reason, "prompt_tokens": res.prompt_tokens,
                     "completion_tokens": res.completion_tokens, "provider": routed.target.provider,
                     "provider_model": routed.target.model}
            await self._cache_store(tenant, route, messages, params, entry, emb)

        meta = {"provider": routed.target.provider, "provider_model": routed.target.model, "cache": "miss",
                "similarity": similarity, "failover": routed.failover, "attempts": routed.attempts,
                "cost_usd": round(cost, 8)}
        payload = self._payload(request_id, route.name, res.content, res.finish_reason, res.prompt_tokens,
                                res.completion_tokens, meta)
        self._observe(tenant, route.name, "chat", 200, "miss", started, res.prompt_tokens, res.completion_tokens,
                      cost, routed.target.model)
        self.usage.record(tenant_id=tenant.id, request_id=request_id, route=route.name,
                          provider=routed.target.provider, provider_model=routed.target.model,
                          prompt_tokens=res.prompt_tokens, completion_tokens=res.completion_tokens, cost_usd=cost,
                          cache="miss", failover=routed.failover,
                          latency_ms=int((time.perf_counter() - started) * 1000), status=200)
        return payload, self._headers(request_id, routed.target.provider, "miss", routed.failover, remaining)

    # --- streaming ---------------------------------------------------------------------------------
    async def _chat_stream(self, tenant: Tenant, route: Route, messages: list[ChatMessage], params: ChatParams,
                           request_id: str, cacheable: bool, semantic_ok: bool) -> StreamingResponse:
        started = time.perf_counter()
        reserved = estimate_prompt_tokens(messages) + params.max_tokens
        remaining = await self._admit(tenant, reserved)
        emb = None
        if cacheable:
            hit, state, _sim, emb = await self._cache_lookup(tenant, route, messages, params, semantic_ok)
            if hit:
                remaining = await self.limiter.adjust(tenant, reserved)
                self._observe(tenant, route.name, "chat_stream", 200, state, started)
                return StreamingResponse(
                    self._replay_stream(request_id, route.name, hit),
                    media_type="text/event-stream",
                    headers=self._headers(request_id, hit["provider"], state, False, remaining),
                )
        try:
            handle = await self.router.open_stream(route, messages, params)
        except AllTargetsFailed as exc:
            await self.limiter.adjust(tenant, reserved)
            self._observe(tenant, route.name, "chat_stream", 503, "miss", started)
            raise self._upstream_unavailable(exc) from exc
        except ProviderError as exc:
            await self.limiter.adjust(tenant, reserved)
            self._observe(tenant, route.name, "chat_stream", 502, "miss", started)
            raise self._upstream_rejected(exc) from exc
        body = self._stream_body(tenant, route, messages, params, request_id, handle, reserved, cacheable, emb, started)
        return StreamingResponse(body, media_type="text/event-stream",
                                 headers=self._headers(request_id, handle.target.provider, "miss", handle.failover,
                                                       remaining))

    @staticmethod
    def _chunk(request_id: str, created: int, route: str, delta: dict, finish: str | None = None,
               usage: dict | None = None) -> str:
        chunk: dict = {"id": request_id, "object": "chat.completion.chunk", "created": created, "model": route,
                       "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}
        if usage is not None:
            chunk["usage"] = usage
        return f"data: {json.dumps(chunk)}\n\n"

    async def _replay_stream(self, request_id: str, route: str, hit: dict) -> AsyncIterator[str]:
        created = int(time.time())
        yield self._chunk(request_id, created, route, {"role": "assistant", "content": ""})
        yield self._chunk(request_id, created, route, {"content": hit["content"]})
        usage = {"prompt_tokens": hit["prompt_tokens"], "completion_tokens": hit["completion_tokens"],
                 "total_tokens": hit["prompt_tokens"] + hit["completion_tokens"]}
        yield self._chunk(request_id, created, route, {}, hit["finish_reason"], usage)
        yield "data: [DONE]\n\n"

    async def _stream_body(self, tenant: Tenant, route: Route, messages: list[ChatMessage], params: ChatParams,
                           request_id: str, handle: StreamHandle, reserved: int, cacheable: bool,
                           emb: list[float] | None, started: float) -> AsyncIterator[str]:
        created = int(time.time())
        parts: list[str] = []
        state = {"pt": None, "ct": None, "finish": None, "ok": False, "provider_failed": False}
        first_token = False
        try:
            yield self._chunk(request_id, created, route.name, {"role": "assistant", "content": ""})
            async for d in handle.deltas():
                if d.text:
                    if not first_token:
                        first_token = True
                        GW_TTFT.labels(route.name).observe(time.perf_counter() - started)
                    parts.append(d.text)
                    yield self._chunk(request_id, created, route.name, {"content": d.text})
                if d.finish_reason:
                    state["finish"] = d.finish_reason
                if d.prompt_tokens is not None:
                    state["pt"] = d.prompt_tokens
                if d.completion_tokens is not None:
                    state["ct"] = d.completion_tokens
            state["ok"] = True
            pt = state["pt"] if state["pt"] is not None else estimate_prompt_tokens(messages)
            ct = state["ct"] if state["ct"] is not None else estimate_text_tokens("".join(parts))
            usage = {"prompt_tokens": pt, "completion_tokens": ct, "total_tokens": pt + ct}
            yield self._chunk(request_id, created, route.name, {}, state["finish"] or "stop", usage)
            yield "data: [DONE]\n\n"
        except ProviderError as exc:
            # Too late to fail over: the client already has part of this provider's answer.
            state["provider_failed"] = True
            GW_STREAM_INTERRUPTED.labels(handle.target.key).inc()
            err = {"error": {"message": f"upstream stream interrupted after {len(parts)} chunks: {exc}",
                             "type": "api_error", "code": "stream_interrupted"}}
            yield f"data: {json.dumps(err)}\n\n"
            yield "data: [DONE]\n\n"
        finally:
            # Settle accounting in a separate task: if the client disconnected, this generator is
            # being cancelled and awaiting here could be interrupted half-way.
            self._spawn_bg(self._settle_stream(tenant, route, messages, params, request_id, handle, reserved,
                                               parts, state, cacheable, emb, started))

    async def _settle_stream(self, tenant: Tenant, route: Route, messages: list[ChatMessage], params: ChatParams,
                             request_id: str, handle: StreamHandle, reserved: int, parts: list[str], state: dict,
                             cacheable: bool, emb: list[float] | None, started: float) -> None:
        try:
            pt = state["pt"] if state["pt"] is not None else estimate_prompt_tokens(messages)
            ct = state["ct"] if state["ct"] is not None else estimate_text_tokens("".join(parts))
            await self.limiter.adjust(tenant, reserved - (pt + ct))
            cost = self.registry.price(handle.target.model).cost(pt, ct)
            await self.usage.add_spend(tenant.id, cost)
            if state["ok"]:
                self.router.record_stream_outcome(handle, True)
            elif state["provider_failed"]:
                self.router.record_stream_outcome(handle, False)
            else:
                await _safe_aclose(handle.rest)  # client went away; stop reading from the provider
            content = "".join(parts)
            if state["ok"] and cacheable and state["finish"] in (None, "stop"):
                entry = {"content": content, "finish_reason": "stop", "prompt_tokens": pt, "completion_tokens": ct,
                         "provider": handle.target.provider, "provider_model": handle.target.model}
                await self._cache_store(tenant, route, messages, params, entry, emb)
            status = 200 if state["ok"] else (502 if state["provider_failed"] else 499)
            self._observe(tenant, route.name, "chat_stream", status, "miss", started, pt, ct, cost, handle.target.model)
            self.usage.record(tenant_id=tenant.id, request_id=request_id, route=route.name,
                              provider=handle.target.provider, provider_model=handle.target.model, prompt_tokens=pt,
                              completion_tokens=ct, cost_usd=cost, cache="miss", failover=handle.failover,
                              latency_ms=int((time.perf_counter() - started) * 1000), status=status)
        except Exception:
            log.exception("failed to settle stream accounting")

    # --- embeddings --------------------------------------------------------------------------------
    async def embeddings(self, tenant: Tenant, body: EmbeddingRequest) -> JSONResponse:
        started = time.perf_counter()
        route = self._route(body.model, "embedding")
        inputs = [body.input] if isinstance(body.input, str) else list(body.input)
        if not inputs or len(inputs) > 2048:
            raise ApiError(400, "invalid_input", "input must contain between 1 and 2048 strings")
        reserved = sum(estimate_text_tokens(t) for t in inputs) or 1
        remaining = await self._admit(tenant, reserved)
        try:
            routed = await self.router.embed(route, inputs)
        except AllTargetsFailed as exc:
            await self.limiter.adjust(tenant, reserved)
            self._observe(tenant, route.name, "embeddings", 503, "none", started)
            raise self._upstream_unavailable(exc) from exc
        except ProviderError as exc:
            await self.limiter.adjust(tenant, reserved)
            self._observe(tenant, route.name, "embeddings", 502, "none", started)
            raise self._upstream_rejected(exc) from exc
        res = routed.result
        remaining = await self.limiter.adjust(tenant, reserved - res.prompt_tokens)
        cost = self.registry.price(routed.target.model).cost(res.prompt_tokens, 0)
        await self.usage.add_spend(tenant.id, cost)
        self._observe(tenant, route.name, "embeddings", 200, "none", started, res.prompt_tokens, 0, cost,
                      routed.target.model)
        request_id = "emb-" + uuid.uuid4().hex
        self.usage.record(tenant_id=tenant.id, request_id=request_id, route=route.name,
                          provider=routed.target.provider, provider_model=routed.target.model,
                          prompt_tokens=res.prompt_tokens, completion_tokens=0, cost_usd=cost, cache="none",
                          failover=routed.failover, latency_ms=int((time.perf_counter() - started) * 1000), status=200)
        payload = {
            "object": "list",
            "data": [{"object": "embedding", "index": i, "embedding": v} for i, v in enumerate(res.vectors)],
            "model": route.name,
            "usage": {"prompt_tokens": res.prompt_tokens, "total_tokens": res.prompt_tokens},
        }
        return JSONResponse(payload, headers=self._headers(request_id, routed.target.provider, "none",
                                                           routed.failover, remaining))


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()
    setup_logging(settings.log_level)
    setup_tracing(f"{settings.service_name}-gateway", settings.otel_endpoint)
    gw = Gateway(settings)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await gw.start()
        app.state.gw = gw
        yield
        await gw.stop()

    app = FastAPI(title="Switchyard LLM Gateway", version="0.1.0", lifespan=lifespan)
    install_error_handlers(app)
    instrument_fastapi(app)

    @app.get("/metrics", include_in_schema=False)
    async def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    async def tenant_of(request: Request) -> Tenant:
        return await authenticate(request, gw.tenants, settings.internal_token)

    @app.post("/v1/chat/completions")
    async def chat_completions(body: ChatRequest, request: Request):
        return await gw.chat(await tenant_of(request), body, request)

    @app.post("/v1/embeddings")
    async def embeddings(body: EmbeddingRequest, request: Request):
        return await gw.embeddings(await tenant_of(request), body)

    @app.get("/v1/models")
    async def models(request: Request):
        await tenant_of(request)
        data = [
            {"id": r.name, "object": "model", "owned_by": "switchyard", "kind": r.kind,
             "targets": [t.key for t in r.targets]}
            for r in gw.registry.routes.values()
        ]
        return {"object": "list", "data": data}

    @app.get("/v1/usage")
    async def usage(request: Request):
        tenant = await tenant_of(request)
        return {
            "tenant": tenant.id,
            "month_spend_usd": round(await gw.usage.get_spend(tenant.id), 6),
            "monthly_budget_usd": tenant.monthly_budget_usd,
            "tokens_available_now": int(max(0.0, await gw.limiter.peek(tenant))),
            "tokens_per_minute": tenant.tokens_per_minute,
        }

    @app.get("/v1/status")
    async def status(request: Request):
        await tenant_of(request)
        return {"circuit_breakers": gw.router.breaker_states()}

    @app.get("/healthz")
    async def healthz():
        return {"status": "ok"}

    @app.get("/readyz")
    async def readyz():
        try:
            await asyncio.wait_for(gw.pool.fetchval("SELECT 1"), 2)
            await asyncio.wait_for(gw.redis.ping(), 2)
        except Exception as exc:
            return JSONResponse({"status": "not ready", "error": str(exc)}, status_code=503)
        return {"status": "ready"}

    return app
