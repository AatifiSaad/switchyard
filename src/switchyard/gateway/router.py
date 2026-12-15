"""Failover routing across providers, guarded by per-target circuit breakers.

Retry policy: the gateway fails over across *different* targets (bounded by the chain length)
but never retries the same target within one request. Clients (our workers) retry with
backoff. Keeping exactly one retry layer per hop avoids retry amplification: 3 layers x 3
retries each would turn one failing call into 27.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from ..log import get_logger
from ..metrics import GW_BREAKER_STATE, GW_FAILOVERS, GW_PROVIDER_CALLS, GW_PROVIDER_LATENCY
from ..resilience import CircuitBreaker
from ..telemetry import tracer
from .providers import ChatMessage, ChatParams, Provider, ProviderError, StreamDelta
from .registry import Registry, Route, Target

log = get_logger(__name__)

# Non-retryable errors normally mean "this request is bad" and would fail on every target, so we
# stop. Auth/permission/not-found errors are about *this provider's* configuration (bad key, model
# not enabled), so another provider may well succeed: fail over for those.
FAILOVER_ON_STATUS = {401, 403, 404}


def _is_fatal(exc: ProviderError) -> bool:
    return not exc.retryable and exc.status not in FAILOVER_ON_STATUS


class AllTargetsFailed(Exception):
    def __init__(self, route: str, errors: list[str], retry_after: float | None, all_rate_limited: bool):
        super().__init__(f"all targets failed for {route}: {errors}")
        self.route = route
        self.errors = errors
        self.retry_after = retry_after
        self.all_rate_limited = all_rate_limited


@dataclass
class Routed:
    result: Any
    target: Target
    failover: bool
    attempts: list[str] = field(default_factory=list)


@dataclass
class StreamHandle:
    target: Target
    failover: bool
    first: StreamDelta | None
    rest: AsyncIterator[StreamDelta]
    breaker: CircuitBreaker
    attempts: list[str]

    async def deltas(self) -> AsyncIterator[StreamDelta]:
        if self.first is not None:
            yield self.first
        async for d in self.rest:
            yield d


class Router:
    def __init__(
        self,
        registry: Registry,
        providers: dict[str, Provider],
        breaker_factory: Callable[[], CircuitBreaker],
        first_token_timeout_s: float = 15.0,
    ):
        self.registry = registry
        self.providers = providers
        self._breaker_factory = breaker_factory
        self._breakers: dict[str, CircuitBreaker] = {}
        self.first_token_timeout_s = first_token_timeout_s

    def breaker(self, target: Target) -> CircuitBreaker:
        br = self._breakers.get(target.key)
        if br is None:
            br = self._breakers[target.key] = self._breaker_factory()
        GW_BREAKER_STATE.labels(target.key).set(int(br.state))
        return br

    def breaker_states(self) -> dict[str, str]:
        return {key: br.state.name.lower() for key, br in self._breakers.items()}

    def _record(self, target: Target, br: CircuitBreaker, outcome: str, started: float | None = None) -> None:
        GW_PROVIDER_CALLS.labels(target.key, outcome).inc()
        if started is not None:
            GW_PROVIDER_LATENCY.labels(target.key).observe(time.perf_counter() - started)
        GW_BREAKER_STATE.labels(target.key).set(int(br.state))

    async def _call(self, route: Route, call: Callable[[Provider, Target], Awaitable[Any]]) -> Routed:
        attempts: list[str] = []
        retry_afters: list[float] = []
        rate_limited = 0
        for idx, target in enumerate(route.targets):
            br = self.breaker(target)
            if not br.allow():
                attempts.append(f"{target.key}: circuit open")
                self._record(target, br, "skipped_open")
                continue
            provider = self.providers[target.provider]
            started = time.perf_counter()
            with tracer.start_as_current_span("provider.call", attributes={"target": target.key}):
                try:
                    result = await call(provider, target)
                except ProviderError as exc:
                    if _is_fatal(exc):
                        # A bad request will fail everywhere; don't burn the rest of the chain.
                        br.record_success()  # the provider is healthy, the request isn't
                        self._record(target, br, "error_fatal", started)
                        raise
                    br.record_failure()
                    self._record(target, br, "error_retryable", started)
                    attempts.append(f"{target.key}: {exc}")
                    if exc.status == 429:
                        rate_limited += 1
                    if exc.retry_after is not None:
                        retry_afters.append(exc.retry_after)
                    log.warning("provider failed, trying next target",
                                extra={"fields": {"route": route.name, "target": target.key, "error": str(exc)}})
                    continue
            br.record_success()
            self._record(target, br, "success", started)
            if idx > 0:
                GW_FAILOVERS.labels(route.name).inc()
            return Routed(result=result, target=target, failover=idx > 0, attempts=attempts)
        raise AllTargetsFailed(
            route.name,
            attempts or ["no enabled targets"],
            retry_after=min(retry_afters) if retry_afters else None,
            all_rate_limited=rate_limited > 0 and rate_limited == len(attempts),
        )

    async def chat(self, route: Route, messages: list[ChatMessage], params: ChatParams) -> Routed:
        return await self._call(route, lambda p, t: p.chat(t.model, messages, params))

    async def embed(self, route: Route, inputs: list[str]) -> Routed:
        return await self._call(route, lambda p, t: p.embed(t.model, inputs, t.dimensions))

    async def open_stream(self, route: Route, messages: list[ChatMessage], params: ChatParams) -> StreamHandle:
        """Fail over until some target produces its first delta, then commit to that target.

        After the first token has reached the client we can't switch providers transparently:
        the client would get two different half-answers glued together. A failure after that
        point is reported in-stream instead (see the gateway's stream handler).
        """
        attempts: list[str] = []
        retry_afters: list[float] = []
        rate_limited = 0
        for idx, target in enumerate(route.targets):
            br = self.breaker(target)
            if not br.allow():
                attempts.append(f"{target.key}: circuit open")
                self._record(target, br, "skipped_open")
                continue
            agen = self.providers[target.provider].stream_chat(target.model, messages, params)
            started = time.perf_counter()
            try:
                first = await asyncio.wait_for(agen.__anext__(), timeout=self.first_token_timeout_s)
            except StopAsyncIteration:
                first = None
            except (ProviderError, TimeoutError) as exc:
                await _safe_aclose(agen)
                if isinstance(exc, ProviderError) and _is_fatal(exc):
                    br.record_success()
                    self._record(target, br, "error_fatal", started)
                    raise
                br.record_failure()
                self._record(target, br, "error_retryable", started)
                attempts.append(f"{target.key}: {str(exc) or 'first token timeout'}")
                if isinstance(exc, ProviderError):
                    if exc.status == 429:
                        rate_limited += 1
                    if exc.retry_after is not None:
                        retry_afters.append(exc.retry_after)
                continue
            if idx > 0:
                GW_FAILOVERS.labels(route.name).inc()
            GW_PROVIDER_LATENCY.labels(target.key).observe(time.perf_counter() - started)
            return StreamHandle(target=target, failover=idx > 0, first=first, rest=agen, breaker=br,
                                attempts=attempts)
        raise AllTargetsFailed(
            route.name,
            attempts or ["no enabled targets"],
            retry_after=min(retry_afters) if retry_afters else None,
            all_rate_limited=rate_limited > 0 and rate_limited == len(attempts),
        )

    def record_stream_outcome(self, handle: StreamHandle, ok: bool) -> None:
        if ok:
            handle.breaker.record_success()
            self._record(handle.target, handle.breaker, "success")
        else:
            handle.breaker.record_failure()
            self._record(handle.target, handle.breaker, "error_retryable")


async def _safe_aclose(agen: AsyncIterator) -> None:
    try:
        await agen.aclose()  # type: ignore[attr-defined]
    except Exception:
        pass
