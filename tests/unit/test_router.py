import asyncio

import pytest

from switchyard.gateway.providers import ChatMessage, ChatParams, ChatResult, Provider, ProviderError, StreamDelta
from switchyard.gateway.registry import Registry
from switchyard.gateway.router import AllTargetsFailed, Router
from switchyard.resilience import BreakerState, CircuitBreaker

MSGS = [ChatMessage("user", "hi")]
PARAMS = ChatParams(max_tokens=10, temperature=0)


class StubProvider(Provider):
    """Fails with the queued errors first, then succeeds."""

    def __init__(self, name, errors=(), stream_words=("a", "b", "c"), stream_fail_at=None, hang=False):
        self.name = name
        self.errors = list(errors)
        self.calls = 0
        self.stream_words = stream_words
        self.stream_fail_at = stream_fail_at
        self.hang = hang

    async def chat(self, model, messages, params):
        self.calls += 1
        if self.errors:
            raise self.errors.pop(0)
        return ChatResult(f"{self.name}:{model}", "stop", 3, 2, model)

    async def stream_chat(self, model, messages, params):
        self.calls += 1
        if self.hang:
            await asyncio.sleep(10)
        if self.errors:
            raise self.errors.pop(0)
        for i, w in enumerate(self.stream_words):
            if self.stream_fail_at == i:
                raise ProviderError(self.name, "connection dropped", retryable=True)
            yield StreamDelta(text=w)
        yield StreamDelta(finish_reason="stop", prompt_tokens=3, completion_tokens=3)

    async def embed(self, model, inputs, dimensions=None):
        raise NotImplementedError


def make_router(a: StubProvider, b: StubProvider, threshold=2, first_token_timeout=1.0) -> Router:
    reg = Registry.from_dict(
        {
            "providers": {"a": {"type": "openai_compat", "base_url": "http://a"},
                          "b": {"type": "openai_compat", "base_url": "http://b"}},
            "models": {"chat": {"kind": "chat", "targets": [{"provider": "a", "model": "m1"},
                                                            {"provider": "b", "model": "m2"}]}},
        },
        env={},
    )
    return Router(reg, {"a": a, "b": b}, lambda: CircuitBreaker(threshold, 30), first_token_timeout)


def err(status, retryable=True, retry_after=None):
    return ProviderError("x", f"status {status}", retryable=retryable, status=status, retry_after=retry_after)


async def test_primary_success_no_failover():
    a, b = StubProvider("a"), StubProvider("b")
    router = make_router(a, b)
    routed = await router.chat(router.registry.route("chat"), MSGS, PARAMS)
    assert routed.result.content == "a:m1" and not routed.failover and b.calls == 0


async def test_retryable_error_fails_over_to_next_target():
    a, b = StubProvider("a", errors=[err(503)]), StubProvider("b")
    router = make_router(a, b)
    routed = await router.chat(router.registry.route("chat"), MSGS, PARAMS)
    assert routed.result.content == "b:m2" and routed.failover
    assert routed.attempts and "a/m1" in routed.attempts[0]


async def test_bad_request_is_not_failed_over():
    a, b = StubProvider("a", errors=[err(400, retryable=False)]), StubProvider("b")
    router = make_router(a, b)
    with pytest.raises(ProviderError):
        await router.chat(router.registry.route("chat"), MSGS, PARAMS)
    assert b.calls == 0


async def test_auth_error_on_one_provider_fails_over():
    a, b = StubProvider("a", errors=[err(401, retryable=False)]), StubProvider("b")
    router = make_router(a, b)
    routed = await router.chat(router.registry.route("chat"), MSGS, PARAMS)
    assert routed.target.provider == "b"


async def test_breaker_opens_and_skips_dead_primary():
    a = StubProvider("a", errors=[err(500)] * 10)
    b = StubProvider("b")
    router = make_router(a, b, threshold=2)
    route = router.registry.route("chat")
    for _ in range(2):
        await router.chat(route, MSGS, PARAMS)
    assert router.breaker(route.targets[0]).state is BreakerState.OPEN
    calls_before = a.calls
    routed = await router.chat(route, MSGS, PARAMS)
    assert a.calls == calls_before  # skipped without a call: no timeout paid
    assert "circuit open" in routed.attempts[0]


async def test_all_targets_rate_limited_reports_retry_after():
    a = StubProvider("a", errors=[err(429, retry_after=3)])
    b = StubProvider("b", errors=[err(429, retry_after=1.5)])
    router = make_router(a, b)
    with pytest.raises(AllTargetsFailed) as info:
        await router.chat(router.registry.route("chat"), MSGS, PARAMS)
    assert info.value.all_rate_limited and info.value.retry_after == 1.5


async def test_stream_fails_over_before_first_token_only():
    a = StubProvider("a", errors=[err(502)])
    b = StubProvider("b", stream_words=("x", "y"))
    router = make_router(a, b)
    handle = await router.open_stream(router.registry.route("chat"), MSGS, PARAMS)
    assert handle.target.provider == "b" and handle.failover
    texts = [d.text async for d in handle.deltas() if d.text]
    assert texts == ["x", "y"]


async def test_stream_first_token_timeout_fails_over():
    a, b = StubProvider("a", hang=True), StubProvider("b")
    router = make_router(a, b, first_token_timeout=0.05)
    handle = await router.open_stream(router.registry.route("chat"), MSGS, PARAMS)
    assert handle.target.provider == "b"


async def test_mid_stream_failure_surfaces_to_caller():
    a, b = StubProvider("a", stream_words=("1", "2", "3"), stream_fail_at=2), StubProvider("b")
    router = make_router(a, b)
    handle = await router.open_stream(router.registry.route("chat"), MSGS, PARAMS)
    got = []
    with pytest.raises(ProviderError):
        async for d in handle.deltas():
            got.append(d.text)
    assert got == ["1", "2"] and b.calls == 0  # no silent switch after tokens were sent
