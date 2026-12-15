"""Provider adapters against mocked HTTP (httpx.MockTransport): request shape and response parsing."""

import json

import httpx
import pytest

from switchyard.gateway.providers import (
    AnthropicProvider,
    ChatMessage,
    ChatParams,
    OpenAICompatProvider,
    ProviderError,
)
from switchyard.gateway.providers.anthropic import to_anthropic_payload
from switchyard.gateway.providers.base import parse_retry_after

MSGS = [ChatMessage("system", "be brief"), ChatMessage("user", "hi"), ChatMessage("user", "there")]
PARAMS = ChatParams(max_tokens=50, temperature=1.5, stop=["END"])


def sse(*events: dict) -> bytes:
    return "".join(f"data: {json.dumps(e)}\n\n" for e in events).encode() + b"data: [DONE]\n\n"


def openai(handler) -> OpenAICompatProvider:
    client = httpx.AsyncClient(base_url="http://test/v1", transport=httpx.MockTransport(handler))
    return OpenAICompatProvider("oai", "http://test/v1", client=client)


async def test_openai_chat_request_and_parse():
    seen = {}

    def handler(request: httpx.Request):
        seen.update(json.loads(request.content))
        return httpx.Response(200, json={
            "model": "m-2024", "choices": [{"message": {"content": "hello"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 7, "completion_tokens": 1},
        })

    res = await openai(handler).chat("m", MSGS, PARAMS)
    assert seen["model"] == "m" and seen["max_tokens"] == 50 and seen["stop"] == ["END"]
    assert res.content == "hello" and res.prompt_tokens == 7 and res.model == "m-2024"


@pytest.mark.parametrize(("status", "retryable"), [(429, True), (500, True), (503, True), (400, False), (401, False)])
async def test_openai_error_mapping(status, retryable):
    def handler(request):
        return httpx.Response(status, json={"error": {"message": "nope"}}, headers={"retry-after": "2"})

    with pytest.raises(ProviderError) as info:
        await openai(handler).chat("m", MSGS, PARAMS)
    assert info.value.retryable is retryable and info.value.status == status and info.value.retry_after == 2


async def test_openai_transport_errors_are_retryable():
    def handler(request):
        raise httpx.ConnectError("refused")

    with pytest.raises(ProviderError) as info:
        await openai(handler).chat("m", MSGS, PARAMS)
    assert info.value.retryable


async def test_openai_stream_parsing_with_usage_chunk():
    body = sse(
        {"choices": [{"delta": {"role": "assistant"}, "finish_reason": None}]},
        {"choices": [{"delta": {"content": "Hel"}, "finish_reason": None}]},
        {"choices": [{"delta": {"content": "lo"}, "finish_reason": "stop"}]},
        {"choices": [], "usage": {"prompt_tokens": 9, "completion_tokens": 2}},
    )

    def handler(request):
        assert json.loads(request.content)["stream_options"] == {"include_usage": True}
        return httpx.Response(200, content=body, headers={"content-type": "text/event-stream"})

    deltas = [d async for d in openai(handler).stream_chat("m", MSGS, PARAMS)]
    assert "".join(d.text for d in deltas) == "Hello"
    assert any(d.finish_reason == "stop" for d in deltas)
    assert deltas[-1].prompt_tokens == 9 and deltas[-1].completion_tokens == 2


async def test_openai_embeddings_sorted_by_index():
    def handler(request):
        assert json.loads(request.content)["dimensions"] == 3
        return httpx.Response(200, json={"data": [{"index": 1, "embedding": [0, 1, 0]},
                                                  {"index": 0, "embedding": [1, 0, 0]}],
                                         "usage": {"prompt_tokens": 4}})

    res = await openai(handler).embed("e", ["a", "b"], dimensions=3)
    assert res.vectors == [[1, 0, 0], [0, 1, 0]] and res.prompt_tokens == 4


def test_anthropic_payload_translation():
    body = to_anthropic_payload("claude-x", MSGS, PARAMS)
    assert body["system"] == "be brief"
    assert body["messages"] == [{"role": "user", "content": "hi\n\nthere"}]  # merged same-role turns
    assert body["temperature"] == 1.0  # clamped to Anthropic's 0..1 range
    assert body["stop_sequences"] == ["END"] and body["max_tokens"] == 50


def anthropic(handler) -> AnthropicProvider:
    client = httpx.AsyncClient(base_url="http://test", transport=httpx.MockTransport(handler))
    return AnthropicProvider("anth", "key", client=client)


async def test_anthropic_chat_parse():
    def handler(request):
        assert request.url.path == "/v1/messages"
        return httpx.Response(200, json={"model": "claude-x", "stop_reason": "max_tokens",
                                         "content": [{"type": "text", "text": "Hi!"}],
                                         "usage": {"input_tokens": 12, "output_tokens": 3}})

    res = await anthropic(handler).chat("claude-x", MSGS, PARAMS)
    assert (res.content, res.finish_reason, res.prompt_tokens, res.completion_tokens) == ("Hi!", "length", 12, 3)


async def test_anthropic_stream_parse():
    events = [
        ("message_start", {"type": "message_start", "message": {"usage": {"input_tokens": 11}}}),
        ("content_block_delta", {"type": "content_block_delta", "delta": {"type": "text_delta", "text": "Hel"}}),
        ("content_block_delta", {"type": "content_block_delta", "delta": {"type": "text_delta", "text": "lo"}}),
        ("message_delta", {"type": "message_delta", "delta": {"stop_reason": "end_turn"},
                           "usage": {"output_tokens": 2}}),
        ("message_stop", {"type": "message_stop"}),
    ]
    body = "".join(f"event: {name}\ndata: {json.dumps(data)}\n\n" for name, data in events).encode()

    def handler(request):
        return httpx.Response(200, content=body, headers={"content-type": "text/event-stream"})

    deltas = [d async for d in anthropic(handler).stream_chat("claude-x", MSGS, PARAMS)]
    assert "".join(d.text for d in deltas) == "Hello"
    assert deltas[-1].finish_reason == "stop" and deltas[-1].prompt_tokens == 11 and deltas[-1].completion_tokens == 2


async def test_anthropic_overloaded_is_retryable_and_no_embeddings():
    def handler(request):
        return httpx.Response(529, json={"error": {"type": "overloaded_error", "message": "busy"}})

    with pytest.raises(ProviderError) as info:
        await anthropic(handler).chat("claude-x", MSGS, PARAMS)
    assert info.value.retryable
    with pytest.raises(ProviderError) as info:
        await anthropic(handler).embed("x", ["a"])
    assert not info.value.retryable


def test_parse_retry_after():
    assert parse_retry_after("3") == 3.0
    assert parse_retry_after(None) is None
    assert parse_retry_after("garbage") is None
    assert parse_retry_after("Wed, 21 Oct 2015 07:28:00 GMT") == 0.0  # a date in the past
