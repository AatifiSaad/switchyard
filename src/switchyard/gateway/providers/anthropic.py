"""Adapter for Anthropic's Messages API (https://docs.anthropic.com/en/api/messages)."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator

import httpx

from .base import (
    ChatMessage,
    ChatParams,
    ChatResult,
    EmbedResult,
    Provider,
    ProviderError,
    StreamDelta,
    is_retryable_status,
    parse_retry_after,
)

STOP_REASONS = {"end_turn": "stop", "stop_sequence": "stop", "max_tokens": "length", "tool_use": "tool_calls"}
RETRYABLE_ERROR_TYPES = {"overloaded_error", "api_error", "rate_limit_error"}


def to_anthropic_payload(model: str, messages: list[ChatMessage], params: ChatParams) -> dict:
    """OpenAI-style messages -> Anthropic request.

    System messages move to the top-level `system` field. Consecutive messages with the same role
    are merged because the Messages API expects user/assistant turns to alternate.
    """
    system = "\n\n".join(m.content for m in messages if m.role == "system")
    turns: list[dict] = []
    for m in messages:
        if m.role not in ("user", "assistant"):
            continue
        if turns and turns[-1]["role"] == m.role:
            turns[-1]["content"] += "\n\n" + m.content
        else:
            turns.append({"role": m.role, "content": m.content})
    body: dict = {"model": model, "max_tokens": params.max_tokens, "messages": turns}
    if system:
        body["system"] = system
    if params.temperature is not None:
        body["temperature"] = min(1.0, params.temperature)  # Anthropic's range is 0..1
    if params.stop:
        body["stop_sequences"] = params.stop
    return body


class AnthropicProvider(Provider):
    def __init__(
        self,
        name: str,
        api_key: str,
        base_url: str = "https://api.anthropic.com",
        api_version: str = "2023-06-01",
        timeout_s: float = 60.0,
        client: httpx.AsyncClient | None = None,
    ):
        self.name = name
        self._client = client or httpx.AsyncClient(
            base_url=base_url.rstrip("/"),
            headers={"x-api-key": api_key, "anthropic-version": api_version, "content-type": "application/json"},
            timeout=httpx.Timeout(timeout_s, connect=5.0),
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    def _error(self, resp: httpx.Response) -> ProviderError:
        try:
            err = resp.json().get("error", {})
            message = err.get("message") or resp.reason_phrase
        except ValueError:
            message = resp.text[:300]
        return ProviderError(
            provider=self.name,
            message=message,
            retryable=is_retryable_status(resp.status_code),
            status=resp.status_code,
            retry_after=parse_retry_after(resp.headers.get("retry-after")),
        )

    def _transport_error(self, exc: Exception) -> ProviderError:
        kind = "timeout" if isinstance(exc, httpx.TimeoutException) else "transport error"
        return ProviderError(provider=self.name, message=f"{kind}: {exc!r}", retryable=True)

    async def chat(self, model: str, messages: list[ChatMessage], params: ChatParams) -> ChatResult:
        try:
            resp = await self._client.post("/v1/messages", json=to_anthropic_payload(model, messages, params))
        except httpx.HTTPError as exc:
            raise self._transport_error(exc) from exc
        if resp.status_code >= 400:
            raise self._error(resp)
        data = resp.json()
        text = "".join(block.get("text", "") for block in data.get("content", []) if block.get("type") == "text")
        usage = data.get("usage") or {}
        return ChatResult(
            content=text,
            finish_reason=STOP_REASONS.get(data.get("stop_reason") or "", "stop"),
            prompt_tokens=int(usage.get("input_tokens", 0)),
            completion_tokens=int(usage.get("output_tokens", 0)),
            model=data.get("model") or model,
        )

    async def stream_chat(
        self, model: str, messages: list[ChatMessage], params: ChatParams
    ) -> AsyncIterator[StreamDelta]:
        body = to_anthropic_payload(model, messages, params)
        body["stream"] = True
        prompt_tokens: int | None = None
        completion_tokens: int | None = None
        finish: str | None = None
        try:
            async with self._client.stream("POST", "/v1/messages", json=body) as resp:
                if resp.status_code >= 400:
                    await resp.aread()
                    raise self._error(resp)
                async for line in resp.aiter_lines():
                    if not line.startswith("data:"):
                        continue
                    event = json.loads(line[5:])
                    kind = event.get("type")
                    if kind == "message_start":
                        prompt_tokens = (event.get("message", {}).get("usage") or {}).get("input_tokens")
                    elif kind == "content_block_delta":
                        delta = event.get("delta") or {}
                        if delta.get("type") == "text_delta" and delta.get("text"):
                            yield StreamDelta(text=delta["text"])
                    elif kind == "message_delta":
                        completion_tokens = (event.get("usage") or {}).get("output_tokens", completion_tokens)
                        reason = (event.get("delta") or {}).get("stop_reason")
                        if reason:
                            finish = STOP_REASONS.get(reason, "stop")
                    elif kind == "error":
                        err = event.get("error") or {}
                        raise ProviderError(
                            self.name, err.get("message", "stream error"),
                            retryable=err.get("type") in RETRYABLE_ERROR_TYPES,
                        )
                    elif kind == "message_stop":
                        break
        except httpx.HTTPError as exc:
            raise self._transport_error(exc) from exc
        yield StreamDelta(finish_reason=finish or "stop", prompt_tokens=prompt_tokens,
                          completion_tokens=completion_tokens)

    async def embed(self, model: str, inputs: list[str], dimensions: int | None = None) -> EmbedResult:
        raise ProviderError(self.name, "Anthropic does not offer an embeddings API", retryable=False, status=400)
