"""Adapter for OpenAI-compatible APIs: OpenAI itself, Ollama, vLLM, and our fake provider."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator

import httpx

from ...tokens import estimate_prompt_tokens, estimate_text_tokens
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


class OpenAICompatProvider(Provider):
    def __init__(
        self,
        name: str,
        base_url: str,
        api_key: str | None = None,
        timeout_s: float = 30.0,
        client: httpx.AsyncClient | None = None,
    ):
        self.name = name
        headers = {"content-type": "application/json"}
        if api_key:
            headers["authorization"] = f"Bearer {api_key}"
        self._client = client or httpx.AsyncClient(
            base_url=base_url.rstrip("/"),
            headers=headers,
            timeout=httpx.Timeout(timeout_s, connect=5.0),
            limits=httpx.Limits(max_connections=200, max_keepalive_connections=50),
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    # --- helpers -----------------------------------------------------------------------------
    def _error(self, resp: httpx.Response) -> ProviderError:
        try:
            detail = resp.json().get("error", {})
            message = detail.get("message") if isinstance(detail, dict) else str(detail)
        except ValueError:
            message = resp.text[:300]
        return ProviderError(
            provider=self.name,
            message=message or resp.reason_phrase,
            retryable=is_retryable_status(resp.status_code),
            status=resp.status_code,
            retry_after=parse_retry_after(resp.headers.get("retry-after")),
        )

    def _transport_error(self, exc: Exception) -> ProviderError:
        kind = "timeout" if isinstance(exc, httpx.TimeoutException) else "transport error"
        return ProviderError(provider=self.name, message=f"{kind}: {exc!r}", retryable=True)

    @staticmethod
    def _body(model: str, messages: list[ChatMessage], params: ChatParams) -> dict:
        body: dict = {
            "model": model,
            "messages": [{"role": m.role, "content": m.content} for m in messages],
            "max_tokens": params.max_tokens,
        }
        if params.temperature is not None:
            body["temperature"] = params.temperature
        if params.top_p is not None:
            body["top_p"] = params.top_p
        if params.stop:
            body["stop"] = params.stop
        return body

    # --- API ---------------------------------------------------------------------------------
    async def chat(self, model: str, messages: list[ChatMessage], params: ChatParams) -> ChatResult:
        try:
            resp = await self._client.post("/chat/completions", json=self._body(model, messages, params))
        except httpx.HTTPError as exc:
            raise self._transport_error(exc) from exc
        if resp.status_code >= 400:
            raise self._error(resp)
        data = resp.json()
        choice = data["choices"][0]
        content = (choice.get("message") or {}).get("content") or ""
        usage = data.get("usage") or {}
        return ChatResult(
            content=content,
            finish_reason=choice.get("finish_reason") or "stop",
            prompt_tokens=int(usage.get("prompt_tokens") or estimate_prompt_tokens(messages)),
            completion_tokens=int(usage.get("completion_tokens") or estimate_text_tokens(content)),
            model=data.get("model") or model,
        )

    async def stream_chat(
        self, model: str, messages: list[ChatMessage], params: ChatParams
    ) -> AsyncIterator[StreamDelta]:
        body = self._body(model, messages, params)
        body["stream"] = True
        body["stream_options"] = {"include_usage": True}
        try:
            async with self._client.stream("POST", "/chat/completions", json=body) as resp:
                if resp.status_code >= 400:
                    await resp.aread()
                    raise self._error(resp)
                async for line in resp.aiter_lines():
                    if not line.startswith("data:"):
                        continue
                    data = line[5:].strip()
                    if data == "[DONE]":
                        return
                    chunk = json.loads(data)
                    if chunk.get("error"):
                        raise ProviderError(self.name, str(chunk["error"]), retryable=True)
                    for choice in chunk.get("choices") or []:
                        delta = choice.get("delta") or {}
                        text = delta.get("content") or ""
                        finish = choice.get("finish_reason")
                        if text or finish:
                            yield StreamDelta(text=text, finish_reason=finish)
                    usage = chunk.get("usage")
                    if usage:
                        yield StreamDelta(
                            prompt_tokens=usage.get("prompt_tokens"),
                            completion_tokens=usage.get("completion_tokens"),
                        )
        except httpx.HTTPError as exc:
            raise self._transport_error(exc) from exc

    async def embed(self, model: str, inputs: list[str], dimensions: int | None = None) -> EmbedResult:
        body: dict = {"model": model, "input": inputs}
        if dimensions:
            body["dimensions"] = dimensions
        try:
            resp = await self._client.post("/embeddings", json=body)
        except httpx.HTTPError as exc:
            raise self._transport_error(exc) from exc
        if resp.status_code >= 400:
            raise self._error(resp)
        data = resp.json()
        vectors = [d["embedding"] for d in sorted(data["data"], key=lambda d: d.get("index", 0))]
        usage = data.get("usage") or {}
        tokens = usage.get("prompt_tokens") or sum(estimate_text_tokens(t) for t in inputs)
        return EmbedResult(vectors=vectors, prompt_tokens=int(tokens), model=data.get("model") or model)
