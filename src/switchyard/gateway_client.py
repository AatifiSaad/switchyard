"""Client used by the API and workers to call the gateway on a tenant's behalf.

Gateway errors are mapped onto three classes so callers can choose a retry strategy:
  GatewayOverloaded -> slow down (429 / 503): back off and shrink concurrency (AIMD)
  GatewayTransient  -> retry with backoff (5xx, timeouts, connection errors, 409 in-progress)
  GatewayPermanent  -> don't retry (400, 401, 402 budget exceeded, 404, 422)
"""

from __future__ import annotations

import httpx

from .gateway.providers.base import parse_retry_after


class GatewayError(Exception):
    def __init__(self, status: int | None, code: str, message: str, retry_after: float | None = None):
        super().__init__(f"{status} {code}: {message}")
        self.status = status
        self.code = code
        self.message = message
        self.retry_after = retry_after


class GatewayOverloaded(GatewayError):
    pass


class GatewayTransient(GatewayError):
    pass


class GatewayPermanent(GatewayError):
    pass


class GatewayClient:
    def __init__(self, base_url: str, internal_token: str, timeout_s: float = 90.0,
                 client: httpx.AsyncClient | None = None):
        self._token = internal_token
        self._client = client or httpx.AsyncClient(
            base_url=base_url.rstrip("/"),
            timeout=httpx.Timeout(timeout_s, connect=5.0),
            limits=httpx.Limits(max_connections=200, max_keepalive_connections=100),
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    def _headers(self, tenant_id: str, idempotency_key: str | None, cache: str | None = None) -> dict[str, str]:
        headers = {"authorization": f"Bearer {self._token}", "x-switchyard-tenant": tenant_id}
        if idempotency_key:
            headers["idempotency-key"] = idempotency_key
        if cache:
            headers["x-switchyard-cache"] = cache
        return headers

    async def _post(self, path: str, tenant_id: str, body: dict, idempotency_key: str | None = None,
                    cache: str | None = None) -> dict:
        try:
            resp = await self._client.post(path, json=body, headers=self._headers(tenant_id, idempotency_key, cache))
        except httpx.TimeoutException as exc:
            raise GatewayTransient(None, "timeout", repr(exc)) from exc
        except httpx.HTTPError as exc:
            raise GatewayTransient(None, "connection_error", repr(exc)) from exc
        if resp.status_code < 400:
            return resp.json()
        try:
            err = resp.json().get("error", {})
        except ValueError:
            err = {}
        code = err.get("code") or "error"
        message = err.get("message") or resp.text[:200]
        retry_after = parse_retry_after(resp.headers.get("retry-after"))
        status = resp.status_code
        if status in (429, 503):
            raise GatewayOverloaded(status, code, message, retry_after)
        if status == 409 or status >= 500:
            raise GatewayTransient(status, code, message, retry_after)
        raise GatewayPermanent(status, code, message, retry_after)

    async def chat(
        self,
        tenant_id: str,
        messages: list[dict],
        *,
        model: str,
        temperature: float | None = 0,
        max_tokens: int | None = None,
        idempotency_key: str | None = None,
        cache: str | None = None,
    ) -> dict:
        """cache: None (exact + semantic), "exact" (byte-identical only) or "off"."""
        body: dict = {"model": model, "messages": messages}
        if temperature is not None:
            body["temperature"] = temperature
        if max_tokens is not None:
            body["max_tokens"] = max_tokens
        return await self._post("/v1/chat/completions", tenant_id, body, idempotency_key, cache)

    async def embed(self, tenant_id: str, inputs: list[str], *, model: str) -> list[list[float]]:
        data = await self._post("/v1/embeddings", tenant_id, {"model": model, "input": inputs})
        return [d["embedding"] for d in sorted(data["data"], key=lambda d: d["index"])]


def content_of(response: dict) -> str:
    return response["choices"][0]["message"]["content"] or ""
