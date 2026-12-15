"""Tenant authentication shared by the gateway and the API.

Two ways in:
  * `Authorization: Bearer <tenant API key>` from customers.
  * `Authorization: Bearer <SY_INTERNAL_TOKEN>` plus `X-Switchyard-Tenant: <id>` from our own
    services (API, workers). They act on a tenant's behalf without ever holding its API key.
"""

from __future__ import annotations

import hmac
import time
from dataclasses import dataclass

import asyncpg
from fastapi import Request

from .db import hash_api_key
from .errors import ApiError


@dataclass(frozen=True)
class Tenant:
    id: str
    name: str
    tokens_per_minute: int
    burst_tokens: int
    monthly_budget_usd: float


class TenantStore:
    """Looks tenants up in Postgres with a short in-memory cache (limits changes apply within ttl)."""

    def __init__(self, pool: asyncpg.Pool, ttl_s: float = 30.0):
        self._pool = pool
        self._ttl = ttl_s
        self._by_hash: dict[str, tuple[float, Tenant | None]] = {}
        self._by_id: dict[str, tuple[float, Tenant | None]] = {}

    async def _load(self, where: str, value: str) -> Tenant | None:
        row = await self._pool.fetchrow(
            "SELECT id, name, tokens_per_minute, burst_tokens, monthly_budget_usd FROM tenants WHERE "
            + where,
            value,
        )
        if row is None:
            return None
        return Tenant(
            id=row["id"],
            name=row["name"],
            tokens_per_minute=row["tokens_per_minute"],
            burst_tokens=row["burst_tokens"],
            monthly_budget_usd=float(row["monthly_budget_usd"]),
        )

    async def by_api_key(self, key: str) -> Tenant | None:
        h = hash_api_key(key)
        hit = self._by_hash.get(h)
        if hit and hit[0] > time.monotonic():
            return hit[1]
        tenant = await self._load("api_key_hash = $1", h)
        self._by_hash[h] = (time.monotonic() + self._ttl, tenant)
        return tenant

    async def by_id(self, tenant_id: str) -> Tenant | None:
        hit = self._by_id.get(tenant_id)
        if hit and hit[0] > time.monotonic():
            return hit[1]
        tenant = await self._load("id = $1", tenant_id)
        self._by_id[tenant_id] = (time.monotonic() + self._ttl, tenant)
        return tenant


async def authenticate(request: Request, store: TenantStore, internal_token: str) -> Tenant:
    scheme, _, token = request.headers.get("authorization", "").partition(" ")
    if scheme.lower() != "bearer" or not token:
        raise ApiError(401, "missing_api_key", "Send your API key as 'Authorization: Bearer <key>'.")
    if hmac.compare_digest(token.encode(), internal_token.encode()):
        tenant_id = request.headers.get("x-switchyard-tenant")
        if not tenant_id:
            raise ApiError(400, "missing_tenant", "Internal calls must set X-Switchyard-Tenant.")
        tenant = await store.by_id(tenant_id)
    else:
        tenant = await store.by_api_key(token)
    if tenant is None:
        raise ApiError(401, "invalid_api_key", "Unknown API key or tenant.")
    return tenant
