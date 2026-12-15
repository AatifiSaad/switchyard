"""Postgres access: connection pool, migrations, demo seed data."""

from __future__ import annotations

import hashlib
import json
import secrets
from pathlib import Path

import asyncpg
from pgvector.asyncpg import register_vector

from .log import get_logger

log = get_logger(__name__)

MIGRATIONS_DIR = Path(__file__).parent / "migrations"
_MIGRATION_LOCK = 724_001  # advisory lock id: serializes migrators starting at the same time


async def _init_connection(conn: asyncpg.Connection) -> None:
    await register_vector(conn)
    for typ in ("json", "jsonb"):
        await conn.set_type_codec(typ, encoder=json.dumps, decoder=json.loads, schema="pg_catalog")


async def create_pool(dsn: str, *, min_size: int = 1, max_size: int = 10) -> asyncpg.Pool:
    return await asyncpg.create_pool(
        dsn, min_size=min_size, max_size=max_size, init=_init_connection, command_timeout=30
    )


async def migrate(dsn: str, embed_dim: int) -> list[str]:
    """Apply pending SQL migrations in order. Safe to run from several processes at once."""
    conn = await asyncpg.connect(dsn)
    applied_now: list[str] = []
    try:
        await conn.execute("SELECT pg_advisory_lock($1)", _MIGRATION_LOCK)
        await conn.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations ("
            " version text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())"
        )
        applied = {r["version"] for r in await conn.fetch("SELECT version FROM schema_migrations")}
        for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
            if path.stem in applied:
                continue
            sql = path.read_text().replace("{{EMBED_DIM}}", str(int(embed_dim)))
            async with conn.transaction():
                await conn.execute(sql)
                await conn.execute("INSERT INTO schema_migrations (version) VALUES ($1)", path.stem)
            applied_now.append(path.stem)
            log.info("migration applied", extra={"fields": {"version": path.stem}})
    finally:
        await conn.execute("SELECT pg_advisory_unlock($1)", _MIGRATION_LOCK)
        await conn.close()
    return applied_now


async def check_embed_dim(pool: asyncpg.Pool, expected: int) -> None:
    """Fail fast if SY_EMBED_DIM no longer matches the vector column the DB was migrated with."""
    actual = await pool.fetchval(
        "SELECT atttypmod FROM pg_attribute WHERE attrelid = 'chunks'::regclass AND attname = 'embedding'"
    )
    if actual is not None and int(actual) != int(expected):
        raise RuntimeError(
            f"SY_EMBED_DIM={expected} but the database was migrated with vector({actual}). "
            "Use the same dimension, or re-create the database (see docs/design.md, 'Embeddings')."
        )


def hash_api_key(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


# Demo tenants with fixed keys so the README, tests and evals work out of the box.
# Never use these keys outside local development.
DEMO_TENANTS = [
    # id, name, api key, tokens/min, burst, monthly budget USD
    ("acme", "Acme (demo)", "sk-acme-demo", 120_000, 240_000, 50),
    ("evals", "Eval runner", "sk-evals-demo", 2_000_000, 4_000_000, 1_000),
    ("chaos", "Chaos test", "sk-chaos-demo", 40_000, 40_000, 1_000),
    ("tiny", "Tiny rate limit", "sk-tiny-demo", 600, 600, 50),
    ("broke", "Zero budget", "sk-broke-demo", 120_000, 240_000, 0),
]


async def seed_demo_tenants(dsn: str) -> None:
    conn = await asyncpg.connect(dsn)
    try:
        for tid, name, key, tpm, burst, budget in DEMO_TENANTS:
            await conn.execute(
                "INSERT INTO tenants (id, name, api_key_hash, tokens_per_minute, burst_tokens, monthly_budget_usd)"
                " VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (id) DO NOTHING",
                tid, name, hash_api_key(key), tpm, burst, budget,
            )
    finally:
        await conn.close()


async def create_tenant(dsn: str, tenant_id: str, name: str, tpm: int, budget: float) -> str:
    """Create a tenant with a random API key. The key is returned once and never stored."""
    key = "sk-" + secrets.token_urlsafe(32)
    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute(
            "INSERT INTO tenants (id, name, api_key_hash, tokens_per_minute, burst_tokens, monthly_budget_usd)"
            " VALUES ($1, $2, $3, $4, $5, $6)",
            tenant_id, name, hash_api_key(key), tpm, tpm * 2, budget,
        )
    finally:
        await conn.close()
    return key
