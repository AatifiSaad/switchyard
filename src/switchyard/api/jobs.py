"""Job creation through the transactional outbox, and dead-letter replay."""

from __future__ import annotations

import hashlib
import json
import re
import uuid
from typing import Any, Literal

import asyncpg
from pydantic import BaseModel, Field, model_validator

from ..config import Settings
from ..errors import ApiError
from ..telemetry import inject_trace_headers

MAX_ITEMS = 10_000
MAX_TEXT_CHARS = 200_000
_FIELD_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_ ]{0,63}$")


class JobCreate(BaseModel):
    type: Literal["ingest", "summarize", "extract"]
    items: list[dict[str, Any]] = Field(min_length=1, max_length=MAX_ITEMS)
    params: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _validate(self) -> JobCreate:
        for i, item in enumerate(self.items):
            text = item.get("text")
            if not isinstance(text, str) or not text.strip():
                raise ValueError(f"items[{i}].text must be a non-empty string")
            if len(text) > MAX_TEXT_CHARS:
                raise ValueError(f"items[{i}].text is longer than {MAX_TEXT_CHARS} characters")
            if self.type == "ingest":
                doc_id = item.get("doc_id")
                if not isinstance(doc_id, str) or not doc_id or len(doc_id) > 200:
                    raise ValueError(f"items[{i}].doc_id must be a string of 1-200 characters")
        if self.type == "extract":
            fields = self.params.get("fields")
            if not isinstance(fields, list) or not 1 <= len(fields) <= 30:
                raise ValueError("params.fields must list 1-30 field names for extract jobs")
            for f in fields:
                if not isinstance(f, str) or not _FIELD_NAME.match(f):
                    raise ValueError(f"invalid field name {f!r}")
        if self.type == "summarize":
            n = self.params.get("max_sentences", 2)
            if not isinstance(n, int) or not 1 <= n <= 10:
                raise ValueError("params.max_sentences must be an integer between 1 and 10")
        return self

    def fingerprint(self) -> str:
        canonical = json.dumps({"type": self.type, "items": self.items, "params": self.params},
                               sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canonical.encode()).hexdigest()


JOB_COLUMNS = ("id, type, status, params, total_items, succeeded_items, failed_items, created_at, "
               "updated_at, completed_at")


def job_view(row: asyncpg.Record) -> dict:
    done = row["succeeded_items"] + row["failed_items"]
    return {
        "id": str(row["id"]),
        "type": row["type"],
        "status": row["status"],
        "params": row["params"],
        "total_items": row["total_items"],
        "succeeded_items": row["succeeded_items"],
        "failed_items": row["failed_items"],
        "progress": round(done / row["total_items"], 4),
        "created_at": row["created_at"].isoformat(),
        "completed_at": row["completed_at"].isoformat() if row["completed_at"] else None,
    }


async def create_job(pool: asyncpg.Pool, settings: Settings, tenant_id: str, body: JobCreate,
                     idempotency_key: str | None) -> tuple[dict, bool]:
    """Insert the job, its items and one outbox row per item in ONE transaction.

    Either all of it commits or none of it does, so we can never have a job that exists but is
    never processed (or messages for a job that doesn't exist). The relay publishes the outbox
    rows afterwards. Returns (job, created); created is False for an idempotent replay.
    """
    fingerprint = body.fingerprint()
    async with pool.acquire() as conn:
        if idempotency_key:
            existing = await _existing(conn, tenant_id, idempotency_key, fingerprint)
            if existing:
                return existing, False
        job_id = uuid.uuid4()
        try:
            async with conn.transaction():
                row = await conn.fetchrow(
                    f"""
                    INSERT INTO jobs (id, tenant_id, idempotency_key, request_hash, type, params, total_items)
                    VALUES ($1, $2, $3, $4, $5, $6, $7)
                    RETURNING {JOB_COLUMNS}
                    """,
                    job_id, tenant_id, idempotency_key, fingerprint, body.type, body.params, len(body.items),
                )
                await conn.execute(
                    """
                    WITH items AS (
                        INSERT INTO job_items (id, job_id, seq, input)
                        SELECT gen_random_uuid(), $1, (e.ord - 1)::int, e.value
                        FROM jsonb_array_elements($2::jsonb) WITH ORDINALITY AS e(value, ord)
                        RETURNING id
                    )
                    INSERT INTO outbox (topic, key, payload, headers)
                    SELECT $3, items.id::text,
                           jsonb_build_object('item_id', items.id, 'job_id', $1::uuid, 'tenant_id', $4::text,
                                              'type', $5::text),
                           $6::jsonb
                    FROM items
                    """,
                    job_id, body.items, settings.topic_job_items, tenant_id, body.type, inject_trace_headers(),
                )
        except asyncpg.UniqueViolationError:
            # Two requests with the same Idempotency-Key raced; the other one won.
            existing = await _existing(conn, tenant_id, idempotency_key, fingerprint)
            if existing:
                return existing, False
            raise
    return job_view(row), True


async def _existing(conn: asyncpg.Connection, tenant_id: str, key: str | None, fingerprint: str) -> dict | None:
    row = await conn.fetchrow(
        f"SELECT {JOB_COLUMNS}, request_hash FROM jobs WHERE tenant_id = $1 AND idempotency_key = $2",
        tenant_id, key,
    )
    if row is None:
        return None
    if row["request_hash"] != fingerprint:
        raise ApiError(422, "idempotency_key_reused", "This Idempotency-Key was already used with a different body.")
    return job_view(row)


async def replay_dead_letter(pool: asyncpg.Pool, settings: Settings, tenant_id: str, dead_letter_id: int) -> dict:
    async with pool.acquire() as conn, conn.transaction():
        dl = await conn.fetchrow(
            "SELECT id, kind, ref_id, payload, replayed_at FROM dead_letters WHERE id = $1 AND tenant_id = $2 FOR UPDATE",
            dead_letter_id, tenant_id,
        )
        if dl is None:
            raise ApiError(404, "not_found", "No such dead letter.")
        if dl["replayed_at"] is not None:
            raise ApiError(409, "already_replayed", "This dead letter was already replayed.")

        if dl["kind"] == "job_item":
            item = await conn.fetchrow(
                """
                UPDATE job_items SET status = 'pending', attempts = 0, generation = generation + 1,
                       error = NULL, output = NULL, updated_at = now()
                WHERE id = $1::uuid AND status = 'failed'
                RETURNING job_id
                """,
                dl["ref_id"],
            )
            if item is None:
                raise ApiError(409, "not_failed", "The item is no longer in the failed state.")
            job = await conn.fetchrow(
                """
                UPDATE jobs SET failed_items = failed_items - 1, status = 'running', completed_at = NULL,
                       updated_at = now()
                WHERE id = $1 RETURNING type
                """,
                item["job_id"],
            )
            await conn.execute(
                "INSERT INTO outbox (topic, key, payload, headers) VALUES ($1, $2, $3, $4)",
                settings.topic_job_items, dl["ref_id"],
                {"item_id": dl["ref_id"], "job_id": str(item["job_id"]), "tenant_id": tenant_id, "type": job["type"]},
                inject_trace_headers(),
            )
        elif dl["kind"] == "webhook":
            updated = await conn.execute(
                """
                UPDATE webhook_deliveries SET status = 'pending', attempts = 0, next_attempt_at = now(),
                       last_error = NULL
                WHERE id = $1::uuid AND status = 'dead'
                """,
                dl["ref_id"],
            )
            if updated.endswith(" 0"):
                raise ApiError(409, "not_dead", "The delivery is no longer dead.")
        else:  # a parked bus message: publish it again
            p = dl["payload"]
            await conn.execute(
                "INSERT INTO outbox (topic, key, payload, headers) VALUES ($1, $2, $3, $4)",
                p["topic"], p.get("key") or "", p["value"], p.get("headers") or {},
            )
        await conn.execute("UPDATE dead_letters SET replayed_at = now() WHERE id = $1", dead_letter_id)
    return {"id": dead_letter_id, "kind": dl["kind"], "ref_id": dl["ref_id"], "replayed": True}
