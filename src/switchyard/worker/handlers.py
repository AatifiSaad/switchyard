"""Job item handlers. Each one is safe to run more than once for the same item.

* ingest:    chunk -> embed (only changed chunks) -> upsert into the RAG index
* summarize: one chat call with an idempotency key
* extract:   chat call that must return JSON; invalid output gets one repair round-trip
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass

import asyncpg

from ..chunking import chunk_text, content_hash
from ..config import Settings
from ..gateway_client import GatewayClient, content_of


class PermanentItemError(Exception):
    """The item can't succeed by retrying (bad input, model keeps returning garbage)."""


@dataclass
class ItemContext:
    item_id: str
    job_id: str
    tenant_id: str
    type: str
    input: dict
    params: dict
    generation: int

    def idem_key(self, step: str) -> str:
        # Stable across redeliveries of the same item (so a crash never double-bills), but
        # different after a dead-letter replay (generation bump), which deserves a fresh answer.
        return f"item:{self.item_id}:g{self.generation}:{step}"

    @property
    def cache_mode(self) -> str:
        # Exact-only caching for templated prompts (semantic matching would confuse documents).
        # A replayed item bypasses the cache entirely: the cached answer may be the bad one
        # that made the item fail in the first place.
        return "exact" if self.generation == 0 else "off"


_FENCE = re.compile(r"^```[a-zA-Z]*\s*|\s*```$", re.MULTILINE)


def parse_json_object(text: str, fields: list[str]) -> tuple[dict | None, str | None]:
    """Pull a JSON object with exactly `fields` out of model output. Returns (data, error)."""
    s = text.strip()
    if s.startswith("```"):
        s = _FENCE.sub("", s).strip()
    start, end = s.find("{"), s.rfind("}")
    if start == -1 or end <= start:
        return None, "no JSON object found"
    try:
        obj = json.loads(s[start : end + 1])
    except json.JSONDecodeError as exc:
        return None, f"invalid JSON ({exc.msg})"
    if not isinstance(obj, dict):
        return None, "top-level value is not an object"
    missing = [f for f in fields if f not in obj]
    if missing:
        return None, f"missing keys {missing}"
    return {f: obj[f] for f in fields}, None


class Handlers:
    def __init__(self, pool: asyncpg.Pool, gateway: GatewayClient, settings: Settings):
        self.pool = pool
        self.gateway = gateway
        self.s = settings

    async def run(self, ctx: ItemContext) -> dict:
        if ctx.type == "ingest":
            return await self.ingest(ctx)
        if ctx.type == "summarize":
            return await self.summarize(ctx)
        if ctx.type == "extract":
            return await self.extract(ctx)
        raise PermanentItemError(f"unknown job type {ctx.type!r}")

    async def ingest(self, ctx: ItemContext) -> dict:
        doc_id = ctx.input["doc_id"]
        chunks = chunk_text(ctx.input["text"], max_chars=int(ctx.params.get("chunk_chars", 800)))
        hashes = [content_hash(c) for c in chunks]
        existing = {
            r["chunk_index"]: r["content_hash"]
            for r in await self.pool.fetch(
                "SELECT chunk_index, content_hash FROM chunks WHERE tenant_id = $1 AND doc_id = $2",
                ctx.tenant_id, doc_id,
            )
        }
        # Re-ingesting a document only pays for chunks whose text actually changed.
        changed = [i for i, h in enumerate(hashes) if existing.get(i) != h]
        vectors: dict[int, list[float]] = {}
        for start in range(0, len(changed), 64):
            batch = changed[start : start + 64]
            embedded = await self.gateway.embed(ctx.tenant_id, [chunks[i] for i in batch], model=self.s.embed_model)
            vectors.update(zip(batch, embedded, strict=True))
        metadata = ctx.input.get("metadata") or {}
        async with self.pool.acquire() as conn, conn.transaction():
            if changed:
                await conn.executemany(
                    """
                    INSERT INTO chunks (tenant_id, doc_id, chunk_index, content, content_hash, metadata, embedding)
                    VALUES ($1, $2, $3, $4, $5, $6, $7)
                    ON CONFLICT (tenant_id, doc_id, chunk_index) DO UPDATE
                    SET content = EXCLUDED.content, content_hash = EXCLUDED.content_hash,
                        metadata = EXCLUDED.metadata, embedding = EXCLUDED.embedding
                    """,
                    [(ctx.tenant_id, doc_id, i, chunks[i], hashes[i], metadata, vectors[i]) for i in changed],
                )
            await conn.execute(
                "DELETE FROM chunks WHERE tenant_id = $1 AND doc_id = $2 AND chunk_index >= $3",
                ctx.tenant_id, doc_id, len(chunks),
            )
        return {"doc_id": doc_id, "chunks": len(chunks), "embedded": len(changed), "reused": len(chunks) - len(changed)}

    async def summarize(self, ctx: ItemContext) -> dict:
        n = int(ctx.params.get("max_sentences", 2))
        resp = await self.gateway.chat(
            ctx.tenant_id,
            [
                {"role": "system", "content": "You write short, faithful summaries."},
                {"role": "user", "content": f"Summarize the following text in at most {n} sentences.\n\n"
                                            f"Text:\n{ctx.input['text']}"},
            ],
            model=ctx.params.get("model") or self.s.chat_model,
            temperature=0,
            max_tokens=256,
            idempotency_key=ctx.idem_key("summarize"),
            cache=ctx.cache_mode,
        )
        meta = resp.get("switchyard") or {}
        return {"summary": content_of(resp), "provider": meta.get("provider"), "cache": meta.get("cache")}

    async def extract(self, ctx: ItemContext) -> dict:
        fields: list[str] = ctx.params["fields"]
        model = ctx.params.get("model") or self.s.chat_model
        messages = [
            {"role": "system", "content": "You extract structured data. Return only a JSON object, no prose."},
            {"role": "user", "content": (
                f"Extract these fields from the text. Fields: {', '.join(fields)}\n"
                "Use null for fields that are not present. Return only a JSON object with exactly these keys.\n\n"
                f"Text:\n{ctx.input['text']}"
            )},
        ]
        resp = await self.gateway.chat(ctx.tenant_id, messages, model=model, temperature=0, max_tokens=512,
                                       idempotency_key=ctx.idem_key("extract-1"), cache=ctx.cache_mode)
        first = content_of(resp)
        data, error = parse_json_object(first, fields)
        repaired = False
        if error:
            # One repair round-trip: show the model its own output and the exact problem.
            messages += [
                {"role": "assistant", "content": first},
                {"role": "user", "content": f"That was not valid: {error}. Return only a valid JSON object "
                                            f"with exactly these keys: {', '.join(fields)}."},
            ]
            resp = await self.gateway.chat(ctx.tenant_id, messages, model=model, temperature=0, max_tokens=512,
                                           idempotency_key=ctx.idem_key("extract-2"), cache=ctx.cache_mode)
            data, error = parse_json_object(content_of(resp), fields)
            repaired = True
            if error:
                raise PermanentItemError(f"model returned invalid JSON twice: {error}")
        return {"data": data, "repaired": repaired}
