"""Retrieval-augmented generation: prompt format, retrieval, citation parsing."""

from __future__ import annotations

import re
from collections.abc import Sequence

import asyncpg

ABSTAIN = "I don't know based on the provided documents."

SYSTEM_PROMPT = (
    "You answer questions using only the numbered sources provided. "
    "Cite the sources you used inline, like [1] or [2]. "
    f"If the sources do not contain the answer, reply exactly: {ABSTAIN}"
)

_CITATION = re.compile(r"\[(\d{1,3})\]")


def build_messages(question: str, sources: Sequence[dict]) -> list[dict]:
    blocks = [f"[{i}] (doc: {s['doc_id']})\n{s['content']}" for i, s in enumerate(sources, start=1)]
    user = "Sources:\n\n" + "\n\n".join(blocks) + f"\n\nQuestion: {question}"
    return [{"role": "system", "content": SYSTEM_PROMPT}, {"role": "user", "content": user}]


def parse_citations(answer: str, n_sources: int) -> list[int]:
    """Source numbers cited in the answer, ignoring any that don't exist (hallucinated citations)."""
    return sorted({int(m) for m in _CITATION.findall(answer) if 1 <= int(m) <= n_sources})


def is_abstention(answer: str) -> bool:
    return answer.strip().lower().startswith("i don't know")


async def retrieve(pool: asyncpg.Pool, tenant_id: str, embedding: list[float], k: int) -> list[dict]:
    """Top-k chunks by cosine similarity, restricted to the tenant.

    HNSW indexes find nearest neighbours first and apply the WHERE filter afterwards. With many
    tenants in one index a small ef_search can return fewer than k rows for a small tenant, so
    we widen the candidate list. Alternatives at scale: partial index per large tenant, or
    pgvector >= 0.8 iterative index scans.
    """
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL hnsw.ef_search = 100")
        rows = await conn.fetch(
            """
            SELECT doc_id, chunk_index, content, metadata, 1 - (embedding <=> $2) AS score
            FROM chunks
            WHERE tenant_id = $1
            ORDER BY embedding <=> $2
            LIMIT $3
            """,
            tenant_id, embedding, k,
        )
    return [
        {"doc_id": r["doc_id"], "chunk_index": r["chunk_index"], "content": r["content"],
         "metadata": r["metadata"], "score": round(float(r["score"]), 4)}
        for r in rows
    ]
