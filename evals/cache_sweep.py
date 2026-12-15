#!/usr/bin/env python3
"""Choose the semantic-cache threshold with data instead of guessing.

evals/cache_pairs.jsonl holds question pairs labelled should_hit=true (paraphrases: one cached
answer is right for both) or false (near misses: similar wording, different answer, like
"enable SSO" vs "disable SSO"). For each candidate threshold we measure:

  precision  of the pairs that would hit, how many should have (a wrong hit returns the answer
             to a different question: the costly failure)
  recall     of the pairs that should hit, how many would (missed savings: the cheap failure)

The recommended threshold is the lowest one with zero wrong hits on this set, plus a 0.03 safety
margin because the set is small. Re-run whenever you change the embedding model: thresholds don't
transfer between models.

    python evals/cache_sweep.py                 # uses the gateway's embed-default model
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
from pathlib import Path

import httpx

HERE = Path(__file__).resolve().parent


def cosine(a: list[float], b: list[float]) -> float:
    dot = sum(x * y for x, y in zip(a, b, strict=True))
    return dot / (math.sqrt(sum(x * x for x in a)) * math.sqrt(sum(y * y for y in b)))


async def main_async(args: argparse.Namespace) -> None:
    pairs = [json.loads(line) for line in (HERE / "cache_pairs.jsonl").read_text().splitlines() if line.strip()]
    texts = sorted({p["a"] for p in pairs} | {p["b"] for p in pairs})
    async with httpx.AsyncClient(timeout=60) as client:
        resp = await client.post(f"{args.gateway}/v1/embeddings", json={"model": args.model, "input": texts},
                                 headers={"authorization": f"Bearer {args.key}"})
        resp.raise_for_status()
    vectors = {t: d["embedding"] for t, d in zip(texts, resp.json()["data"], strict=True)}
    scored = [(cosine(vectors[p["a"]], vectors[p["b"]]), p) for p in pairs]

    rows = []
    for t in [x / 100 for x in range(70, 100)]:
        hits = [p for s, p in scored if s >= t]
        tp = sum(p["should_hit"] for p in hits)
        fp = len(hits) - tp
        positives = sum(p["should_hit"] for p in pairs)
        rows.append({"threshold": t, "precision": tp / len(hits) if hits else 1.0, "recall": tp / positives,
                     "wrong_hits": fp})
    safe = [r for r in rows if r["wrong_hits"] == 0]
    recommended = min(safe, key=lambda r: r["threshold"]) if safe else None

    lines = [f"# Semantic cache threshold sweep ({args.model})", "",
             "| threshold | precision | recall | wrong hits |", "|---|---|---|---|"]
    for r in rows[::2]:
        lines.append(f"| {r['threshold']:.2f} | {r['precision']:.2f} | {r['recall']:.2f} | {r['wrong_hits']} |")
    lines += ["", "Closest near-miss pairs (the ones that bite):", ""]
    for s, p in sorted(((s, p) for s, p in scored if not p["should_hit"]), key=lambda x: -x[0])[:5]:
        lines.append(f"- {s:.3f}  {p['a']!r} vs {p['b']!r}")
    lines += ["", "Hardest paraphrases (lowest similarity):", ""]
    for s, p in sorted(((s, p) for s, p in scored if p["should_hit"]), key=lambda x: x[0])[:5]:
        lines.append(f"- {s:.3f}  {p['a']!r} vs {p['b']!r}")
    lines.append("")
    if recommended:
        pick = min(0.99, recommended["threshold"] + 0.03)
        lines.append(f"Lowest threshold with no wrong hits on this set: {recommended['threshold']:.2f} "
                     f"(recall {recommended['recall']:.2f}). Recommended with a safety margin: "
                     f"SY_SEMANTIC_CACHE_THRESHOLD={pick:.2f}")
    else:
        lines.append("No threshold avoids wrong hits on this set: keep the semantic cache off for this model.")
    report = "\n".join(lines) + "\n"
    out = Path(args.report_dir)
    out.mkdir(parents=True, exist_ok=True)
    (out / "cache_sweep.md").write_text(report)
    print(report)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--gateway", default="http://localhost:8000")
    parser.add_argument("--key", default="sk-evals-demo")
    parser.add_argument("--model", default="embed-default")
    parser.add_argument("--report-dir", default=str(HERE / "reports"))
    asyncio.run(main_async(parser.parse_args()))


if __name__ == "__main__":
    main()
