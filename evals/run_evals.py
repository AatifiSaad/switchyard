#!/usr/bin/env python3
"""RAG evaluation with a quality gate.

1. Ingests evals/corpus/*.md for the `evals` tenant (idempotent: re-runs reuse the same job).
2. Asks every question in evals/golden.jsonl through POST /v1/rag/query.
3. Scores retrieval, answers, citations, abstention and faithfulness.
4. Writes evals/reports/latest.{md,json} and exits 1 if a threshold in thresholds.yaml is crossed.

Faithfulness: with --judge-model, an LLM judge (through the gateway) decides whether every claim
in the answer is supported by the retrieved sources. Without it, a lexical check is used: an
answer sentence counts as supported when >= 60% of its content words appear in the sources.
The lexical check is deterministic and free (good for CI); the judge is closer to what a human
reviewer would say (run it nightly with real models).

    python evals/run_evals.py
    python evals/run_evals.py --judge-model chat-smart     # with real providers configured
"""

from __future__ import annotations

import argparse
import asyncio
import json
import re
import statistics
import sys
import time
from pathlib import Path

import httpx
import yaml

from switchyard.testing.fake_embedder import tokenize

HERE = Path(__file__).resolve().parent
CITATION = re.compile(r"\[\d+\]")
SENTENCE = re.compile(r"(?<=[.!?])\s+")


def load_jsonl(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


def lexical_support(answer: str, contexts: list[str]) -> float:
    """Share of answer sentences whose content words mostly appear in the retrieved sources."""
    context_terms = set(tokenize(" ".join(contexts)))
    sentences = [CITATION.sub("", s).strip() for s in SENTENCE.split(answer)]
    scored = []
    for sentence in sentences:
        terms = set(tokenize(sentence))
        if terms:
            scored.append(len(terms & context_terms) / len(terms) >= 0.6)
    return sum(scored) / len(scored) if scored else 1.0


JUDGE_PROMPT = """You are grading a question-answering system.
Sources:
{sources}

Answer to grade:
{answer}

Is every factual claim in the answer supported by the sources? Answer YES or NO."""


async def judge_support(client: httpx.AsyncClient, gateway: str, headers: dict, model: str, answer: str,
                        contexts: list[str]) -> float:
    sources = "\n\n".join(f"[{i}] {c}" for i, c in enumerate(contexts, 1))
    body = {"model": model, "temperature": 0, "max_tokens": 5,
            "messages": [{"role": "user", "content": JUDGE_PROMPT.format(sources=sources, answer=answer)}]}
    resp = await client.post(f"{gateway}/v1/chat/completions", json=body, headers=headers)
    resp.raise_for_status()
    verdict = resp.json()["choices"][0]["message"]["content"].strip().upper()
    return 1.0 if verdict.startswith("YES") else 0.0


async def ingest_corpus(client: httpx.AsyncClient, api: str, headers: dict, corpus_dir: Path) -> dict:
    # No idempotency key on purpose: ingestion is idempotent per chunk (content hash), so a re-run
    # costs no embedding calls unless a document or the chunker changed.
    docs = [{"doc_id": p.name, "text": p.read_text()} for p in sorted(corpus_dir.glob("*.md"))]
    resp = await client.post(f"{api}/v1/jobs", json={"type": "ingest", "items": docs}, headers=headers)
    resp.raise_for_status()
    job = resp.json()
    deadline = time.monotonic() + 300
    while job["status"] not in ("succeeded", "partial", "failed"):
        if time.monotonic() > deadline:
            raise SystemExit(f"ingest job {job['id']} did not finish")
        await asyncio.sleep(0.5)
        job = (await client.get(f"{api}/v1/jobs/{job['id']}", headers=headers)).json()
    if job["status"] != "succeeded":
        raise SystemExit(f"ingest job ended {job['status']}: {job}")
    items = (await client.get(f"{api}/v1/jobs/{job['id']}/items", headers=headers)).json()["data"]
    embedded = sum(i["output"]["embedded"] for i in items)
    return {"job_id": job["id"], "documents": len(docs), "chunks_embedded": embedded,
            "chunks_reused": sum(i["output"]["reused"] for i in items)}


async def run(args: argparse.Namespace) -> int:
    headers = {"authorization": f"Bearer {args.key}"}
    golden = load_jsonl(HERE / "golden.jsonl")
    thresholds = yaml.safe_load((HERE / "thresholds.yaml").read_text())
    results = []
    async with httpx.AsyncClient(timeout=120) as client:
        ingest = await ingest_corpus(client, args.api, headers, HERE / "corpus")
        for q in golden:
            started = time.perf_counter()
            resp = await client.post(f"{args.api}/v1/rag/query", json={"question": q["question"], "k": args.k},
                                     headers=headers)
            latency = time.perf_counter() - started
            resp.raise_for_status()
            out = resp.json()
            retrieved = [s["doc_id"] for s in out["sources"]]
            cited = [c["doc_id"] for c in out["citations"]]
            answer = out["answer"]
            contexts = [s["content"] for s in out["sources"]]
            if args.judge_model and not out["abstained"]:
                support = await judge_support(client, args.gateway, headers, args.judge_model, answer, contexts)
            else:
                support = lexical_support(answer, contexts)
            rank = next((i for i, d in enumerate(retrieved, 1) if d in q["expected_docs"]), None)
            results.append({
                "id": q["id"], "question": q["question"], "answerable": q["answerable"], "answer": answer,
                "abstained": out["abstained"], "retrieved": retrieved, "cited": cited, "rank": rank,
                "keywords_ok": all(k.lower() in answer.lower() for k in q["answer_keywords"]),
                "support": support, "latency_s": round(latency, 3),
            })

    answerable = [r for r in results if r["answerable"]]
    unanswerable = [r for r in results if not r["answerable"]]
    answered = [r for r in answerable if not r["abstained"]]
    citations = [(d, r) for r in answered for d in r["cited"]]
    expected = {q["id"]: set(q["expected_docs"]) for q in golden}
    metrics = {
        "retrieval_recall_at_k": sum(r["rank"] is not None for r in answerable) / len(answerable),
        "mrr": statistics.fmean(1 / r["rank"] if r["rank"] else 0 for r in answerable),
        "answer_accuracy": sum(r["keywords_ok"] and not r["abstained"] for r in answerable) / len(answerable),
        "citation_coverage": sum(bool(r["cited"]) for r in answered) / max(1, len(answered)),
        "citation_precision": sum(d in expected[r["id"]] for d, r in citations) / max(1, len(citations)),
        "abstention_accuracy": sum(r["abstained"] for r in unanswerable) / max(1, len(unanswerable)),
        "false_abstention_rate": sum(r["abstained"] for r in answerable) / len(answerable),
        "faithfulness": statistics.fmean(r["support"] for r in results if not r["abstained"]),
    }
    latencies = sorted(r["latency_s"] for r in results)
    info = {"questions": len(results), "k": args.k, "faithfulness_method": "llm-judge" if args.judge_model else "lexical",
            "p50_latency_s": latencies[len(latencies) // 2], "p95_latency_s": latencies[int(len(latencies) * 0.95) - 1],
            **ingest}

    failures = []
    for name, floor in (thresholds.get("min") or {}).items():
        if metrics[name] < floor:
            failures.append(f"{name} = {metrics[name]:.3f} < {floor}")
    for name, ceiling in (thresholds.get("max") or {}).items():
        if metrics[name] > ceiling:
            failures.append(f"{name} = {metrics[name]:.3f} > {ceiling}")

    write_reports(Path(args.report_dir), metrics, info, thresholds, results, failures)
    print(f"\n{'metric':<24}{'value':>8}")
    for name, value in metrics.items():
        print(f"{name:<24}{value:>8.3f}")
    print(json.dumps(info))
    if failures:
        print("\nQUALITY GATE FAILED:\n  " + "\n  ".join(failures))
        return 1
    print("\nquality gate passed")
    return 0


def write_reports(out_dir: Path, metrics: dict, info: dict, thresholds: dict, results: list, failures: list) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "latest.json").write_text(json.dumps({"metrics": metrics, "info": info, "results": results,
                                                    "failures": failures}, indent=2))
    lines = ["# RAG eval report", "", f"Gate: **{'FAILED' if failures else 'passed'}**", "",
             "| Metric | Value | Threshold |", "|---|---|---|"]
    for name, value in metrics.items():
        bound = (f">= {thresholds['min'][name]}" if name in thresholds.get("min", {})
                 else f"<= {thresholds['max'][name]}" if name in thresholds.get("max", {}) else "")
        lines.append(f"| {name} | {value:.3f} | {bound} |")
    lines += ["", f"{info}", "", "## Misses", ""]
    misses = [r for r in results if (r["answerable"] and (not r["keywords_ok"] or r["abstained"] or r["rank"] is None))
              or (not r["answerable"] and not r["abstained"])]
    if not misses:
        lines.append("None.")
    for r in misses:
        lines.append(f"- **{r['id']}** {r['question']}  \n  answer: {r['answer'][:200]!r}  \n"
                     f"  retrieved: {r['retrieved']}  cited: {r['cited']}")
    (out_dir / "latest.md").write_text("\n".join(lines) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--api", default="http://localhost:8080")
    parser.add_argument("--gateway", default="http://localhost:8000")
    parser.add_argument("--key", default="sk-evals-demo")
    parser.add_argument("--k", type=int, default=4)
    parser.add_argument("--judge-model", default=None, help="gateway model for LLM-as-judge faithfulness")
    parser.add_argument("--report-dir", default=str(HERE / "reports"))
    sys.exit(asyncio.run(run(parser.parse_args())))


if __name__ == "__main__":
    main()
