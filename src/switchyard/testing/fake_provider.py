"""A fake OpenAI-compatible LLM provider with fault injection, for local runs, CI and chaos tests.

It speaks /v1/chat/completions (streaming too) and /v1/embeddings, and produces plausible,
deterministic answers for the prompts Switchyard sends (RAG answers with citations, summaries,
JSON extraction), so the whole system can be tested end to end without API keys or cost.

Faults are set at runtime through the admin API:
  curl -XPOST localhost:9001/admin/faults -d '{"error_rate":0.2,"rate_limit_rate":0.1,"latency_ms":50}'

  error_rate        share of requests answered with HTTP 500
  rate_limit_rate   share answered with HTTP 429 + Retry-After
  timeout_rate      share that hang for 120s (the gateway's timeout fires first)
  stream_cut_rate   share of streams cut off halfway (connection dropped)
  bad_json_rate     share of extraction answers returned as broken JSON (exercises repair)
  bad_json_repair_rate  share of *repair* answers that are broken too (forces a permanent failure)
  outage            true -> every request gets HTTP 503
  latency_ms / per_token_ms   base latency / streaming speed
"""

from __future__ import annotations

import asyncio
import json
import random
import re
import time
import uuid

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse

from ..tokens import estimate_text_tokens
from .fake_embedder import embed, tokenize

DEFAULT_FAULTS = {
    "error_rate": 0.0,
    "rate_limit_rate": 0.0,
    "timeout_rate": 0.0,
    "stream_cut_rate": 0.0,
    "bad_json_rate": 0.0,
    "bad_json_repair_rate": 0.0,
    "outage": False,
    "latency_ms": 20.0,
    "per_token_ms": 2.0,
}


# --- deterministic "model" ------------------------------------------------------------------------
_SOURCE = re.compile(r"^\[(\d+)\] \(doc: [^)]*\)\n(.*?)(?=\n\n\[\d+\] \(doc:|\n\nQuestion:)", re.S | re.M)
_SENTENCE = re.compile(r"(?<=[.!?])\s+|\n+")


def _answer_rag(prompt: str) -> str:
    question = prompt.rsplit("Question:", 1)[-1].strip()
    q_terms = set(tokenize(question))
    best = (0.0, "", 0)
    for match in _SOURCE.finditer(prompt):
        n, text = int(match.group(1)), match.group(2)
        for sentence in _SENTENCE.split(text):
            s_terms = set(tokenize(sentence))
            if not s_terms:
                continue
            overlap = len(q_terms & s_terms)
            score = overlap / (len(q_terms) or 1) + 0.01 * overlap / len(s_terms)
            if score > best[0]:
                best = (score, sentence.strip(), n)
    if best[0] < 0.34:  # too little overlap: abstain like a well-behaved model should
        return "I don't know based on the provided documents."
    return f"{best[1]} [{best[2]}]"


def _answer_extract(prompt: str, bad_json: bool) -> str:
    fields_line = re.search(r"Fields: (.+)", prompt)
    fields = [f.strip() for f in fields_line.group(1).split(",")] if fields_line else []
    text = prompt.split("Text:\n", 1)[-1]
    data = {}
    for field in fields:
        label = re.escape(field.replace("_", " "))
        m = re.search(rf"{label}\s*[:=]\s*([^\n]+)", text, re.I)
        data[field] = m.group(1).strip().rstrip(".;,") if m else None
    out = json.dumps(data)
    return out[:-1] + ",," if bad_json else out


def _answer_summary(prompt: str) -> str:
    n_match = re.search(r"at most (\d+) sentences", prompt)
    n = int(n_match.group(1)) if n_match else 2
    text = prompt.split("Text:\n", 1)[-1].strip()
    sentences = [s for s in _SENTENCE.split(text) if s.strip()]
    return " ".join(sentences[:n]) or text[:200]


def generate(messages: list[dict], faults: dict) -> str:
    system = " ".join(m["content"] for m in messages if m["role"] == "system")
    last_user = next((m["content"] for m in reversed(messages) if m["role"] == "user"), "")
    if "Sources:" in last_user and "Question:" in last_user:
        return _answer_rag(last_user)
    if "That was not valid" in last_user:  # repair request: answer properly this time
        original = next((m["content"] for m in messages if m["role"] == "user" and "Fields:" in m["content"]), "")
        return _answer_extract(original, bad_json=random.random() < faults.get("bad_json_repair_rate", 0.0))
    if "Return only a JSON object" in system or "Fields:" in last_user:
        return _answer_extract(last_user, bad_json=random.random() < faults["bad_json_rate"])
    if "Summarize" in last_user:
        return _answer_summary(last_user)
    if "Answer YES or NO" in last_user:  # LLM-as-judge prompts from the eval runner
        return "YES"
    return f"(simulated answer) You asked: {last_user[:200]}"


def create_app(name: str = "fake", embed_dim: int = 256) -> FastAPI:
    app = FastAPI(title=f"Fake LLM provider ({name})")
    faults = dict(DEFAULT_FAULTS)
    stats = {"requests": 0, "chat": 0, "embeddings": 0, "errors_500": 0, "rate_limited_429": 0,
             "outage_503": 0, "timeouts": 0, "streams_cut": 0}

    async def inject() -> None:
        stats["requests"] += 1
        await asyncio.sleep(faults["latency_ms"] / 1000)
        if faults["outage"]:
            stats["outage_503"] += 1
            raise HTTPException(503, detail={"message": f"{name} is down (simulated outage)"})
        roll = random.random()
        if roll < faults["rate_limit_rate"]:
            stats["rate_limited_429"] += 1
            raise HTTPException(429, detail={"message": "simulated rate limit"}, headers={"retry-after": "1"})
        if roll < faults["rate_limit_rate"] + faults["error_rate"]:
            stats["errors_500"] += 1
            raise HTTPException(500, detail={"message": "simulated server error"})
        if roll < faults["rate_limit_rate"] + faults["error_rate"] + faults["timeout_rate"]:
            stats["timeouts"] += 1
            await asyncio.sleep(120)

    @app.exception_handler(HTTPException)
    async def _http_error(_: Request, exc: HTTPException):
        detail = exc.detail if isinstance(exc.detail, dict) else {"message": str(exc.detail)}
        return JSONResponse({"error": detail}, status_code=exc.status_code, headers=exc.headers)

    @app.post("/v1/chat/completions")
    async def chat(request: Request):
        body = await request.json()
        await inject()
        stats["chat"] += 1
        messages = body.get("messages") or []
        content = generate(messages, faults)
        max_tokens = int(body.get("max_tokens") or 512)
        words = content.split(" ")
        if estimate_text_tokens(content) > max_tokens:  # respect max_tokens roughly
            words = words[: max(1, max_tokens * 3 // 4)]
            content, finish = " ".join(words), "length"
        else:
            finish = "stop"
        prompt_tokens = sum(estimate_text_tokens(m.get("content", "")) + 4 for m in messages) + 2
        completion_tokens = estimate_text_tokens(content)
        model = body.get("model", "fake")
        cid = "fake-" + uuid.uuid4().hex[:12]
        if not body.get("stream"):
            return {
                "id": cid, "object": "chat.completion", "created": int(time.time()), "model": model,
                "choices": [{"index": 0, "message": {"role": "assistant", "content": content},
                             "finish_reason": finish}],
                "usage": {"prompt_tokens": prompt_tokens, "completion_tokens": completion_tokens,
                          "total_tokens": prompt_tokens + completion_tokens},
            }
        cut = random.random() < faults["stream_cut_rate"]

        async def events():
            def frame(delta, finish_reason=None, usage=None):
                chunk = {"id": cid, "object": "chat.completion.chunk", "created": int(time.time()), "model": model,
                         "choices": [] if usage else [{"index": 0, "delta": delta, "finish_reason": finish_reason}]}
                if usage:
                    chunk["usage"] = usage
                return f"data: {json.dumps(chunk)}\n\n"

            yield frame({"role": "assistant", "content": ""})
            for i, word in enumerate(words):
                if cut and i >= max(1, len(words) // 2):
                    stats["streams_cut"] += 1
                    raise RuntimeError("simulated connection drop mid-stream")
                await asyncio.sleep(faults["per_token_ms"] / 1000)
                yield frame({"content": word if i == 0 else " " + word})
            yield frame({}, finish)
            yield frame({}, usage={"prompt_tokens": prompt_tokens, "completion_tokens": completion_tokens,
                                   "total_tokens": prompt_tokens + completion_tokens})
            yield "data: [DONE]\n\n"

        return StreamingResponse(events(), media_type="text/event-stream")

    @app.post("/v1/embeddings")
    async def embeddings(request: Request):
        body = await request.json()
        await inject()
        stats["embeddings"] += 1
        inputs = body["input"] if isinstance(body["input"], list) else [body["input"]]
        dim = int(body.get("dimensions") or embed_dim)
        tokens = sum(estimate_text_tokens(t) for t in inputs)
        return {
            "object": "list",
            "data": [{"object": "embedding", "index": i, "embedding": embed(t, dim)} for i, t in enumerate(inputs)],
            "model": body.get("model", "fake-embed"),
            "usage": {"prompt_tokens": tokens, "total_tokens": tokens},
        }

    @app.get("/admin/faults")
    async def get_faults():
        return faults

    @app.post("/admin/faults")
    async def set_faults(request: Request):
        update = await request.json()
        unknown = set(update) - set(DEFAULT_FAULTS)
        if unknown:
            raise HTTPException(400, detail={"message": f"unknown fault settings: {sorted(unknown)}"})
        faults.update(update)
        return faults

    @app.post("/admin/reset")
    async def reset():
        faults.clear()
        faults.update(DEFAULT_FAULTS)
        for k in stats:
            stats[k] = 0
        return {"faults": faults, "stats": stats}

    @app.get("/admin/stats")
    async def get_stats():
        return {"name": name, **stats}

    @app.get("/healthz")
    async def healthz():
        return {"status": "ok"}

    return app
