"""End-to-end tests against a running stack (docker compose up, or scripts/native/up.sh).

    pytest -m integration tests/integration

They drive the fake providers' fault injection, so run them against a dev stack, not production.
"""

from __future__ import annotations

import asyncio
import os
import time
import uuid

import httpx
import pytest

pytestmark = pytest.mark.integration

GATEWAY = os.environ.get("SY_IT_GATEWAY", "http://localhost:8000")
API = os.environ.get("SY_IT_API", "http://localhost:8080")
FAKE_A = os.environ.get("SY_IT_FAKE_A", "http://localhost:9001")
FAKE_B = os.environ.get("SY_IT_FAKE_B", "http://localhost:9002")
RECEIVER = os.environ.get("SY_IT_RECEIVER", "http://localhost:9100")
# URL the *dispatcher* uses to reach the receiver (differs inside docker compose)
RECEIVER_FOR_DISPATCHER = os.environ.get("SY_IT_RECEIVER_INTERNAL", RECEIVER)

ACME = {"authorization": "Bearer sk-acme-demo"}


@pytest.fixture
async def http():
    async with httpx.AsyncClient(timeout=30) as client:
        yield client


@pytest.fixture(autouse=True)
async def reset_faults(http):
    for url in (FAKE_A, FAKE_B):
        await http.post(f"{url}/admin/reset")
    yield
    for url in (FAKE_A, FAKE_B):
        await http.post(f"{url}/admin/reset")


def chat_body(content: str, **extra) -> dict:
    return {"model": "chat-default", "messages": [{"role": "user", "content": content}], **extra}


async def wait_for_job(http, job_id: str, timeout: float = 60) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        job = (await http.get(f"{API}/v1/jobs/{job_id}", headers=ACME)).json()
        if job["status"] in ("succeeded", "partial", "failed"):
            return job
        await asyncio.sleep(0.3)
    raise AssertionError(f"job {job_id} did not finish: {job}")


# --- gateway -------------------------------------------------------------------------------------
async def test_chat_then_exact_cache_hit(http):
    body = chat_body(f"What is a token bucket? {uuid.uuid4()}", temperature=0)
    first = await http.post(f"{GATEWAY}/v1/chat/completions", json=body, headers=ACME)
    assert first.status_code == 200 and first.headers["x-switchyard-cache"] == "miss"
    assert first.json()["usage"]["total_tokens"] > 0
    second = await http.post(f"{GATEWAY}/v1/chat/completions", json=body, headers=ACME)
    assert second.headers["x-switchyard-cache"] == "exact"
    assert second.json()["choices"] == first.json()["choices"]
    assert second.json()["switchyard"]["cost_usd"] == 0


async def test_semantic_cache_hits_paraphrase_but_not_different_question(http):
    tag = uuid.uuid4().hex[:8]  # isolate from earlier runs via a unique system prompt
    def body(q):
        return {"model": "chat-default", "temperature": 0,
                "messages": [{"role": "system", "content": f"ctx {tag}"}, {"role": "user", "content": q}]}

    await http.post(f"{GATEWAY}/v1/chat/completions", json=body("How do I reset my password?"), headers=ACME)
    para = await http.post(f"{GATEWAY}/v1/chat/completions", json=body("how can I reset my password"), headers=ACME)
    assert para.headers["x-switchyard-cache"] == "semantic"
    other = await http.post(f"{GATEWAY}/v1/chat/completions", json=body("How do I delete my account?"), headers=ACME)
    assert other.headers["x-switchyard-cache"] == "miss"


async def test_idempotency_key_replays_first_answer(http):
    key = f"it-{uuid.uuid4()}"
    body = chat_body("Give me a random fact", temperature=0.9)
    headers = {**ACME, "idempotency-key": key}
    a = await http.post(f"{GATEWAY}/v1/chat/completions", json=body, headers=headers)
    b = await http.post(f"{GATEWAY}/v1/chat/completions", json=body, headers=headers)
    assert a.json()["id"] == b.json()["id"] and b.headers["x-switchyard-idempotent-replay"] == "true"
    c = await http.post(f"{GATEWAY}/v1/chat/completions", json=chat_body("other"), headers=headers)
    assert c.status_code == 422


async def test_streaming_returns_chunks_and_usage(http):
    chunks = []
    async with http.stream("POST", f"{GATEWAY}/v1/chat/completions",
                           json=chat_body(f"stream please {uuid.uuid4()}", stream=True), headers=ACME) as resp:
        assert resp.status_code == 200
        async for line in resp.aiter_lines():
            if line.startswith("data: "):
                chunks.append(line[6:])
    assert chunks[-1] == "[DONE]"
    assert len(chunks) > 4 and '"usage"' in chunks[-2]


async def test_failover_to_secondary_when_primary_is_down(http):
    await http.post(f"{FAKE_A}/admin/faults", json={"outage": True})
    resp = await http.post(f"{GATEWAY}/v1/chat/completions", json=chat_body(f"failover {uuid.uuid4()}"), headers=ACME)
    assert resp.status_code == 200
    assert resp.headers["x-switchyard-provider"] == "fake-b"
    assert resp.headers["x-switchyard-failover"] == "true"


async def test_token_rate_limit_rejects_concurrent_burst(http):
    tiny = {"authorization": "Bearer sk-tiny-demo"}
    body = chat_body("hello", max_tokens=400)
    results = await asyncio.gather(*[http.post(f"{GATEWAY}/v1/chat/completions", json=body, headers=tiny)
                                     for _ in range(3)])
    codes = sorted(r.status_code for r in results)
    assert 429 in codes
    limited = next(r for r in results if r.status_code == 429)
    assert int(limited.headers["retry-after"]) >= 1


async def test_budget_exceeded_is_402(http):
    resp = await http.post(f"{GATEWAY}/v1/chat/completions", json=chat_body("hi"),
                           headers={"authorization": "Bearer sk-broke-demo"})
    assert resp.status_code == 402 and resp.json()["error"]["code"] == "budget_exceeded"


# --- jobs, webhooks, RAG ---------------------------------------------------------------------------
async def test_job_completes_and_sends_signed_webhook(http):
    hook = f"it-{uuid.uuid4().hex[:8]}"
    ep = (await http.post(f"{API}/v1/webhook-endpoints", headers=ACME,
                          json={"url": f"{RECEIVER_FOR_DISPATCHER}/hooks/{hook}"})).json()
    await http.post(f"{RECEIVER}/admin/config", json={"secrets": {hook: ep["secret"]}})
    try:
        key = f"job-{uuid.uuid4()}"
        body = {"type": "summarize", "items": [{"text": "One. Two. Three."}, {"text": "Alpha. Beta."}]}
        created = await http.post(f"{API}/v1/jobs", json=body, headers={**ACME, "idempotency-key": key})
        assert created.status_code == 202
        again = await http.post(f"{API}/v1/jobs", json=body, headers={**ACME, "idempotency-key": key})
        assert again.status_code == 200 and again.json()["id"] == created.json()["id"]

        job = await wait_for_job(http, created.json()["id"])
        assert job["status"] == "succeeded" and job["succeeded_items"] == 2

        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            received = (await http.get(f"{RECEIVER}/admin/received")).json()
            mine = [e for e in received["events"] if e["hook"] == hook and e["event"]["data"]["job_id"] == job["id"]]
            if mine:
                break
            await asyncio.sleep(0.3)
        assert mine and mine[0]["event"]["type"] == "job.completed"
    finally:
        await http.delete(f"{API}/v1/webhook-endpoints/{ep['id']}", headers=ACME)


async def test_ingest_then_rag_answers_with_citation_or_abstains(http):
    tag = uuid.uuid4().hex[:8]
    doc = f"it-{tag}.md"
    # unique plan name per run, so copies ingested by earlier runs don't compete in retrieval
    text = (f"The Zephyr{tag} plan includes 14 days of version history. "
            f"Zephyr{tag} customers can export workspaces as Markdown or PDF.")
    job = (await http.post(f"{API}/v1/jobs", headers=ACME,
                           json={"type": "ingest", "items": [{"doc_id": doc, "text": text}]})).json()
    assert (await wait_for_job(http, job["id"]))["status"] == "succeeded"
    answer = (await http.post(f"{API}/v1/rag/query", headers=ACME,
                              json={"question": f"How many days of version history does the Zephyr{tag} plan include?"})).json()
    assert "14 days" in answer["answer"]
    assert any(c["doc_id"] == doc for c in answer["citations"])
    unknown = (await http.post(f"{API}/v1/rag/query", headers=ACME,
                               json={"question": "Who painted the Mona Lisa in the Louvre museum?"})).json()
    assert unknown["abstained"]


async def test_short_outage_of_every_provider_is_absorbed(http):
    """429/503 are flow control: workers back off (up to SY_WORKER_OVERLOAD_BUDGET_S) instead of failing."""
    for url in (FAKE_A, FAKE_B):
        await http.post(f"{url}/admin/faults", json={"outage": True})
    job = (await http.post(f"{API}/v1/jobs", headers=ACME,
                           json={"type": "summarize", "items": [{"text": f"Outage {uuid.uuid4()}. Wait it out."}]})).json()
    await asyncio.sleep(5)
    for url in (FAKE_A, FAKE_B):
        await http.post(f"{url}/admin/reset")
    done = await wait_for_job(http, job["id"], timeout=120)  # includes the breakers' cooldown
    assert done["status"] == "succeeded" and done["failed_items"] == 0


async def test_permanent_failure_goes_to_dead_letters_and_replay_recovers(http):
    # The model returns broken JSON, and broken JSON again after the repair prompt: a permanent failure.
    for url in (FAKE_A, FAKE_B):
        await http.post(f"{url}/admin/faults", json={"bad_json_rate": 1.0, "bad_json_repair_rate": 1.0})
    text = f"Name: Ada {uuid.uuid4().hex[:6]}\nEmail: ada@example.com"
    job = (await http.post(f"{API}/v1/jobs", headers=ACME,
                           json={"type": "extract", "params": {"fields": ["name", "email"]},
                                 "items": [{"text": text}]})).json()
    failed = await wait_for_job(http, job["id"])
    assert failed["status"] == "failed"
    item = (await http.get(f"{API}/v1/jobs/{job['id']}/items", headers=ACME)).json()["data"][0]
    assert "invalid JSON twice" in item["error"]
    letters = (await http.get(f"{API}/v1/dead-letters?kind=job_item", headers=ACME)).json()["data"]
    letter = next(d for d in letters if d["ref_id"] == item["id"])

    for url in (FAKE_A, FAKE_B):
        await http.post(f"{url}/admin/reset")
    replay = await http.post(f"{API}/v1/dead-letters/{letter['id']}/replay", headers=ACME)
    assert replay.status_code == 200
    recovered = await wait_for_job(http, job["id"])
    # the replay bypasses the cache, otherwise it would get the same broken answer back
    assert recovered["status"] == "succeeded" and recovered["failed_items"] == 0
    item = (await http.get(f"{API}/v1/jobs/{job['id']}/items", headers=ACME)).json()["data"][0]
    assert item["generation"] == 1 and item["output"]["data"]["email"] == "ada@example.com"
    assert (await http.post(f"{API}/v1/dead-letters/{letter['id']}/replay", headers=ACME)).status_code == 409
