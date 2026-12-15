#!/usr/bin/env python3
"""One-command check that a running stack works end to end (16 checks, PASS/FAIL each).

    docker compose up -d --build
    docker compose run --rm smoke            # any OS: runs inside the compose network

From the host instead (needs Python with httpx; URLs default to localhost):
    python scripts/smoke.py
    RECEIVER_INTERNAL=http://localhost:9100 python scripts/smoke.py   # for scripts/native/up.sh
"""

from __future__ import annotations

import asyncio
import os
import sys
import time
import uuid

import httpx

GW = os.environ.get("GATEWAY", "http://localhost:8000")
API = os.environ.get("API", "http://localhost:8080")
FAKE_A = os.environ.get("FAKE_A", "http://localhost:9001")
FAKE_B = os.environ.get("FAKE_B", "http://localhost:9002")
RECEIVER = os.environ.get("RECEIVER", "http://localhost:9100")
RECEIVER_INTERNAL = os.environ.get("RECEIVER_INTERNAL", "http://receiver:9100")  # as the dispatcher sees it
PROMETHEUS = os.environ.get("PROMETHEUS", "http://localhost:9090")
JAEGER = os.environ.get("JAEGER", "http://localhost:16686")
ACME = {"authorization": "Bearer sk-acme-demo"}


class Report:
    def __init__(self) -> None:
        self.passed = self.failed = 0

    def check(self, name: str, ok: bool, detail: str = "") -> None:
        if ok:
            self.passed += 1
            print(f"  PASS  {name}", flush=True)
        else:
            self.failed += 1
            print(f"  FAIL  {name}" + (f"  ({detail})" if detail else ""), flush=True)

    @staticmethod
    def skip(name: str) -> None:
        print(f"  SKIP  {name}", flush=True)


async def wait_ready(c: httpx.AsyncClient, urls: list[str], timeout: float = 180) -> bool:
    deadline = time.monotonic() + timeout
    for url in urls:
        while True:
            try:
                if (await c.get(url)).status_code == 200:
                    break
            except httpx.HTTPError:
                pass
            if time.monotonic() > deadline:
                print(f"  {url} is not responding. Check 'docker compose ps' and 'docker compose logs --tail 50'.")
                return False
            await asyncio.sleep(2)
    return True


async def wait_job(c: httpx.AsyncClient, job_id: str, timeout: float = 90) -> str:
    status = "?"
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        status = (await c.get(f"{API}/v1/jobs/{job_id}", headers=ACME)).json().get("status", "?")
        if status in ("succeeded", "partial", "failed"):
            break
        await asyncio.sleep(1)
    return status


async def reset_fakes(c: httpx.AsyncClient) -> None:
    for url in (FAKE_A, FAKE_B):
        try:
            await c.post(f"{url}/admin/reset")
        except httpx.HTTPError:
            pass


async def gateway_checks(c: httpx.AsyncClient, r: Report, tag: str) -> None:
    print("\nGateway")

    def body(question: str, **extra) -> dict:
        return {"model": "chat-default", "temperature": 0, **extra,
                "messages": [{"role": "system", "content": tag}, {"role": "user", "content": question}]}

    first = await c.post(f"{GW}/v1/chat/completions", headers=ACME, json=body("How do I reset my password?"))
    r.check("chat completion returns 200", first.status_code == 200, f"got {first.status_code}: {first.text[:200]}")
    r.check("first call is a cache miss", first.headers.get("x-switchyard-cache") == "miss",
            f"got {first.headers.get('x-switchyard-cache')}")
    again = await c.post(f"{GW}/v1/chat/completions", headers=ACME, json=body("How do I reset my password?"))
    r.check("identical request hits the exact cache", again.headers.get("x-switchyard-cache") == "exact",
            f"got {again.headers.get('x-switchyard-cache')}")
    para = await c.post(f"{GW}/v1/chat/completions", headers=ACME, json=body("how can I reset my password"))
    r.check("paraphrase hits the semantic cache", para.headers.get("x-switchyard-cache") == "semantic",
            f"got {para.headers.get('x-switchyard-cache')}")

    await c.post(f"{FAKE_A}/admin/faults", json={"outage": True})
    fo = await c.post(f"{GW}/v1/chat/completions", headers={**ACME, "x-switchyard-cache": "off"},
                      json={"model": "chat-default", "messages": [{"role": "user", "content": f"failover {tag}"}]})
    await c.post(f"{FAKE_A}/admin/reset")
    got = f"{fo.headers.get('x-switchyard-provider')}/{fo.headers.get('x-switchyard-failover')}"
    r.check("primary down: request fails over to fake-b", got == "fake-b/true", f"got {fo.status_code} {got}")

    tiny = {"authorization": "Bearer sk-tiny-demo"}
    burst = await asyncio.gather(*[
        c.post(f"{GW}/v1/chat/completions", headers=tiny,
               json={"model": "chat-default", "max_tokens": 400, "messages": [{"role": "user", "content": "hello"}]})
        for _ in range(3)
    ])
    codes = sorted(resp.status_code for resp in burst)
    r.check("token rate limit returns 429 for a burst", 429 in codes, f"got {codes}")

    broke = await c.post(f"{GW}/v1/chat/completions", headers={"authorization": "Bearer sk-broke-demo"},
                         json={"model": "chat-default", "messages": [{"role": "user", "content": "hi"}]})
    r.check("tenant over budget gets 402", broke.status_code == 402, f"got {broke.status_code}")

    lines = []
    async with c.stream("POST", f"{GW}/v1/chat/completions", headers=ACME,
                        json={"model": "chat-default", "stream": True,
                              "messages": [{"role": "user", "content": f"stream {tag}"}]}) as resp:
        async for line in resp.aiter_lines():
            if line.startswith("data:"):
                lines.append(line)
    r.check("streaming returns chunks and [DONE]", len(lines) > 3 and lines[-1].strip() == "data: [DONE]",
            f"got {len(lines)} data lines")


async def pipeline_checks(c: httpx.AsyncClient, r: Report, tag: str) -> None:
    print("\nJobs, webhooks, RAG")
    ep = (await c.post(f"{API}/v1/webhook-endpoints", headers=ACME,
                       json={"url": f"{RECEIVER_INTERNAL}/hooks/{tag}"})).json()
    await c.post(f"{RECEIVER}/admin/config", json={"secrets": {tag: ep["secret"]}})
    try:
        job_body = {"type": "summarize", "items": [
            {"text": "Kafka is a durable log. Consumers read at their own pace."},
            {"text": "Redis is an in-memory store. It is very fast."}]}
        headers = {**ACME, "idempotency-key": tag}
        job = (await c.post(f"{API}/v1/jobs", headers=headers, json=job_body)).json()
        again = (await c.post(f"{API}/v1/jobs", headers=headers, json=job_body)).json()
        r.check("resubmitting with the same Idempotency-Key returns the same job", job["id"] == again["id"])
        status = await wait_job(c, job["id"])
        r.check("summarize job completes", status == "succeeded", f"status {status}")

        delivered = False
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline and not delivered:
            events = (await c.get(f"{RECEIVER}/admin/received")).json()["events"]
            delivered = any(e["hook"] == tag and e["event"]["data"]["job_id"] == job["id"] for e in events)
            if not delivered:
                await asyncio.sleep(1)
        r.check("signed job.completed webhook was delivered and verified", delivered)
    finally:
        await c.delete(f"{API}/v1/webhook-endpoints/{ep['id']}", headers=ACME)

    ingest = (await c.post(f"{API}/v1/jobs", headers=ACME, json={"type": "ingest", "items": [
        {"doc_id": f"{tag}.md", "text": f"The {tag} plan keeps deleted notes in the trash for 45 days."}]})).json()
    status = await wait_job(c, ingest["id"])
    r.check("ingest job completes", status == "succeeded", f"status {status}")
    answer = (await c.post(f"{API}/v1/rag/query", headers=ACME,
                           json={"question": f"How long does the {tag} plan keep deleted notes in the trash?"})).json()
    r.check("RAG answer contains the fact", "45 days" in answer.get("answer", ""), repr(answer.get("answer"))[:120])
    r.check("RAG answer cites the right document",
            any(cit["doc_id"] == f"{tag}.md" for cit in answer.get("citations", [])), str(answer.get("citations")))


async def observability_checks(c: httpx.AsyncClient, r: Report) -> None:
    print("\nObservability")
    try:
        prometheus_up = (await c.get(f"{PROMETHEUS}/-/ready")).status_code == 200
    except httpx.HTTPError:
        prometheus_up = False
    if prometheus_up:
        up = total = 0
        deadline = time.monotonic() + 30  # targets read "unknown" until their first scrape
        while time.monotonic() < deadline:
            targets = (await c.get(f"{PROMETHEUS}/api/v1/targets")).json()["data"]["activeTargets"]
            total = len(targets)
            up = sum(t["health"] == "up" for t in targets)
            if total and up == total:
                break
            await asyncio.sleep(3)
        r.check(f"Prometheus scrapes every service ({up}/{total} targets up)", total > 0 and up == total)
    else:
        r.skip("Prometheus not running")

    try:
        jaeger_up = (await c.get(f"{JAEGER}/api/services")).status_code == 200
    except httpx.HTTPError:
        jaeger_up = False
    if jaeger_up:
        services: list = []
        deadline = time.monotonic() + 30  # spans are exported in batches every few seconds
        while time.monotonic() < deadline:
            services = (await c.get(f"{JAEGER}/api/services")).json().get("data") or []
            if "switchyard-gateway" in services and "switchyard-worker" in services:
                break
            await asyncio.sleep(3)
        r.check("Jaeger received traces from the gateway and workers",
                "switchyard-gateway" in services and "switchyard-worker" in services, f"services {services}")
    else:
        r.skip("Jaeger not running")


async def main() -> int:
    tag = f"smoke{uuid.uuid4().hex[:8]}"
    report = Report()
    async with httpx.AsyncClient(timeout=60) as c:
        print("Waiting for the gateway and API to be ready...", flush=True)
        if not await wait_ready(c, [f"{GW}/readyz", f"{API}/readyz", f"{FAKE_A}/healthz", f"{RECEIVER}/healthz"]):
            return 1
        await reset_fakes(c)
        try:
            await gateway_checks(c, report, tag)
            await pipeline_checks(c, report, tag)
            await observability_checks(c, report)
        except (httpx.HTTPError, KeyError, ValueError) as exc:
            report.check("checks ran to completion", False, repr(exc))
        finally:
            await reset_fakes(c)
    print(f"\n{report.passed} passed, {report.failed} failed")
    return 0 if report.failed == 0 else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
