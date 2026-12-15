#!/usr/bin/env python3
"""Closed-loop load generator for the gateway (no extra tools needed; k6 scripts are in loadtest/k6).

N concurrent clients send chat completions for D seconds. A share of the prompts repeats (so
the cache gets exercised, as with real traffic) and the rest are unique.

    python loadtest/loadgen.py --concurrency 50 --duration 30
    python loadtest/loadgen.py --concurrency 50 --duration 30 --repeat-share 0   # no cache help

Numbers from a laptop measure the gateway's overhead against the fake provider, not real model
latency. Say so if you quote them.
"""

from __future__ import annotations

import argparse
import asyncio
import collections
import json
import random
import statistics
import time
import uuid

import httpx

PROMPTS = [f"Explain concept number {i} of distributed systems in one sentence." for i in range(50)]


async def client_loop(http: httpx.AsyncClient, args, stop_at: float, latencies: list, statuses: collections.Counter,
                      cache: collections.Counter) -> None:
    while time.monotonic() < stop_at:
        if random.random() < args.repeat_share:
            prompt = random.choice(PROMPTS)
        else:
            prompt = f"Unique question {uuid.uuid4()} about queues"
        body = {"model": args.model, "temperature": 0, "max_tokens": 64,
                "messages": [{"role": "user", "content": prompt}]}
        started = time.perf_counter()
        try:
            headers = {"x-switchyard-cache": args.cache_mode} if args.cache_mode else None
            resp = await http.post("/v1/chat/completions", json=body, headers=headers)
            statuses[resp.status_code] += 1
            cache[resp.headers.get("x-switchyard-cache", "none")] += 1
        except httpx.HTTPError as exc:
            statuses[type(exc).__name__] += 1
        latencies.append(time.perf_counter() - started)


def pct(values: list[float], p: float) -> float:
    return values[min(len(values) - 1, int(len(values) * p))] * 1000


async def main_async(args) -> None:
    latencies: list[float] = []
    statuses: collections.Counter = collections.Counter()
    cache: collections.Counter = collections.Counter()
    limits = httpx.Limits(max_connections=args.concurrency, max_keepalive_connections=args.concurrency)
    async with httpx.AsyncClient(base_url=args.gateway, timeout=60, limits=limits,
                                 headers={"authorization": f"Bearer {args.key}"}) as http:
        started = time.monotonic()
        stop_at = started + args.duration
        await asyncio.gather(*[client_loop(http, args, stop_at, latencies, statuses, cache)
                               for _ in range(args.concurrency)])
        elapsed = time.monotonic() - started
    latencies.sort()
    ok = statuses.get(200, 0)
    result = {
        "concurrency": args.concurrency, "duration_s": round(elapsed, 1), "requests": len(latencies),
        "throughput_rps": round(len(latencies) / elapsed, 1), "success_rate": round(ok / max(1, len(latencies)), 4),
        "latency_ms": {"p50": round(pct(latencies, 0.50), 1), "p95": round(pct(latencies, 0.95), 1),
                       "p99": round(pct(latencies, 0.99), 1), "mean": round(statistics.fmean(latencies) * 1000, 1)},
        "status_codes": {str(k): v for k, v in statuses.items()},
        "cache": dict(cache),
    }
    print(json.dumps(result, indent=2))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--gateway", default="http://localhost:8000")
    parser.add_argument("--key", default="sk-evals-demo")
    parser.add_argument("--model", default="chat-default")
    parser.add_argument("--concurrency", type=int, default=50)
    parser.add_argument("--duration", type=float, default=30)
    parser.add_argument("--repeat-share", type=float, default=0.3, help="share of requests reusing a common prompt")
    parser.add_argument("--cache-mode", default=None, choices=["off", "exact"],
                        help="send x-switchyard-cache; default uses exact + semantic caching")
    asyncio.run(main_async(parser.parse_args()))


if __name__ == "__main__":
    main()
