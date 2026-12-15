"""A deliberately unreliable webhook receiver, for demos and chaos tests.

POST /hooks/{name}       verifies the signature, then fails `failure_rate` of the time;
                         de-duplicates on webhook-id like a well-behaved receiver should
POST /admin/config       {"failure_rate": 0.3, "latency_ms": 0, "secrets": {"name": "whsec_..."}}
GET  /admin/received     what arrived: unique events, duplicates, injected failures
"""

from __future__ import annotations

import asyncio
import json
import random

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response

from ..signing import InvalidSignature, verify


def create_app() -> FastAPI:
    app = FastAPI(title="Flaky webhook receiver")
    config: dict = {"failure_rate": 0.0, "latency_ms": 0.0, "secrets": {}}
    seen: set[str] = set()
    events: list[dict] = []
    counters = {"duplicates": 0, "failures_injected": 0, "invalid_signatures": 0, "requests": 0}

    @app.post("/hooks/{name}")
    async def hook(name: str, request: Request):
        counters["requests"] += 1
        body = await request.body()
        secret = config["secrets"].get(name)
        if secret:
            try:
                verify(secret, request.headers, body)
            except InvalidSignature as exc:
                counters["invalid_signatures"] += 1
                return JSONResponse({"error": str(exc)}, status_code=401)
        if config["latency_ms"]:
            await asyncio.sleep(config["latency_ms"] / 1000)
        if random.random() < config["failure_rate"]:
            counters["failures_injected"] += 1
            return JSONResponse({"error": "simulated failure"}, status_code=500)
        msg_id = request.headers.get("webhook-id", "")
        if msg_id in seen:
            counters["duplicates"] += 1  # acknowledge, but don't process twice
            return Response(status_code=204)
        seen.add(msg_id)
        events.append({"hook": name, "id": msg_id, "event": json.loads(body)})
        return Response(status_code=204)

    @app.post("/admin/config")
    async def set_config(request: Request):
        update = await request.json()
        if "secrets" in update:
            config["secrets"].update(update.pop("secrets"))
        config.update(update)
        return {k: v for k, v in config.items() if k != "secrets"}

    @app.post("/admin/reset")
    async def reset():
        seen.clear()
        events.clear()
        for k in counters:
            counters[k] = 0
        config.update({"failure_rate": 0.0, "latency_ms": 0.0, "secrets": {}})
        return {"ok": True}

    @app.get("/admin/received")
    async def received(limit: int = 1000):
        return {"unique": len(seen), **counters, "events": events[-limit:]}

    @app.get("/healthz")
    async def healthz():
        return {"status": "ok"}

    return app
