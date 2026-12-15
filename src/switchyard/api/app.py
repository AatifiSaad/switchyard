"""Public API: jobs, RAG queries, webhook endpoints, dead letters."""

from __future__ import annotations

import asyncio
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, Field, field_validator

from ..auth import Tenant, TenantStore, authenticate
from ..config import Settings, get_settings
from ..db import check_embed_dim, create_pool
from ..errors import ApiError, install_error_handlers
from ..gateway_client import (
    GatewayClient,
    GatewayError,
    GatewayOverloaded,
    GatewayPermanent,
    content_of,
)
from ..log import get_logger, setup_logging
from ..metrics import API_ITEMS_CREATED, API_JOBS_CREATED
from ..signing import generate_secret
from ..telemetry import instrument_fastapi, setup_tracing, tracer
from . import rag
from .jobs import JOB_COLUMNS, JobCreate, create_job, job_view, replay_dead_letter

log = get_logger(__name__)


class RagQuery(BaseModel):
    question: str = Field(min_length=1, max_length=4000)
    k: int = Field(default=4, ge=1, le=20)
    model: str | None = None


class EndpointCreate(BaseModel):
    url: str = Field(max_length=2000)
    event_types: list[str] = Field(default_factory=lambda: ["job.completed"], min_length=1)

    @field_validator("url")
    @classmethod
    def _http_only(cls, v: str) -> str:
        if not v.startswith(("http://", "https://")):
            raise ValueError("url must start with http:// or https://")
        return v


def _gateway_error(exc: GatewayError) -> ApiError:
    headers = {"retry-after": str(int(exc.retry_after or 1))} if isinstance(exc, GatewayOverloaded) else None
    if isinstance(exc, GatewayOverloaded | GatewayPermanent) and exc.status:
        return ApiError(exc.status, exc.code, exc.message, headers)
    return ApiError(502, "gateway_error", exc.message)


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()
    setup_logging(settings.log_level)
    setup_tracing(f"{settings.service_name}-api", settings.otel_endpoint)
    state: dict = {}

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        state["pool"] = await create_pool(settings.database_url, max_size=20)
        await check_embed_dim(state["pool"], settings.embed_dim)
        state["tenants"] = TenantStore(state["pool"])
        state["gateway"] = GatewayClient(settings.gateway_url, settings.internal_token)
        log.info("api started")
        yield
        await state["gateway"].aclose()
        await state["pool"].close()

    app = FastAPI(title="Switchyard API", version="0.1.0", lifespan=lifespan)
    install_error_handlers(app)
    instrument_fastapi(app)

    @app.get("/metrics", include_in_schema=False)
    async def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    async def tenant_of(request: Request) -> Tenant:
        return await authenticate(request, state["tenants"], settings.internal_token)

    # --- jobs ------------------------------------------------------------------------------------
    @app.post("/v1/jobs", status_code=202)
    async def create(body: JobCreate, request: Request):
        tenant = await tenant_of(request)
        key = request.headers.get("idempotency-key")
        job, created = await create_job(state["pool"], settings, tenant.id, body, key)
        if created:
            API_JOBS_CREATED.labels(body.type).inc()
            API_ITEMS_CREATED.labels(body.type).inc(len(body.items))
            return job
        return JSONResponse(job, status_code=200, headers={"x-switchyard-idempotent-replay": "true"})

    @app.get("/v1/jobs")
    async def list_jobs(request: Request, limit: int = Query(20, ge=1, le=200)):
        tenant = await tenant_of(request)
        rows = await state["pool"].fetch(
            f"SELECT {JOB_COLUMNS} FROM jobs WHERE tenant_id = $1 ORDER BY created_at DESC LIMIT $2", tenant.id, limit
        )
        return {"data": [job_view(r) for r in rows]}

    @app.get("/v1/jobs/{job_id}")
    async def get_job(job_id: uuid.UUID, request: Request):
        tenant = await tenant_of(request)
        row = await state["pool"].fetchrow(
            f"SELECT {JOB_COLUMNS} FROM jobs WHERE id = $1 AND tenant_id = $2", job_id, tenant.id
        )
        if row is None:
            raise ApiError(404, "not_found", "No such job.")
        return job_view(row)

    @app.get("/v1/jobs/{job_id}/items")
    async def job_items(job_id: uuid.UUID, request: Request, status: str | None = None,
                        after_seq: int = Query(-1, ge=-1), limit: int = Query(100, ge=1, le=1000)):
        tenant = await tenant_of(request)
        owner = await state["pool"].fetchval("SELECT tenant_id FROM jobs WHERE id = $1", job_id)
        if owner != tenant.id:
            raise ApiError(404, "not_found", "No such job.")
        rows = await state["pool"].fetch(
            """
            SELECT id, seq, status, attempts, generation, output, error, updated_at FROM job_items
            WHERE job_id = $1 AND seq > $2 AND ($3::text IS NULL OR status = $3)
            ORDER BY seq LIMIT $4
            """,
            job_id, after_seq, status, limit,
        )
        data = [
            {"id": str(r["id"]), "seq": r["seq"], "status": r["status"], "attempts": r["attempts"],
             "generation": r["generation"], "output": r["output"], "error": r["error"],
             "updated_at": r["updated_at"].isoformat()}
            for r in rows
        ]
        next_after = data[-1]["seq"] if len(data) == limit else None  # keyset pagination
        return {"data": data, "next_after_seq": next_after}

    # --- RAG -------------------------------------------------------------------------------------
    @app.post("/v1/rag/query")
    async def rag_query(body: RagQuery, request: Request):
        tenant = await tenant_of(request)
        gateway: GatewayClient = state["gateway"]
        with tracer.start_as_current_span("rag.query", attributes={"tenant": tenant.id, "k": body.k}):
            try:
                vector = (await gateway.embed(tenant.id, [body.question], model=settings.embed_model))[0]
                sources = await rag.retrieve(state["pool"], tenant.id, vector, body.k)
                if not sources:
                    return {"answer": rag.ABSTAIN, "citations": [], "sources": [], "abstained": True}
                resp = await gateway.chat(
                    tenant.id, rag.build_messages(body.question, sources),
                    model=body.model or settings.chat_model, temperature=0, max_tokens=400, cache="exact",
                )
            except GatewayError as exc:
                raise _gateway_error(exc) from exc
        answer = content_of(resp)
        cited = rag.parse_citations(answer, len(sources))
        return {
            "answer": answer,
            "abstained": rag.is_abstention(answer),
            "citations": [{"source": n, "doc_id": sources[n - 1]["doc_id"],
                           "chunk_index": sources[n - 1]["chunk_index"]} for n in cited],
            "sources": [{"source": i, "doc_id": s["doc_id"], "chunk_index": s["chunk_index"], "score": s["score"],
                         "content": s["content"]} for i, s in enumerate(sources, start=1)],
            "usage": resp.get("usage"),
            "gateway": resp.get("switchyard"),
        }

    # --- webhooks ----------------------------------------------------------------------------------
    @app.post("/v1/webhook-endpoints", status_code=201)
    async def create_endpoint(body: EndpointCreate, request: Request):
        tenant = await tenant_of(request)
        endpoint_id = uuid.uuid4()
        secret = generate_secret()
        await state["pool"].execute(
            "INSERT INTO webhook_endpoints (id, tenant_id, url, secret, event_types) VALUES ($1, $2, $3, $4, $5)",
            endpoint_id, tenant.id, body.url, secret, body.event_types,
        )
        # The secret is only ever shown here; receivers use it to verify signatures.
        return {"id": str(endpoint_id), "url": body.url, "event_types": body.event_types, "secret": secret}

    @app.get("/v1/webhook-endpoints")
    async def list_endpoints(request: Request):
        tenant = await tenant_of(request)
        rows = await state["pool"].fetch(
            "SELECT id, url, event_types, enabled, created_at FROM webhook_endpoints WHERE tenant_id = $1"
            " ORDER BY created_at", tenant.id,
        )
        return {"data": [{"id": str(r["id"]), "url": r["url"], "event_types": r["event_types"],
                          "enabled": r["enabled"], "created_at": r["created_at"].isoformat()} for r in rows]}

    @app.delete("/v1/webhook-endpoints/{endpoint_id}")
    async def disable_endpoint(endpoint_id: uuid.UUID, request: Request):
        tenant = await tenant_of(request)
        result = await state["pool"].execute(
            "UPDATE webhook_endpoints SET enabled = false WHERE id = $1 AND tenant_id = $2", endpoint_id, tenant.id
        )
        if result.endswith(" 0"):
            raise ApiError(404, "not_found", "No such endpoint.")
        return {"id": str(endpoint_id), "enabled": False}

    @app.get("/v1/webhook-deliveries")
    async def list_deliveries(request: Request, status: str | None = None, limit: int = Query(50, ge=1, le=500)):
        tenant = await tenant_of(request)
        rows = await state["pool"].fetch(
            """
            SELECT id, event_id, endpoint_id, event_type, status, attempts, next_attempt_at, last_status_code,
                   last_error, delivered_at, created_at
            FROM webhook_deliveries WHERE tenant_id = $1 AND ($2::text IS NULL OR status = $2)
            ORDER BY created_at DESC LIMIT $3
            """,
            tenant.id, status, limit,
        )
        return {"data": [
            {k: (str(v) if isinstance(v, uuid.UUID) else (v.isoformat() if hasattr(v, "isoformat") else v))
             for k, v in dict(r).items()} for r in rows
        ]}

    # --- dead letters -------------------------------------------------------------------------------
    @app.get("/v1/dead-letters")
    async def list_dead_letters(request: Request, kind: str | None = None, include_replayed: bool = False,
                                limit: int = Query(50, ge=1, le=500)):
        tenant = await tenant_of(request)
        rows = await state["pool"].fetch(
            """
            SELECT id, kind, ref_id, reason, payload, created_at, replayed_at FROM dead_letters
            WHERE tenant_id = $1 AND ($2::text IS NULL OR kind = $2) AND ($3 OR replayed_at IS NULL)
            ORDER BY id DESC LIMIT $4
            """,
            tenant.id, kind, include_replayed, limit,
        )
        return {"data": [
            {"id": r["id"], "kind": r["kind"], "ref_id": r["ref_id"], "reason": r["reason"], "payload": r["payload"],
             "created_at": r["created_at"].isoformat(),
             "replayed_at": r["replayed_at"].isoformat() if r["replayed_at"] else None}
            for r in rows
        ]}

    @app.post("/v1/dead-letters/{dead_letter_id}/replay")
    async def replay(dead_letter_id: int, request: Request):
        tenant = await tenant_of(request)
        return await replay_dead_letter(state["pool"], settings, tenant.id, dead_letter_id)

    # --- health ----------------------------------------------------------------------------------------
    @app.get("/healthz")
    async def healthz():
        return {"status": "ok"}

    @app.get("/readyz")
    async def readyz():
        try:
            await asyncio.wait_for(state["pool"].fetchval("SELECT 1"), 2)
        except Exception as exc:
            return JSONResponse({"status": "not ready", "error": str(exc)}, status_code=503)
        return {"status": "ready"}

    return app
