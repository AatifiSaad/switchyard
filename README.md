# Switchyard

**A reliable LLM platform:** an OpenAI-compatible gateway that fails over between model providers,
enforces per-tenant token budgets and caches answers, plus a Kafka-backed job system for large
batches of AI work (RAG ingestion, summarization, structured extraction) that loses nothing when
processes crash, and signed webhooks when work is done.

The interesting part is what happens when things break. A chaos test kills workers, the relay
and the dispatcher, takes the primary provider down and drops webhooks, then proves in Postgres
that no work was lost or counted twice.

```mermaid
flowchart LR
  C[Clients] -->|OpenAI-compatible API| GW[LLM gateway]
  C -->|jobs, RAG, webhooks| API[API]
  GW <--> R[(Redis<br/>token buckets, exact cache,<br/>idempotency, spend)]
  GW <--> PG[(Postgres + pgvector)]
  GW -->|failover chain,<br/>circuit breakers| P[Anthropic / OpenAI / Ollama]
  API -->|one transaction:<br/>job + items + outbox| PG
  PG -->|outbox| RL[Relay<br/>leader-elected]
  RL --> K[[Kafka]]
  K -->|job items| W[Workers<br/>AIMD backpressure]
  W -->|internal token| GW
  W -->|results, chunks,<br/>job.completed| PG
  K -->|events| D[Webhook dispatcher]
  D -->|HMAC-signed,<br/>retried, DLQ| H[Customer endpoints]
```

## What's inside

| Area | What it does | Where |
|---|---|---|
| Failover routing | Ordered provider chains, per-target circuit breakers (closed/open/half-open), failover only before the first streamed token | `gateway/router.py` |
| Token rate limiting | Per-tenant token bucket in Redis Lua; reserve `prompt + max_tokens`, reconcile with real usage | `gateway/ratelimit.py` |
| Caching | Exact cache (Redis) + semantic cache (pgvector), tenant-scoped, threshold chosen by a sweep | `gateway/cache.py`, `evals/cache_sweep.py` |
| Idempotency | `Idempotency-Key` on chat calls and job submission: retries return the first answer, never bill twice | `gateway/idempotency.py`, `api/jobs.py` |
| Cost control | Per-model pricing, monthly budgets (402), spend per tenant | `gateway/usage.py` |
| Transactional outbox | Job + items + messages committed atomically; relay publishes with Postgres advisory-lock leader election | `api/jobs.py`, `relay.py` |
| Event bus | Kafka (Redpanda / MSK) or Redis Streams behind one interface; offset watermarking for concurrent consumers | `bus/` |
| Workers | Exactly-once *effects* on at-least-once delivery, AIMD concurrency, separate retry budgets for overload vs errors, poison detection | `worker/` |
| Dead letters | Everything that exhausts retries is parked with a reason and can be replayed through the API | `api/jobs.py` |
| Webhooks | Standard Webhooks signatures, lease-based scheduling, backoff with jitter, per-endpoint breakers, SSRF guard | `dispatcher.py`, `signing.py` |
| RAG | Sentence-aware chunking, incremental re-embedding by content hash, citations, abstention | `api/rag.py`, `worker/handlers.py` |
| Evals | 36-question golden set, 8 metrics, CI quality gate; optional LLM-as-judge | `evals/` |
| Observability | Prometheus metrics, Grafana dashboard as code, OpenTelemetry traces across HTTP and Kafka, SLO burn-rate alerts | `metrics.py`, `config/` |
| Deployment | Docker Compose, Kubernetes (kustomize, HPA, PDB, hardened pods), Terraform for EKS + RDS + ElastiCache + MSK | `k8s/`, `terraform/aws/` |

Design decisions, trade-offs and failure modes: **[docs/design.md](docs/design.md)**.

## Results

Measured on a 2-vCPU development machine with every service, Postgres, Redis and the load
generator sharing the CPU, using the Redis Streams bus and the fake providers. They show
correctness under failure, not production throughput.

**Chaos test** (`chaos/run_chaos.py`, full output in [docs/results](docs/results/chaos-run.txt)):
1,200 job items (30 jobs × 40) processed while 26 workers were SIGKILLed, the relay and the
dispatcher were killed once each, the primary provider was down for 8 s, the providers injected
310 errors (210 × 500, 94 × 429, 6 × 503), and the webhook receiver rejected 30% of deliveries.

| Invariant | Result |
|---|---|
| Items completed | 1,200 / 1,200 (none dead-lettered) |
| Items redelivered after a crash | 59, each processed and counted exactly once |
| Job counters match item rows | 30 / 30 jobs |
| `job.completed` webhooks received | 30 / 30 (45 attempts: 15 deliveries were dropped and retried) |

**RAG evals** (`evals/run_evals.py`, deterministic CI baseline with the fake model,
[report](docs/results/evals-report.md)):
retrieval recall@4 1.00 · MRR 0.96 · answer accuracy 1.00 · citation precision 1.00 ·
abstention on unanswerable questions 1.00 · faithfulness 1.00.

**Semantic cache sweep** (`evals/cache_sweep.py`): with the CI embedder, "How much does the Plus
plan cost per month?" vs "...per year?" scores 0.83 cosine similarity, so a 0.80 threshold would
return the wrong answer. The sweep recommends the lowest threshold with no wrong hits, plus a
margin.

**Gateway load** (`loadtest/loadgen.py`, 50 concurrent clients, one gateway process, fake
provider at 20 ms, [details](docs/results/load-test.md)): 191 req/s with caching off (p50 189 ms),
292 req/s with exact caching and 30% repeated prompts (p50 108 ms), 146 req/s with semantic caching
on (an extra embedding call and vector query per miss, which only pays off against real model
latency). Every request succeeded. One Python process saturates one core; the gateway is stateless
and scales with replicas.

**Tests**: 67 unit tests, 11 integration tests against the running stack.

## Quick start

Requires Docker (Docker Desktop on Windows and macOS). No API keys needed: two fake providers with
fault injection stand in for real ones. The commands below work in PowerShell, Terminal or any shell;
the `curl` examples further down need a Unix-style shell (on Windows: WSL or Git Bash).

```bash
docker compose up -d --build        # first run downloads images and builds: ~3-5 min
docker compose run --rm smoke       # 16 end-to-end checks, prints PASS/FAIL for each
```

| | |
|---|---|
| Gateway (OpenAI-compatible) | http://localhost:8000 |
| API (jobs, RAG, webhooks) | http://localhost:8080/docs |
| Grafana dashboard | http://localhost:3000 |
| Jaeger traces | http://localhost:16686 |
| Fake provider fault controls | http://localhost:9001/admin/faults, :9002 |
| Webhook receiver log | http://localhost:9100/admin/received |

Demo API keys: `sk-acme-demo` (normal), `sk-tiny-demo` (600 tokens/min), `sk-broke-demo` ($0 budget).

### Try it

```bash
# A chat completion, then the same request again (exact cache hit), then a paraphrase (semantic hit)
for q in "How do I reset my password?" "How do I reset my password?" "how can I reset my password"; do
  curl -s localhost:8000/v1/chat/completions -H 'authorization: Bearer sk-acme-demo' \
    -H 'content-type: application/json' \
    -d "{\"model\":\"chat-default\",\"temperature\":0,\"messages\":[{\"role\":\"user\",\"content\":\"$q\"}]}" \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["switchyard"])'
done

# Take the primary provider down and watch requests fail over, then the circuit open
curl -s -XPOST localhost:9001/admin/faults -d '{"outage": true}'
curl -s localhost:8000/v1/chat/completions -H 'authorization: Bearer sk-acme-demo' \
  -H 'x-switchyard-cache: off' -H 'content-type: application/json' \
  -d '{"model":"chat-default","messages":[{"role":"user","content":"hi"}]}' -D - -o /dev/null | grep switchyard
curl -s localhost:8000/v1/status -H 'authorization: Bearer sk-acme-demo'
curl -s -XPOST localhost:9001/admin/reset

# Ingest two documents, then ask questions with citations
curl -s localhost:8080/v1/jobs -H 'authorization: Bearer sk-acme-demo' -H 'content-type: application/json' -d '{
  "type": "ingest",
  "items": [
    {"doc_id": "retention.md", "text": "Deleted notes stay in the trash for 30 days. Admins can restore them."},
    {"doc_id": "regions.md", "text": "EU customer data is stored in Frankfurt. US data is stored in Oregon."}]}'
sleep 2
curl -s localhost:8080/v1/rag/query -H 'authorization: Bearer sk-acme-demo' -H 'content-type: application/json' \
  -d '{"question": "Where is EU customer data stored?"}' | python3 -m json.tool

# Register a webhook, run a summarize job, and see the signed delivery arrive
curl -s localhost:8080/v1/webhook-endpoints -H 'authorization: Bearer sk-acme-demo' \
  -H 'content-type: application/json' -d '{"url": "http://receiver:9100/hooks/demo"}'
curl -s localhost:8080/v1/jobs -H 'authorization: Bearer sk-acme-demo' -H 'idempotency-key: demo-1' \
  -H 'content-type: application/json' \
  -d '{"type":"summarize","items":[{"text":"Kafka is a log. It is durable."},{"text":"Redis is fast. It is in memory."}]}'
sleep 3 && curl -s localhost:9100/admin/received | python3 -m json.tool | head -30
```

### Use real models

```bash
cp .env.example .env                                  # add ANTHROPIC_API_KEY and/or OPENAI_API_KEY
cp config/models.real.example.yaml config/models.real.yaml   # check model names and prices
SY_MODELS_CONFIG=config/models.real.yaml docker compose up -d
```

Providers without a key are skipped in every failover chain. Ollama works too (free, local).
Keep the default `SY_EMBED_DIM=256` with `text-embedding-3-small` (it supports `dimensions`), or
use a fresh database when changing the embedding size.

## Testing

```bash
make install         # pip install -e ".[dev]"
make test            # unit tests (breakers, AIMD, offsets, Lua scripts, providers, router, bus...)
make it              # integration tests against the running stack
make evals           # RAG quality gate
make sweep           # semantic cache threshold sweep
make chaos           # kill processes + inject faults, then verify invariants
make load            # gateway load test (k6 scripts in loadtest/k6)
```

CI (`.github/workflows/ci.yml`) runs lint and unit tests, validates the Kubernetes overlays and
Terraform, then starts the full stack on Kafka and runs the integration tests, the eval gate and
a chaos run.

No Docker? `scripts/native/up.sh` runs every service as a local process (needs Postgres with
pgvector and Redis; uses the Redis Streams bus).

## Deploy

* **Kubernetes (local)**: `kind create cluster && docker build -t switchyard:dev . && kind load docker-image switchyard:dev && kubectl apply -k k8s/overlays/kind`
* **AWS**: [terraform/aws/README.md](terraform/aws/README.md) creates EKS, RDS Postgres (pgvector),
  ElastiCache, MSK and ECR, then deploys with `k8s/overlays/aws`. It bills by the hour, so destroy it
  after your demo.

## Project layout

```
src/switchyard/
  gateway/        app, router (failover + breakers), providers (OpenAI-compatible, Anthropic),
                  rate limiter (Lua), caches, idempotency, usage/budgets, model registry
  api/            jobs (outbox), RAG, webhooks, dead-letter replay
  bus/            Kafka + Redis Streams consumers, offset tracking
  worker/         item processing, handlers (ingest, summarize, extract)
  relay.py        outbox -> bus, leader election
  dispatcher.py   webhook fan-out and delivery
  resilience.py   circuit breaker, AIMD limiter, backoff
  testing/        fault-injecting fake provider, flaky webhook receiver, lexical embedder
evals/            corpus, golden set, eval runner, cache threshold sweep
chaos/            chaos test
loadtest/         Python load generator + k6 scripts
config/           model routing, Prometheus, alerts, Grafana dashboard
k8s/              kustomize base + kind/aws overlays
terraform/aws/    VPC, EKS, RDS, ElastiCache, MSK, ECR
```

## Limitations and next steps

* Built to learn how these systems work. In production I'd evaluate Temporal for the job
  pipeline and an existing gateway (LiteLLM, Bifrost) before building one.
* Circuit breaker state is per gateway replica; budgets are a soft cap (concurrent requests can
  overshoot slightly). Both trade-offs are explained in the design doc.
* Next: hybrid retrieval (BM25 + vectors) with reranking, KEDA autoscaling on consumer lag,
  MSK IAM auth, KMS-encrypted webhook secrets, priority lanes for interactive vs batch traffic.

## License

MIT
