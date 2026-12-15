# Switchyard design

This document explains how the system works, why it is built this way, and what happens when
parts of it fail. Section 9 lists the failure modes with the test that demonstrates each one.

## 1. Goals

* One OpenAI-compatible API in front of several model providers, with automatic failover.
* Fair use between tenants: rate limits in **tokens**, monthly budgets, and cost attribution.
* Large batch AI work (ingest 50K documents, extract fields from 10K invoices) that survives
  crashes, deploys and provider outages, with no lost or double-processed items.
* Retrieval-augmented answers with citations, and a quality gate that catches regressions.
* Reliable, signed webhooks when work finishes.

Non-goals: training or hosting models, a UI, multi-region active-active.

**SLOs (targets)**: 99.5% of gateway requests succeed (non-5xx) over 30 days; job items
complete within 15 minutes at the 99th percentile; webhooks delivered within 5 minutes at p99
when the receiver is healthy. Alert rules for these live in `config/alerts.yml`.

## 2. Components

| Component | Responsibility | State |
|---|---|---|
| Gateway | Auth, budgets, token rate limits, caching, routing/failover, streaming, cost metering | Redis, Postgres (semantic cache, usage log) |
| API | Jobs, RAG queries, webhook endpoints, dead-letter replay | Postgres |
| Relay | Publishes outbox rows to the event bus (leader-elected) | Postgres advisory lock |
| Workers | Process job items with backpressure; write results and completion events | Postgres |
| Dispatcher | Fans events out to webhook endpoints, delivers with retries | Postgres |
| Event bus | Kafka (Redpanda locally, MSK on AWS) or Redis Streams | Broker |

Every service is stateless; all state lives in Postgres, Redis or the bus, so any instance can
be killed at any time. The chaos test does exactly that.

## 3. The gateway request path

```
auth -> idempotency -> budget -> reserve tokens -> exact cache -> semantic cache
     -> router (failover + breakers) -> reconcile tokens -> record cost -> store caches
```

### 3.1 Token-based rate limiting, reserve then reconcile

A request can cost 50 tokens or 50,000, so requests per second says little about load on the
providers. Each tenant has a token bucket in Redis (`burst_tokens` capacity, refilled at
`tokens_per_minute / 60` per second).

The output length is unknown before the call, so the gateway **reserves**
`estimated_prompt_tokens + max_tokens`, then **reconciles** with the real usage from the
response. That's usually a refund. If usage exceeds the reservation the bucket goes negative
and the tenant waits longer next time ("debt"). Both steps are Lua scripts, so the
read-modify-write is atomic, and they use Redis `TIME` so gateway replicas with skewed clocks
agree. A request whose reservation exceeds the bucket's capacity gets a 400, because it could
never succeed.

Trade-off: the ~4 characters/token estimate over-reserves for code and under-reserves for some
languages. Reconciliation corrects the balance either way; only short-term admission is
affected. A provider-specific tokenizer would be tighter but couples the gateway to model
families.

### 3.2 Caching

| Layer | Key | Hits when | Cost |
|---|---|---|---|
| Exact (Redis) | hash(tenant, model, all messages, sampling params) | byte-identical request | one Redis GET |
| Semantic (pgvector) | context_hash (everything but the last user message) + embedding of the last user message | same context, paraphrased question, cosine >= threshold | one embedding call + one vector query per miss |

Rules that keep caching correct:

* Only `temperature == 0` requests are cached. With sampling, the caller asked for variety.
* Entries are **scoped per tenant**; one customer never receives another's answer.
* Only the final user turn is compared semantically; the system prompt and earlier turns must
  match exactly.
* **Templated prompts opt out of semantic matching** (`x-switchyard-cache: exact`). For RAG and
  extraction prompts the shared template dominates the embedding: two extraction prompts for
  different documents scored 0.84 cosine with the test embedder, and a real semantic embedder
  would likely push them over the threshold. A hit there would return the wrong document's
  data. Workers and the RAG endpoint therefore use exact-only caching.
* The threshold is chosen with data: `evals/cache_sweep.py` measures wrong hits ("enable SSO"
  vs "disable SSO", "cost per month" vs "per year") against missed paraphrases for each
  threshold. Thresholds don't transfer between embedding models; re-run the sweep when you
  change one.

The measured cost: against a 20 ms fake provider, adding the semantic layer reduced
throughput (one extra embedding call plus two queries per miss). Against real models that take
0.5 to 5 s per call, an embedding call costs a small fraction of a single cache hit's savings.
Whether it pays off depends on the hit rate of your traffic; measure it (Grafana: cache lookups).

### 3.3 Routing, failover and circuit breakers

A model name (`chat-default`) maps to an ordered list of targets (provider + model): the
failover chain. For each request the router walks the chain:

* **Retryable** errors (429, 5xx, timeouts, connection errors) go to the next target.
* **Request errors** (400, 413, 422) stop immediately: the request would fail everywhere.
* **Provider configuration errors** (401, 403, 404: bad key, model not enabled) fail over,
  because another provider may well be configured correctly.

Each target has a **circuit breaker**: 5 consecutive failures open it, open targets are skipped
without a call (no timeout paid), and after 15 s one probe request is let through
(half-open). The breaker state is per process; with N replicas the cost is up to N × 5 failed
calls per incident, which avoids a Redis round-trip on every call.

**One retry layer per hop.** The gateway fails over across *different* targets but never
retries the same one within a request; workers retry with backoff. Retrying at every layer
multiplies: 3 layers × 3 retries turns one failure into 27 calls, exactly when the provider is
already struggling.

**Embedding routes may only fail over between providers serving the same model.** Vectors from
different models live in different spaces; failing over from model A to model B would silently
write incomparable vectors into the index. The registry refuses such configs at startup.

### 3.4 Streaming

Failover is allowed only **until the first token**. After the client has received part of an
answer, switching providers would glue two different half-answers together. A mid-stream
failure is reported in-stream as an error event, the breaker records it, and token accounting
settles in a background task (the stream generator may be cancelled when a client
disconnects, so it can't await reliably).

### 3.5 Idempotency

Chat completions accept `Idempotency-Key` (Stripe semantics): a retry returns the stored first
response instead of a new, different, separately billed one. A concurrent duplicate gets 409;
the same key with a different body gets 422; a failed request releases the key. Workers send
`item:{id}:g{generation}:{step}` so a crash-and-retry never double-bills, while a dead-letter
replay (generation + 1) deliberately asks again.

## 4. The async pipeline

### 4.1 Transactional outbox

`POST /v1/jobs` writes the job, its items and one outbox row per item **in one Postgres
transaction**. Publishing directly to Kafka from the API would be a dual write: a crash
between the commit and the publish would leave a job that never runs, and the reverse order
would leave messages for a job that doesn't exist.

The **relay** publishes outbox rows in id order and marks them published only after the broker
acknowledged them. A crash between the ack and the UPDATE republishes those rows, so the bus is
**at-least-once** and every consumer is idempotent.

**Leader election**: every relay replica tries `pg_try_advisory_lock`; the winner publishes and
the rest stand by. The lock belongs to the database session, so when the leader dies its
connection drops, the lock is released, and a standby takes over within ~2 s. No ZooKeeper or
etcd needed, because Postgres is already there.

### 4.2 Event bus: Kafka or Redis Streams

Both backends implement the same contract (at-least-once, acknowledge after the handler
finishes, bounded concurrency):

| | Kafka | Redis Streams |
|---|---|---|
| Progress tracking | one committed offset per partition | per-message XACK |
| Concurrent processing | offsets finish out of order, so commit only up to the lowest in-flight offset (`OffsetTracker`) | no watermark needed |
| Crash recovery | uncommitted offsets are redelivered after a rebalance | XAUTOCLAIM takes over messages idle too long |
| Backpressure | pause all partitions but keep polling (stay in the group) | simply don't read |
| Durability | replicated log (acks=all, idempotent producer) | AOF + replication; weaker |
| Ops weight | heavier (MSK, Redpanda) | Redis you already run |

Kafka is the production choice. Redis Streams exists for small deployments and was used to run
the end-to-end and chaos tests in an environment without container images.

### 4.3 Workers: exactly-once *effects* on at-least-once delivery

The bus may deliver an item twice (crash, rebalance, relay retry). Correctness comes from the
database:

1. **Claim**: `UPDATE job_items SET status='running' WHERE status IN ('pending','running')`.
   An item that already finished is skipped (counted in `sy_worker_duplicate_deliveries_total`).
2. **Process** with gateway idempotency keys (no double billing on retry).
3. **Finalize**: `UPDATE ... WHERE status='running'` in the same transaction as the job's
   counter update. If two deliveries race, only one finalize matches; counters can't double
   count.
4. The transaction that finalizes a job's **last** item also writes `job.completed` to the
   outbox. The `jobs` row lock serializes counter updates, so exactly one transaction sees
   `succeeded + failed == total`.

**Poison items**: `attempts` counts claims. An item claimed more than `worker_max_deliveries`
times (it keeps crashing its worker) is failed instead of looping forever.

### 4.4 Backpressure: AIMD

Each worker's concurrency limit follows additive-increase/multiplicative-decrease, like TCP:
+1/limit per success (about +1 per window), ×0.5 on a 429/503 overload signal, with a 2 s
cooldown so one burst of 429s from in-flight requests counts as one congestion event. The
Grafana panel "Worker concurrency (AIMD)" shows the sawtooth.

### 4.5 Two retry budgets

The first chaos run lost 5 of 1,200 items to the dead-letter queue: two had hit the tenant's own
token limit, three had arrived while every provider was failing. Both are "slow down" signals,
not failures. The worker now uses:

* **Overload (429/503)**: back off honouring Retry-After, shrink concurrency, keep trying for up
  to `worker_overload_budget_s` (5 min). Short outages are absorbed.
* **Transient errors (5xx, timeouts)**: at most `worker_item_attempts` (5) tries.
* **Permanent errors (400, 402 budget exceeded)**: fail now.

After the change the same chaos test finished 1,200/1,200.

### 4.6 Dead letters and replay

Anything that exhausts its retries (job items, webhook deliveries, bus messages that keep
crashing a handler) lands in `dead_letters` with the reason and payload. `POST
/v1/dead-letters/{id}/replay` re-enqueues it through the outbox, fixes the job counters, and
bumps the item's `generation`. Replayed items get new idempotency keys and bypass the cache: the
cached answer may be the bad one that made the item fail. The job then emits a second
`job.completed` event with its new status.

## 5. Webhooks

* **Fan-out**: the dispatcher consumes `job.completed` events and inserts one delivery row per
  subscribed endpoint (`UNIQUE(event_id, endpoint_id)` makes redelivered events harmless).
* **Leases instead of locks**: claiming a delivery pushes `next_attempt_at` 30 s ahead. If the
  dispatcher dies mid-request, the lease expires and any dispatcher retries it. No lock is held
  during the HTTP call and no coordinator is needed.
* **Retries**: exponential backoff with equal jitter (a guaranteed minimum gap), 8 attempts, then
  dead letter. `410 Gone` disables the endpoint immediately.
* **Per-endpoint circuit breaker and concurrency cap**: one broken customer endpoint can't eat
  the dispatcher's capacity, and a down endpoint is skipped without burning attempts.
* **Signatures**: Standard Webhooks (`webhook-id`, `webhook-timestamp`, HMAC-SHA256
  `webhook-signature`). Receivers de-duplicate on `webhook-id` and reject old timestamps.
* **Ordering is not guaranteed**, as with Stripe: strict per-endpoint order would require
  head-of-line blocking, so one failing event would stall every later one. Payloads carry
  `created_at`.
* **SSRF**: deliveries to private, loopback and link-local addresses are refused. Known gap:
  httpx re-resolves DNS when connecting (rebinding). Production fix: pin the resolved IP, or
  send webhooks through an egress proxy.

## 6. RAG

* **Chunking**: sentence-aware packing up to 800 characters with a one-sentence overlap, so a
  fact on a boundary is still retrievable.
* **Re-ingestion is incremental**: each chunk stores a content hash; only changed chunks are
  re-embedded. A second eval run embedded 0 of 8 chunks.
* **Retrieval**: pgvector HNSW with cosine distance, filtered by tenant. HNSW applies filters
  after the graph search, so for small tenants in a big shared index `ef_search` is raised to
  100. At scale: per-tenant partial indexes for large tenants, or pgvector 0.8 iterative scans.
* **Answering**: numbered sources, inline `[n]` citations, citations to non-existent sources are
  dropped, and the model must say "I don't know based on the provided documents" when the
  sources don't contain the answer.

## 7. Evaluation

`evals/run_evals.py` ingests a small fictional help-center corpus and asks 36 questions
(32 answerable, 4 unanswerable). Metrics:

| Metric | Meaning |
|---|---|
| retrieval_recall_at_k | an expected document is among the top k sources |
| mrr | how high the first correct source ranks |
| answer_accuracy | answer contains every required fact and didn't abstain |
| citation_coverage / precision | answers cite sources, and the cited sources are the right ones |
| abstention_accuracy | unanswerable questions get "I don't know" |
| false_abstention_rate | answerable questions wrongly refused |
| faithfulness | answer sentences are supported by the retrieved sources |

CI runs it against the deterministic fake model and lexical embeddings (free, identical on
every run) and fails the build if a metric crosses `evals/thresholds.yaml`. With real models,
run it with `--judge-model` to use an LLM judge for faithfulness, and re-baseline the
thresholds deliberately.

## 8. Data model (Postgres)

`tenants` (hashed API keys, limits) · `jobs` (counters, status, idempotency key) · `job_items`
(input, output, attempts, generation) · `outbox` · `chunks` (pgvector) · `semantic_cache`
(pgvector) · `webhook_endpoints` · `webhook_deliveries` · `dead_letters` · `usage_log`.
See `src/switchyard/migrations/001_init.sql`.

## 9. Failure modes

| Failure | What happens | Shown by |
|---|---|---|
| Primary provider down | requests fail over; breaker opens after 5 failures; later calls skip it at no cost; half-open probe after 15 s | integration test, chaos test, curl demo |
| All providers down | gateway returns 503 + Retry-After; workers back off for up to 5 min, then dead-letter | integration test (short outage absorbed) |
| Model output unusable (invalid JSON after repair) | item fails permanently, dead letter with reason; replay bypasses the cache and asks again | integration test (dead letters + replay) |
| Provider 429s | failover; if all are limiting, 429 + Retry-After upstream; workers halve concurrency | chaos test (94 injected 429s) |
| Stream cut mid-answer | in-stream error event, breaker failure, tokens settled; no silent provider switch | unit test, curl demo |
| Worker SIGKILLed mid-item | message redelivered; claim/finalize guards prevent double work and double counting | chaos test (26 kills, 59 redeliveries, 0 double counts) |
| Relay killed | standby takes the advisory lock; unacknowledged rows republished; consumers de-duplicate | chaos test |
| Dispatcher killed | leases expire, deliveries retried; receiver de-duplicates on webhook-id | chaos test |
| Webhook endpoint failing | backoff + per-endpoint breaker; dead letter after 8 attempts; replayable | chaos test (receiver failing 30%) |
| Client retries a chat call | Idempotency-Key replays the first answer | integration test |
| Model returns invalid JSON | one repair round-trip, then a permanent failure with the reason | curl demo (bad_json_rate=1.0) |
| Tenant floods the gateway | token bucket rejects with 429 + Retry-After; other tenants unaffected | integration test |
| Tenant out of budget | 402; workers fail the item permanently (no retry storm) | integration test |
| Redis down | gateway can't rate-limit or check budgets: requests fail (fail-closed). Alternative: fail open with per-replica limits | — |
| Postgres down | API and workers stop; handlers retry with backoff, then park messages; nothing is acknowledged that wasn't committed | — |

## 10. Scaling: what breaks first

* **Gateway**: stateless. One process saturated one core at ~190-290 req/s against the fake
  provider; scale with replicas (HPA on CPU). At real model latencies the bottleneck is
  provider rate limits, not the gateway.
* **Workers**: horizontal up to the topic's partition count (12). Scale on consumer lag (KEDA),
  not CPU: workers are I/O-bound.
* **Postgres** is the first real limit. The outbox and job_items tables see heavy updates;
  partition `outbox` by time and drop old partitions instead of DELETE; move `usage_log` to a
  columnar store; add a read replica for RAG queries; at 10M+ chunks, consider a dedicated
  vector store or partitioning `chunks` by tenant.
* **Relay**: a single leader publishes about as fast as Postgres can hand it rows. Beyond that,
  shard the outbox by key range with one leader per shard, or use CDC (Debezium) on the WAL.
* **Semantic cache**: the table grows with traffic; TTL plus periodic purge today. At scale, a
  dedicated vector index per tenant or skipping semantic caching for low-hit tenants.
* **Metrics cardinality**: `tenant` labels are fine for dozens of tenants, not thousands.

## 11. Security

* API keys stored as SHA-256 hashes; shown once at creation.
* Internal calls use a shared token plus `X-Switchyard-Tenant`; services never hold tenant keys.
  Production: mTLS or workload identity instead of a shared secret.
* Tenant isolation is enforced in every query (`WHERE tenant_id = $1`) and in cache keys. A
  database-level guard would be Postgres row-level security.
* Webhook secrets are stored in plain text; encrypt them with KMS (envelope encryption).
* Containers run as non-root with read-only filesystems and no Linux capabilities.
* Prompts and outputs are stored (job items, caches). Add retention policies and PII redaction
  at the gateway before using real customer data.

## 12. Alternatives considered

* **Temporal / durable execution instead of outbox + bus + workers.** Temporal gives
  retries, timers and exactly-once workflow state out of the box. It would be the pragmatic
  choice in a company. Building the primitives shows how they work, which is the point here.
* **Celery / RQ.** Simpler, but at-least-once semantics, backpressure and visibility are harder
  to reason about, and the broker isn't a durable log you can replay.
* **LiteLLM / Bifrost / Portkey as the gateway.** Production-ready options with the same core
  ideas (failover, caching, budgets). This gateway exists to learn the internals; the README
  says so.
* **Vector database (Qdrant, pgvector alternatives).** pgvector keeps vectors transactional with
  the rest of the data (chunk upsert + metadata in one transaction) and is enough at this size.
