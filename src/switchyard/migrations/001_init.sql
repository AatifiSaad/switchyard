-- Switchyard schema. {{EMBED_DIM}} is replaced with SY_EMBED_DIM by the migration runner.

CREATE EXTENSION IF NOT EXISTS vector;

-- Tenants and their limits. API keys are stored only as SHA-256 hashes.
CREATE TABLE tenants (
    id                  text PRIMARY KEY,
    name                text NOT NULL,
    api_key_hash        text NOT NULL UNIQUE,
    tokens_per_minute   integer NOT NULL DEFAULT 60000,
    burst_tokens        integer NOT NULL DEFAULT 120000,
    monthly_budget_usd  numeric(12, 4) NOT NULL DEFAULT 50,
    created_at          timestamptz NOT NULL DEFAULT now()
);

-- A job is a batch of independent items (documents to ingest, texts to summarize...).
CREATE TABLE jobs (
    id               uuid PRIMARY KEY,
    tenant_id        text NOT NULL REFERENCES tenants (id),
    idempotency_key  text,
    request_hash     text NOT NULL,
    type             text NOT NULL CHECK (type IN ('ingest', 'summarize', 'extract')),
    status           text NOT NULL DEFAULT 'queued'
                     CHECK (status IN ('queued', 'running', 'succeeded', 'partial', 'failed')),
    params           jsonb NOT NULL DEFAULT '{}',
    total_items      integer NOT NULL CHECK (total_items > 0),
    succeeded_items  integer NOT NULL DEFAULT 0,
    failed_items     integer NOT NULL DEFAULT 0,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    completed_at     timestamptz,
    UNIQUE (tenant_id, idempotency_key),
    CHECK (succeeded_items + failed_items <= total_items)
);
CREATE INDEX jobs_tenant_created ON jobs (tenant_id, created_at DESC);

CREATE TABLE job_items (
    id          uuid PRIMARY KEY,
    job_id      uuid NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    seq         integer NOT NULL,
    input       jsonb NOT NULL,
    status      text NOT NULL DEFAULT 'pending'
                CHECK (status IN ('pending', 'running', 'succeeded', 'failed')),
    attempts    integer NOT NULL DEFAULT 0,  -- deliveries claimed (crash-safe poison detection)
    generation  integer NOT NULL DEFAULT 0,  -- bumped on dead-letter replay; part of idempotency keys
    output      jsonb,
    error       text,
    updated_at  timestamptz NOT NULL DEFAULT now(),
    UNIQUE (job_id, seq)
);
CREATE INDEX job_items_job_status ON job_items (job_id, status);

-- Transactional outbox: rows are written in the same transaction as the state change,
-- then published to the event bus by the relay. No dual-write problem.
CREATE TABLE outbox (
    id            bigserial PRIMARY KEY,
    topic         text NOT NULL,
    key           text NOT NULL,
    payload       jsonb NOT NULL,
    headers       jsonb NOT NULL DEFAULT '{}',
    created_at    timestamptz NOT NULL DEFAULT now(),
    published_at  timestamptz
);
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

-- RAG index.
CREATE TABLE chunks (
    id            bigserial PRIMARY KEY,
    tenant_id     text NOT NULL REFERENCES tenants (id),
    doc_id        text NOT NULL,
    chunk_index   integer NOT NULL,
    content       text NOT NULL,
    content_hash  text NOT NULL,
    metadata      jsonb NOT NULL DEFAULT '{}',
    embedding     vector({{EMBED_DIM}}) NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, doc_id, chunk_index)
);
CREATE INDEX chunks_embedding_hnsw ON chunks USING hnsw (embedding vector_cosine_ops);

-- Semantic cache: the last user message is matched by meaning; everything else
-- (model, parameters, earlier turns) must match exactly via context_hash.
CREATE TABLE semantic_cache (
    id            bigserial PRIMARY KEY,
    tenant_id     text NOT NULL,
    context_hash  text NOT NULL,
    prompt        text NOT NULL,
    embedding     vector({{EMBED_DIM}}) NOT NULL,
    response      jsonb NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    expires_at    timestamptz NOT NULL
);
CREATE INDEX semantic_cache_lookup ON semantic_cache (tenant_id, context_hash, expires_at);

-- Webhooks.
CREATE TABLE webhook_endpoints (
    id           uuid PRIMARY KEY,
    tenant_id    text NOT NULL REFERENCES tenants (id),
    url          text NOT NULL,
    secret       text NOT NULL,  -- encrypt at rest in production (KMS); see docs/design.md
    event_types  text[] NOT NULL DEFAULT '{job.completed}',
    enabled      boolean NOT NULL DEFAULT true,
    created_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX webhook_endpoints_tenant ON webhook_endpoints (tenant_id) WHERE enabled;

CREATE TABLE webhook_deliveries (
    id                uuid PRIMARY KEY,
    event_id          uuid NOT NULL,
    endpoint_id       uuid NOT NULL REFERENCES webhook_endpoints (id),
    tenant_id         text NOT NULL,
    event_type        text NOT NULL,
    payload           jsonb NOT NULL,
    status            text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'succeeded', 'dead')),
    attempts          integer NOT NULL DEFAULT 0,
    next_attempt_at   timestamptz NOT NULL DEFAULT now(),
    last_status_code  integer,
    last_error        text,
    created_at        timestamptz NOT NULL DEFAULT now(),
    delivered_at      timestamptz,
    UNIQUE (event_id, endpoint_id)
);
CREATE INDEX webhook_deliveries_due ON webhook_deliveries (next_attempt_at) WHERE status = 'pending';

-- Anything that exhausted its retries ends up here and can be replayed through the API.
CREATE TABLE dead_letters (
    id           bigserial PRIMARY KEY,
    kind         text NOT NULL CHECK (kind IN ('job_item', 'webhook', 'message')),
    ref_id       text NOT NULL,
    tenant_id    text,
    reason       text NOT NULL,
    payload      jsonb NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    replayed_at  timestamptz
);
CREATE INDEX dead_letters_open ON dead_letters (created_at) WHERE replayed_at IS NULL;

-- One row per gateway call; written in batches off the request path.
CREATE TABLE usage_log (
    id                 bigserial PRIMARY KEY,
    tenant_id          text NOT NULL,
    request_id         text NOT NULL,
    route              text NOT NULL,
    provider           text,
    provider_model     text,
    prompt_tokens      integer NOT NULL DEFAULT 0,
    completion_tokens  integer NOT NULL DEFAULT 0,
    cost_usd           numeric(14, 8) NOT NULL DEFAULT 0,
    cache              text NOT NULL DEFAULT 'miss',
    failover           boolean NOT NULL DEFAULT false,
    latency_ms         integer,
    status             integer NOT NULL,
    created_at         timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX usage_log_tenant_time ON usage_log (tenant_id, created_at);
