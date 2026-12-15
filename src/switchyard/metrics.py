"""Prometheus metrics for every service. Each process only updates the metrics it owns.

Label cardinality note: `tenant` is fine for a demo with a handful of tenants. With thousands of
tenants you would drop it from metrics and answer per-tenant questions from usage_log instead.
"""

from prometheus_client import Counter, Gauge, Histogram

LATENCY_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60)

# --- gateway -------------------------------------------------------------------------------
GW_REQUESTS = Counter(
    "sy_gateway_requests_total", "Gateway requests", ["route", "endpoint", "status", "cache"]
)
GW_LATENCY = Histogram(
    "sy_gateway_request_seconds", "End-to-end gateway latency", ["endpoint", "cache"], buckets=LATENCY_BUCKETS
)
GW_TTFT = Histogram(
    "sy_gateway_ttft_seconds", "Time to first token for streaming requests", ["route"], buckets=LATENCY_BUCKETS
)
GW_PROVIDER_CALLS = Counter(
    "sy_gateway_provider_calls_total", "Calls to upstream providers", ["target", "outcome"]
)
GW_PROVIDER_LATENCY = Histogram(
    "sy_gateway_provider_seconds", "Upstream provider latency", ["target"], buckets=LATENCY_BUCKETS
)
GW_FAILOVERS = Counter("sy_gateway_failovers_total", "Requests served by a non-primary target", ["route"])
GW_BREAKER_STATE = Gauge(
    "sy_gateway_circuit_state", "Circuit breaker state per target (0=closed, 1=half-open, 2=open)", ["target"]
)
GW_TOKENS = Counter("sy_gateway_tokens_total", "Tokens processed", ["tenant", "kind"])
GW_COST = Counter("sy_gateway_cost_usd_total", "Upstream spend in USD", ["tenant", "provider_model"])
GW_RATE_LIMITED = Counter("sy_gateway_rate_limited_total", "Requests rejected by the token bucket", ["tenant"])
GW_CACHE = Counter("sy_gateway_cache_lookups_total", "Cache lookups", ["layer", "result"])
GW_STREAM_INTERRUPTED = Counter(
    "sy_gateway_stream_interrupted_total", "Streams cut off after the first token", ["target"]
)
GW_USAGE_DROPPED = Counter("sy_gateway_usage_rows_dropped_total", "Usage rows dropped (queue full)")

# --- API -------------------------------------------------------------------------------------
API_JOBS_CREATED = Counter("sy_api_jobs_created_total", "Jobs created", ["type"])
API_ITEMS_CREATED = Counter("sy_api_items_created_total", "Job items created", ["type"])

# --- relay -----------------------------------------------------------------------------------
RELAY_PUBLISHED = Counter("sy_outbox_published_total", "Outbox rows published to the bus", ["topic"])
RELAY_BACKLOG = Gauge("sy_outbox_backlog", "Unpublished outbox rows")
RELAY_OLDEST_AGE = Gauge("sy_outbox_oldest_age_seconds", "Age of the oldest unpublished outbox row")
RELAY_IS_LEADER = Gauge("sy_outbox_relay_leader", "1 if this relay instance holds the leader lock")

# --- consumers (worker + dispatcher) -----------------------------------------------------------
CONSUMER_INFLIGHT = Gauge("sy_consumer_inflight", "Messages being processed", ["consumer"])
CONSUMER_LIMIT = Gauge("sy_consumer_concurrency_limit", "Current AIMD concurrency limit", ["consumer"])
CONSUMER_HANDLER_ERRORS = Counter(
    "sy_consumer_handler_errors_total", "Unexpected handler errors (retried)", ["consumer"]
)
CONSUMER_POISONED = Counter("sy_consumer_poison_messages_total", "Messages parked after repeated errors", ["consumer"])

# --- worker ----------------------------------------------------------------------------------
WORKER_ITEMS = Counter("sy_worker_items_total", "Job items finished", ["type", "outcome"])
WORKER_ITEM_SECONDS = Histogram(
    "sy_worker_item_seconds", "Time to process one job item", ["type"], buckets=LATENCY_BUCKETS
)
WORKER_DUPLICATES = Counter("sy_worker_duplicate_deliveries_total", "Redelivered items skipped (already done)")
WORKER_OVERLOAD = Counter("sy_worker_overload_signals_total", "429/503 responses that triggered backoff")
WORKER_RETRIES = Counter("sy_worker_retries_total", "In-process retries of gateway calls", ["reason"])

# --- dispatcher ------------------------------------------------------------------------------
WEBHOOK_ATTEMPTS = Counter("sy_webhook_attempts_total", "Webhook delivery attempts", ["outcome"])
WEBHOOK_LATENCY = Histogram(
    "sy_webhook_delivery_seconds", "Webhook HTTP call latency", buckets=LATENCY_BUCKETS
)
WEBHOOK_DEAD = Counter("sy_webhook_dead_total", "Deliveries that exhausted retries")
WEBHOOK_DUE = Gauge("sy_webhook_due_backlog", "Pending deliveries that are due now")
WEBHOOK_BREAKER_SKIPS = Counter("sy_webhook_breaker_skips_total", "Deliveries postponed by an open circuit")
