"""Central configuration. Every setting can be overridden with an SY_* environment variable.

Example: SY_DATABASE_URL=postgresql://... overrides `database_url`.
"""

from __future__ import annotations

from functools import lru_cache
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="SY_", env_file=".env", extra="ignore")

    # --- infrastructure -------------------------------------------------------------------
    database_url: str = "postgresql://switchyard:switchyard@localhost:5432/switchyard"
    redis_url: str = "redis://localhost:6379/0"
    # Which event bus carries job items and events. Kafka is the production choice;
    # Redis Streams is a lighter option with the same at-least-once semantics.
    bus: Literal["kafka", "redis"] = "kafka"
    kafka_bootstrap: str = "localhost:19092"
    kafka_security_protocol: str = "PLAINTEXT"  # SSL for AWS MSK with TLS
    kafka_partitions: int = 12
    kafka_replication: int = 1
    topic_job_items: str = "sy.job-items"
    topic_events: str = "sy.events"

    # --- service wiring --------------------------------------------------------------------
    gateway_url: str = "http://localhost:8000"
    # Shared secret that lets internal services (API, workers) call the gateway on behalf
    # of a tenant without holding that tenant's API key.
    internal_token: str = "dev-internal-token-change-me"
    models_config: str = "config/models.yaml"
    chat_model: str = "chat-default"
    embed_model: str = "embed-default"
    # Must match the embedding model's output size; fixed when the database is migrated.
    embed_dim: int = 256

    # --- gateway ---------------------------------------------------------------------------
    provider_timeout_s: float = 30.0
    stream_first_token_timeout_s: float = 15.0
    default_max_tokens: int = 512
    exact_cache_ttl_s: int = 3600
    semantic_cache_enabled: bool = True
    semantic_cache_threshold: float = 0.92  # cosine similarity needed for a semantic hit
    semantic_cache_ttl_s: int = 3600
    idempotency_ttl_s: int = 86400
    breaker_failure_threshold: int = 5
    breaker_reset_s: float = 15.0

    # --- workers ---------------------------------------------------------------------------
    worker_initial_concurrency: int = 4
    worker_max_concurrency: int = 64
    worker_item_attempts: int = 5  # retries for transient errors (5xx, timeouts) per delivery of an item
    # 429/503 mean "slow down", not "broken": keep backing off for up to this long before giving up,
    # so a short provider outage or a tenant hitting its own rate limit doesn't fail items.
    worker_overload_budget_s: float = 300.0
    worker_max_deliveries: int = 3  # redeliveries (e.g. crashes) before an item counts as poison
    handler_max_attempts: int = 8  # retries for infrastructure errors (DB down) before parking a message
    consumer_claim_idle_s: float = 60.0  # Redis bus: reclaim messages idle this long from dead consumers

    # --- webhooks --------------------------------------------------------------------------
    webhook_timeout_s: float = 5.0
    webhook_max_attempts: int = 8
    webhook_backoff_base_s: float = 2.0
    webhook_backoff_max_s: float = 1800.0
    webhook_lease_s: float = 30.0
    webhook_max_inflight: int = 100
    webhook_per_endpoint_inflight: int = 4
    # Block deliveries to private/loopback addresses (SSRF protection). The local
    # docker-compose demo turns this off because the test receiver is on a private network.
    webhook_block_private_targets: bool = True

    # --- observability ---------------------------------------------------------------------
    service_name: str = "switchyard"
    otel_endpoint: str | None = None  # e.g. http://jaeger:4318
    log_level: str = "INFO"
    metrics_port: int = 9100


@lru_cache
def get_settings() -> Settings:
    return Settings()
