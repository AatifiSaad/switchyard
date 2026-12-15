"""Factory helpers that pick the configured backend (SY_BUS=kafka|redis)."""

from __future__ import annotations

from ..config import Settings
from ..resilience import AIMDLimiter
from .base import ConsumerRunner, Handler, Message, OutMessage, PoisonHandler, Publisher

__all__ = ["ConsumerRunner", "Message", "OutMessage", "Publisher", "make_consumer", "make_publisher",
           "ensure_bus_ready"]


def make_publisher(settings: Settings) -> Publisher:
    if settings.bus == "kafka":
        from .kafka_bus import KafkaPublisher

        return KafkaPublisher(settings.kafka_bootstrap, settings.kafka_security_protocol)
    from .redis_bus import RedisPublisher

    return RedisPublisher(settings.redis_url)


def make_consumer(
    settings: Settings,
    *,
    name: str,
    topic: str,
    group_id: str,
    handler: Handler,
    limiter: AIMDLimiter,
    on_poison: PoisonHandler | None = None,
) -> ConsumerRunner:
    if settings.bus == "kafka":
        from .kafka_bus import KafkaConsumerRunner

        return KafkaConsumerRunner(
            name, topic, group_id, handler, limiter,
            bootstrap=settings.kafka_bootstrap,
            security_protocol=settings.kafka_security_protocol,
            on_poison=on_poison,
            max_handler_attempts=settings.handler_max_attempts,
        )
    from .redis_bus import RedisStreamsConsumerRunner

    return RedisStreamsConsumerRunner(
        name, topic, group_id, handler, limiter,
        url=settings.redis_url,
        on_poison=on_poison,
        max_handler_attempts=settings.handler_max_attempts,
        claim_idle_s=settings.consumer_claim_idle_s,
    )


async def ensure_bus_ready(settings: Settings) -> None:
    """Create Kafka topics (Redis streams are created on first use)."""
    if settings.bus == "kafka":
        from .kafka_bus import ensure_topics

        await ensure_topics(
            settings.kafka_bootstrap,
            [settings.topic_job_items, settings.topic_events],
            settings.kafka_partitions,
            settings.kafka_replication,
            settings.kafka_security_protocol,
        )
