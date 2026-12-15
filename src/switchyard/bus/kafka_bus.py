"""Kafka backend (aiokafka). Used with Redpanda locally and Amazon MSK on AWS."""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Callable
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.abc import ConsumerRebalanceListener
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import CommitFailedError, KafkaError
from aiokafka.helpers import create_ssl_context

from ..log import get_logger
from ..resilience import AIMDLimiter
from .base import ConsumerRunner, Handler, Message, OutMessage, PoisonHandler, Publisher
from .offsets import OffsetTracker

log = get_logger(__name__)

TOPIC_ALREADY_EXISTS = 36


def _security(protocol: str) -> dict:
    """aiokafka needs an explicit SSL context for TLS listeners (e.g. Amazon MSK on port 9094)."""
    kwargs: dict = {"security_protocol": protocol}
    if protocol in ("SSL", "SASL_SSL"):
        kwargs["ssl_context"] = create_ssl_context()
    return kwargs


class KafkaPublisher(Publisher):
    def __init__(self, bootstrap: str, security_protocol: str = "PLAINTEXT"):
        self._producer = AIOKafkaProducer(
            bootstrap_servers=bootstrap,
            **_security(security_protocol),
            # Idempotent producer: broker de-duplicates producer retries, and acks=all waits for
            # every in-sync replica, so an acknowledged message survives a broker failure.
            enable_idempotence=True,
            acks="all",
            linger_ms=5,
        )

    async def start(self) -> None:
        await self._producer.start()

    async def stop(self) -> None:
        await self._producer.stop()

    async def publish_many(self, messages: list[OutMessage]) -> None:
        futures = []
        for m in messages:
            futures.append(
                await self._producer.send(
                    m.topic,
                    value=json.dumps(m.value).encode(),
                    key=m.key.encode(),
                    headers=[(k, v.encode()) for k, v in m.headers.items()],
                )
            )
        await asyncio.gather(*futures)  # wait for broker acks


async def ensure_topics(bootstrap: str, topics: list[str], partitions: int, replication: int,
                        security_protocol: str = "PLAINTEXT") -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap, **_security(security_protocol))
    await admin.start()
    try:
        resp = await admin.create_topics(
            [NewTopic(name=t, num_partitions=partitions, replication_factor=replication) for t in topics]
        )
        for topic, code, *_ in getattr(resp, "topic_errors", []):
            if code not in (0, TOPIC_ALREADY_EXISTS):
                raise RuntimeError(f"could not create topic {topic}: error code {code}")
        log.info("kafka topics ready", extra={"fields": {"topics": topics, "partitions": partitions}})
    finally:
        await admin.close()


class _RebalanceListener(ConsumerRebalanceListener):
    def __init__(self, runner: KafkaConsumerRunner):
        self._runner = runner

    async def on_partitions_revoked(self, revoked):
        # Commit what is finished before another consumer takes these partitions over. Messages
        # still in flight here may also be processed by the new owner; handlers are idempotent.
        await self._runner.commit(only=set(revoked))
        self._runner.tracker.forget(revoked)

    async def on_partitions_assigned(self, assigned):
        log.info("partitions assigned", extra={"fields": {"consumer": self._runner.name, "n": len(assigned)}})


class KafkaConsumerRunner(ConsumerRunner):
    """Consumes with bounded concurrency.

    Backpressure: when every slot is busy we pause all assigned partitions but keep calling
    getmany(). The consumer keeps polling (so the group doesn't think we died and rebalance),
    yet fetches nothing until a slot frees up.
    """

    def __init__(
        self,
        name: str,
        topic: str,
        group_id: str,
        handler: Handler,
        limiter: AIMDLimiter,
        bootstrap: str,
        security_protocol: str = "PLAINTEXT",
        on_poison: PoisonHandler | None = None,
        max_handler_attempts: int = 8,
        commit_interval_s: float = 1.0,
        consumer_factory: Callable[..., Any] | None = None,
    ):
        super().__init__(name, handler, limiter, on_poison, max_handler_attempts)
        self.topic = topic
        self.group_id = group_id
        self.tracker = OffsetTracker()
        self._commit_interval = commit_interval_s
        self._last_commit = 0.0
        self._committed: dict[TopicPartition, int] = {}
        self._factory = consumer_factory or (
            lambda: AIOKafkaConsumer(
                bootstrap_servers=bootstrap,
                **_security(security_protocol),
                group_id=group_id,
                enable_auto_commit=False,  # we commit only what is really finished
                auto_offset_reset="earliest",
                max_poll_records=500,
            )
        )
        self._consumer: Any = None

    async def _ack(self, msg: Message) -> None:
        tp, offset = msg.ref
        self.tracker.finished(tp, offset)

    async def commit(self, only: set | None = None) -> None:
        if self._consumer is None:
            return
        assigned = set(self._consumer.assignment())
        offsets = {
            tp: off
            for tp, off in self.tracker.committable().items()
            if tp in assigned and (only is None or tp in only) and self._committed.get(tp) != off
        }
        if not offsets:
            return
        try:
            await self._consumer.commit(offsets)
            self._committed.update(offsets)
        except (CommitFailedError, KafkaError) as exc:
            # Usually a rebalance in progress. Uncommitted work is redelivered later; that's safe.
            log.warning("offset commit failed", extra={"fields": {"consumer": self.name, "error": str(exc)}})

    async def run(self, stop: asyncio.Event) -> None:
        consumer = self._factory()
        self._consumer = consumer
        consumer.subscribe([self.topic], listener=_RebalanceListener(self))
        await consumer.start()
        log.info("consumer started", extra={"fields": {"consumer": self.name, "topic": self.topic}})
        try:
            while not stop.is_set():
                if time.monotonic() - self._last_commit >= self._commit_interval:
                    await self.commit()
                    self._last_commit = time.monotonic()

                free = self.free_slots
                if free <= 0:
                    assigned = consumer.assignment()
                    if assigned:
                        consumer.pause(*assigned)
                    await consumer.getmany(timeout_ms=0)  # keeps the poll loop alive
                    await self._wait_for_capacity(0.2)
                    continue

                paused = consumer.paused()
                if paused:
                    consumer.resume(*paused)
                batch = await consumer.getmany(timeout_ms=500, max_records=free)
                for tp, records in batch.items():
                    for rec in records:
                        self.tracker.started(tp, rec.offset)
                        self._spawn(self._to_message(tp, rec))
            await self._drain()
            await self.commit()
        finally:
            await consumer.stop()
            self._consumer = None

    @staticmethod
    def _to_message(tp: TopicPartition, rec: Any) -> Message:
        headers = {k: (v.decode() if isinstance(v, bytes) else str(v)) for k, v in (rec.headers or ())}
        key = rec.key.decode() if isinstance(rec.key, bytes) else rec.key
        return Message(topic=rec.topic, key=key, value=json.loads(rec.value), headers=headers,
                       ref=(tp, rec.offset))
