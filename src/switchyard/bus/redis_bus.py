"""Redis Streams backend: same at-least-once contract as Kafka with a lighter footprint.

Differences worth knowing (see docs/design.md):
  * No partitions. Each message is acknowledged individually (XACK) instead of committing a
    per-partition offset, so out-of-order completion needs no watermark tracking.
  * Crash recovery: messages read by a consumer that died stay in the group's pending list.
    Live consumers periodically take them over with XAUTOCLAIM once they've been idle long enough.
  * Durability depends on Redis persistence (AOF) and replication, which are weaker than
    Kafka's replicated log.
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import time
import uuid

import redis.asyncio as aioredis
from redis.exceptions import ResponseError

from ..log import get_logger
from ..resilience import AIMDLimiter
from .base import ConsumerRunner, Handler, Message, OutMessage, PoisonHandler, Publisher

log = get_logger(__name__)


def stream_name(topic: str) -> str:
    return f"sy:stream:{topic}"


class RedisPublisher(Publisher):
    def __init__(self, url: str, maxlen: int = 1_000_000):
        self._redis = aioredis.from_url(url, decode_responses=True)
        self._maxlen = maxlen

    async def stop(self) -> None:
        await self._redis.aclose()

    async def publish_many(self, messages: list[OutMessage]) -> None:
        pipe = self._redis.pipeline(transaction=False)
        for m in messages:
            pipe.xadd(
                stream_name(m.topic),
                {"key": m.key, "value": json.dumps(m.value), "headers": json.dumps(m.headers)},
                maxlen=self._maxlen,
                approximate=True,
            )
        await pipe.execute()


class RedisStreamsConsumerRunner(ConsumerRunner):
    def __init__(
        self,
        name: str,
        topic: str,
        group_id: str,
        handler: Handler,
        limiter: AIMDLimiter,
        url: str,
        on_poison: PoisonHandler | None = None,
        max_handler_attempts: int = 8,
        claim_idle_s: float = 60.0,
    ):
        super().__init__(name, handler, limiter, on_poison, max_handler_attempts)
        self.topic = topic
        self.stream = stream_name(topic)
        self.group_id = group_id
        self.consumer_name = f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:6]}"
        self.claim_idle_ms = int(claim_idle_s * 1000)
        self._redis = aioredis.from_url(url, decode_responses=True)

    async def _ack(self, msg: Message) -> None:
        await self._redis.xack(self.stream, self.group_id, msg.ref)

    def _to_message(self, entry_id: str, fields: dict) -> Message:
        return Message(
            topic=self.topic,
            key=fields.get("key"),
            value=json.loads(fields["value"]),
            headers=json.loads(fields.get("headers") or "{}"),
            ref=entry_id,
        )

    async def run(self, stop: asyncio.Event) -> None:
        try:
            await self._redis.xgroup_create(self.stream, self.group_id, id="0", mkstream=True)
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise
        log.info("consumer started", extra={"fields": {"consumer": self.name, "stream": self.stream,
                                                        "member": self.consumer_name}})
        last_claim = 0.0
        try:
            while not stop.is_set():
                free = self.free_slots
                if free <= 0:
                    await self._wait_for_capacity(0.2)
                    continue

                # Take over messages stranded by consumers that crashed mid-processing.
                if time.monotonic() - last_claim > max(1.0, self.claim_idle_ms / 4000):
                    last_claim = time.monotonic()
                    result = await self._redis.xautoclaim(
                        self.stream, self.group_id, self.consumer_name,
                        min_idle_time=self.claim_idle_ms, start_id="0-0", count=free,
                    )
                    claimed = result[1] if len(result) > 1 else []
                    for entry_id, fields in claimed:
                        if fields:  # entries trimmed from the stream come back empty
                            self._spawn(self._to_message(entry_id, fields))
                        else:
                            await self._redis.xack(self.stream, self.group_id, entry_id)
                    if claimed:
                        log.info("reclaimed stranded messages",
                                 extra={"fields": {"consumer": self.name, "n": len(claimed)}})
                    free = self.free_slots
                    if free <= 0:
                        continue

                resp = await self._redis.xreadgroup(
                    self.group_id, self.consumer_name, {self.stream: ">"}, count=free, block=500
                )
                for _stream, entries in resp or []:
                    for entry_id, fields in entries:
                        self._spawn(self._to_message(entry_id, fields))
            await self._drain()
        finally:
            await self._redis.aclose()
