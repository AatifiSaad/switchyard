"""Event bus abstraction.

Both backends give the same contract:
  * at-least-once delivery: a message can arrive more than once, so every handler is idempotent;
  * a message is acknowledged only after its handler finished;
  * consumption is bounded by an AIMD concurrency limit (backpressure).
"""

from __future__ import annotations

import asyncio
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from ..log import get_logger
from ..metrics import CONSUMER_HANDLER_ERRORS, CONSUMER_INFLIGHT, CONSUMER_LIMIT, CONSUMER_POISONED
from ..resilience import AIMDLimiter, full_jitter_backoff

log = get_logger(__name__)


@dataclass
class OutMessage:
    topic: str
    key: str
    value: dict
    headers: dict[str, str] = field(default_factory=dict)


@dataclass
class Message:
    topic: str
    key: str | None
    value: dict
    headers: dict[str, str]
    ref: Any = None  # backend handle used to acknowledge (Kafka: (partition, offset); Redis: entry id)


Handler = Callable[[Message], Awaitable[None]]
PoisonHandler = Callable[[Message, BaseException], Awaitable[None]]


class Publisher(ABC):
    async def start(self) -> None:  # noqa: B027 - optional hook
        return None

    async def stop(self) -> None:  # noqa: B027 - optional hook
        return None

    @abstractmethod
    async def publish_many(self, messages: list[OutMessage]) -> None:
        """Return only once the broker has durably accepted every message."""


class ConsumerRunner(ABC):
    """Concurrency, retries and shutdown shared by the Kafka and Redis consumers.

    Handler contract: business failures are recorded by the handler itself (e.g. an item marked
    failed). An exception means something unexpected (database down, bug): the message is retried
    with backoff and, after `max_handler_attempts`, parked via `on_poison` so it can't block the
    stream forever.
    """

    def __init__(
        self,
        name: str,
        handler: Handler,
        limiter: AIMDLimiter,
        on_poison: PoisonHandler | None = None,
        max_handler_attempts: int = 8,
        drain_timeout_s: float = 25.0,
    ):
        self.name = name
        self.handler = handler
        self.limiter = limiter
        self.on_poison = on_poison
        self.max_handler_attempts = max_handler_attempts
        self.drain_timeout_s = drain_timeout_s
        self._inflight: set[asyncio.Task] = set()

    @property
    def free_slots(self) -> int:
        return self.limiter.limit - len(self._inflight)

    def _spawn(self, msg: Message) -> None:
        task = asyncio.create_task(self._handle(msg))
        self._inflight.add(task)
        task.add_done_callback(self._inflight.discard)
        CONSUMER_INFLIGHT.labels(self.name).set(len(self._inflight))
        CONSUMER_LIMIT.labels(self.name).set(self.limiter.limit)

    async def _handle(self, msg: Message) -> None:
        attempt = 0
        while True:
            try:
                await self.handler(msg)
                break
            except asyncio.CancelledError:
                raise  # shutting down: leave unacknowledged so it is redelivered
            except Exception as exc:
                attempt += 1
                CONSUMER_HANDLER_ERRORS.labels(self.name).inc()
                if attempt >= self.max_handler_attempts:
                    log.error(
                        "parking poison message",
                        exc_info=exc,
                        extra={"fields": {"consumer": self.name, "key": msg.key}},
                    )
                    CONSUMER_POISONED.labels(self.name).inc()
                    if self.on_poison is not None:
                        try:
                            await self.on_poison(msg, exc)
                        except Exception:
                            log.exception("on_poison failed; message will be redelivered")
                            raise
                    break
                delay = full_jitter_backoff(attempt, 0.5, 30.0)
                log.warning(
                    "handler error, retrying",
                    exc_info=exc,
                    extra={"fields": {"consumer": self.name, "attempt": attempt, "delay_s": round(delay, 2)}},
                )
                await asyncio.sleep(delay)
        await self._ack(msg)
        CONSUMER_INFLIGHT.labels(self.name).set(max(0, len(self._inflight) - 1))

    async def _wait_for_capacity(self, timeout: float) -> None:
        if self._inflight:
            await asyncio.wait(set(self._inflight), timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
        else:
            await asyncio.sleep(timeout)

    async def _drain(self) -> None:
        if not self._inflight:
            return
        log.info("draining in-flight messages", extra={"fields": {"consumer": self.name, "n": len(self._inflight)}})
        done, pending = await asyncio.wait(set(self._inflight), timeout=self.drain_timeout_s)
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    @abstractmethod
    async def _ack(self, msg: Message) -> None: ...

    @abstractmethod
    async def run(self, stop: asyncio.Event) -> None: ...
