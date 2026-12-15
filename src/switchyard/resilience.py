"""Building blocks for failure handling: circuit breaker, AIMD concurrency limiter, backoff."""

from __future__ import annotations

import random
import time
from collections.abc import Callable
from enum import IntEnum


class BreakerState(IntEnum):
    CLOSED = 0
    HALF_OPEN = 1
    OPEN = 2


class CircuitBreaker:
    """Stops sending traffic to a dependency that keeps failing, then probes it carefully.

    CLOSED    -> normal. `failure_threshold` consecutive failures open the circuit.
    OPEN      -> calls are rejected immediately (fail fast, no timeouts piling up)
                 until `reset_timeout_s` has passed.
    HALF_OPEN -> up to `half_open_max_calls` trial calls are let through. One success closes
                 the circuit; one failure opens it again for another cooldown.

    State is per process. With N gateway replicas each one learns independently, which costs
    at most N * threshold failed calls per incident; sharing state through Redis would trade
    that for a network hop on every call.
    """

    def __init__(
        self,
        failure_threshold: int = 5,
        reset_timeout_s: float = 15.0,
        half_open_max_calls: int = 1,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.failure_threshold = failure_threshold
        self.reset_timeout_s = reset_timeout_s
        self.half_open_max_calls = half_open_max_calls
        self._clock = clock
        self._state = BreakerState.CLOSED
        self._failures = 0
        self._opened_at = 0.0
        self._half_open_calls = 0

    @property
    def state(self) -> BreakerState:
        if self._state is BreakerState.OPEN and self._clock() - self._opened_at >= self.reset_timeout_s:
            self._state = BreakerState.HALF_OPEN
            self._half_open_calls = 0
        return self._state

    def remaining_cooldown(self) -> float:
        if self.state is not BreakerState.OPEN:
            return 0.0
        return max(0.0, self.reset_timeout_s - (self._clock() - self._opened_at))

    def allow(self) -> bool:
        state = self.state
        if state is BreakerState.CLOSED:
            return True
        if state is BreakerState.HALF_OPEN and self._half_open_calls < self.half_open_max_calls:
            self._half_open_calls += 1
            return True
        return False

    def record_success(self) -> None:
        self._failures = 0
        self._state = BreakerState.CLOSED

    def record_failure(self) -> None:
        self._failures += 1
        if self._state is BreakerState.HALF_OPEN or self._failures >= self.failure_threshold:
            self._state = BreakerState.OPEN
            self._opened_at = self._clock()


class AIMDLimiter:
    """Additive-increase / multiplicative-decrease concurrency limit, like TCP congestion control.

    Each success raises the limit by 1/limit, so it grows by about 1 per "window" of `limit`
    successful calls. An overload signal (HTTP 429/503) halves it. Many in-flight calls fail
    together when a provider starts shedding load, so decreases are rate-limited by a cooldown:
    one burst of 429s counts as one congestion event, not twenty.
    """

    def __init__(
        self,
        initial: int,
        minimum: int = 1,
        maximum: int = 64,
        decrease_factor: float = 0.5,
        cooldown_s: float = 2.0,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.minimum = minimum
        self.maximum = maximum
        self.decrease_factor = decrease_factor
        self.cooldown_s = cooldown_s
        self._clock = clock
        self._limit = float(max(minimum, min(maximum, initial)))
        self._last_decrease = float("-inf")

    @property
    def limit(self) -> int:
        return max(self.minimum, int(self._limit))

    def on_success(self) -> None:
        self._limit = min(float(self.maximum), self._limit + 1.0 / self._limit)

    def on_overload(self) -> bool:
        now = self._clock()
        if now - self._last_decrease < self.cooldown_s:
            return False
        self._limit = max(float(self.minimum), self._limit * self.decrease_factor)
        self._last_decrease = now
        return True


def full_jitter_backoff(attempt: int, base: float, cap: float, rng: Callable[[], float] = random.random) -> float:
    """'Full jitter' (AWS Architecture Blog): uniform in [0, min(cap, base * 2^attempt)].

    Spreads retries from many clients over the whole window so they don't arrive in waves.
    """
    return rng() * min(cap, base * (2**attempt))


def equal_jitter_backoff(attempt: int, base: float, cap: float, rng: Callable[[], float] = random.random) -> float:
    """Half fixed, half random: keeps a guaranteed minimum gap between webhook retries."""
    window = min(cap, base * (2**attempt))
    return window / 2 + rng() * window / 2
