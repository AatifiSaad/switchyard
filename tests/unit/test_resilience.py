from switchyard.resilience import (
    AIMDLimiter,
    BreakerState,
    CircuitBreaker,
    equal_jitter_backoff,
    full_jitter_backoff,
)


def test_breaker_opens_after_consecutive_failures(clock):
    br = CircuitBreaker(failure_threshold=3, reset_timeout_s=10, clock=clock)
    for _ in range(2):
        assert br.allow()
        br.record_failure()
    assert br.state is BreakerState.CLOSED
    br.record_failure()
    assert br.state is BreakerState.OPEN
    assert not br.allow()


def test_success_resets_failure_count(clock):
    br = CircuitBreaker(failure_threshold=3, clock=clock)
    br.record_failure()
    br.record_failure()
    br.record_success()
    br.record_failure()
    br.record_failure()
    assert br.state is BreakerState.CLOSED


def test_half_open_allows_one_probe_then_closes_on_success(clock):
    br = CircuitBreaker(failure_threshold=1, reset_timeout_s=10, clock=clock)
    br.record_failure()
    assert not br.allow()
    assert 9.9 < br.remaining_cooldown() <= 10
    clock.advance(10)
    assert br.state is BreakerState.HALF_OPEN
    assert br.allow()  # the probe
    assert not br.allow()  # only one probe at a time
    br.record_success()
    assert br.state is BreakerState.CLOSED
    assert br.allow()


def test_failed_probe_reopens(clock):
    br = CircuitBreaker(failure_threshold=5, reset_timeout_s=10, clock=clock)
    for _ in range(5):
        br.record_failure()
    clock.advance(10)
    assert br.allow()
    br.record_failure()  # a single failure in half-open is enough
    assert br.state is BreakerState.OPEN
    assert not br.allow()


def test_aimd_additive_increase(clock):
    lim = AIMDLimiter(initial=4, maximum=100, clock=clock)
    for _ in range(4):  # one "window" of successes at limit 4 adds ~1
        lim.on_success()
    assert lim.limit == 4 or lim.limit == 5
    for _ in range(40):
        lim.on_success()
    assert lim.limit > 6


def test_aimd_multiplicative_decrease_with_cooldown(clock):
    lim = AIMDLimiter(initial=32, minimum=1, maximum=64, cooldown_s=2, clock=clock)
    assert lim.on_overload()
    assert lim.limit == 16
    # A burst of 429s from requests that were already in flight counts once.
    assert not lim.on_overload()
    assert lim.limit == 16
    clock.advance(2)
    assert lim.on_overload()
    assert lim.limit == 8


def test_aimd_respects_bounds(clock):
    lim = AIMDLimiter(initial=2, minimum=1, maximum=3, cooldown_s=0, clock=clock)
    for _ in range(10):
        lim.on_overload()
    assert lim.limit == 1
    for _ in range(100):
        lim.on_success()
    assert lim.limit == 3


def test_backoff_bounds():
    assert full_jitter_backoff(3, 1, 100, rng=lambda: 1.0) == 8
    assert full_jitter_backoff(30, 1, 100, rng=lambda: 1.0) == 100  # capped
    assert full_jitter_backoff(3, 1, 100, rng=lambda: 0.0) == 0
    assert equal_jitter_backoff(3, 1, 100, rng=lambda: 0.0) == 4  # never below half the window
    assert equal_jitter_backoff(3, 1, 100, rng=lambda: 1.0) == 8
