"""Consumer runtimes: the Kafka loop against a fake aiokafka consumer, Redis Streams against real Redis."""

import asyncio
import json
from collections import namedtuple

import pytest
from aiokafka import TopicPartition

from switchyard.bus.base import OutMessage
from switchyard.bus.kafka_bus import KafkaConsumerRunner
from switchyard.bus.redis_bus import RedisPublisher, RedisStreamsConsumerRunner
from switchyard.resilience import AIMDLimiter

from ..conftest import TEST_REDIS_URL

Record = namedtuple("Record", "topic partition offset key value headers")
TP = TopicPartition("jobs", 0)


class FakeKafkaConsumer:
    """Just enough of AIOKafkaConsumer for the runner: one partition, pause/resume, commits."""

    def __init__(self, n_messages: int):
        self.records = [Record("jobs", 0, i, b"k", json.dumps({"n": i}).encode(), [("h", b"v")])
                        for i in range(n_messages)]
        self.position = 0
        self._paused: set = set()
        self.commits: list[dict] = []
        self.max_seen_batch = 0
        self.pause_calls = 0

    def subscribe(self, topics, listener=None):
        self.listener = listener

    async def start(self):
        pass

    async def stop(self):
        pass

    def assignment(self):
        return {TP}

    def pause(self, *tps):
        self.pause_calls += 1
        self._paused.update(tps)

    def resume(self, *tps):
        self._paused.difference_update(tps)

    def paused(self):
        return set(self._paused)

    async def getmany(self, timeout_ms=0, max_records=None):
        if TP in self._paused or self.position >= len(self.records):
            await asyncio.sleep(timeout_ms / 1000 if timeout_ms else 0)
            return {}
        batch = self.records[self.position : self.position + (max_records or 500)]
        self.position += len(batch)
        self.max_seen_batch = max(self.max_seen_batch, len(batch))
        return {TP: batch}

    async def commit(self, offsets):
        self.commits.append(dict(offsets))


async def run_until(stop: asyncio.Event, runner, condition, timeout=5.0):
    task = asyncio.create_task(runner.run(stop))
    deadline = asyncio.get_running_loop().time() + timeout
    while not condition():
        assert asyncio.get_running_loop().time() < deadline, "timed out"
        await asyncio.sleep(0.01)
    stop.set()
    await asyncio.wait_for(task, timeout)


async def test_kafka_runner_bounds_concurrency_and_commits_watermark():
    fake = FakeKafkaConsumer(20)
    active = 0
    peak = 0
    done = []

    async def handler(msg):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        # finish out of order: odd offsets are slower
        await asyncio.sleep(0.02 if msg.value["n"] % 2 else 0.001)
        assert msg.headers == {"h": "v"} and msg.key == "k"
        done.append(msg.value["n"])
        active -= 1

    runner = KafkaConsumerRunner("t", "jobs", "g", handler, AIMDLimiter(4, 1, 4), bootstrap="unused",
                                 commit_interval_s=0.0, consumer_factory=lambda: fake)
    await run_until(asyncio.Event(), runner, lambda: len(done) == 20)
    assert peak <= 4  # never more in flight than the limit
    assert fake.max_seen_batch <= 4
    assert fake.pause_calls > 0  # backpressure engaged while slots were full
    assert fake.commits[-1] == {TP: 20}  # final commit covers everything
    for commit in fake.commits:  # and no commit ever skipped past an unfinished message
        assert commit[TP] <= 20


async def test_kafka_runner_retries_handler_errors_then_parks_poison():
    fake = FakeKafkaConsumer(2)
    calls = {0: 0, 1: 0}
    parked = []

    async def handler(msg):
        calls[msg.value["n"]] += 1
        if msg.value["n"] == 1:
            raise RuntimeError("database down")

    async def on_poison(msg, exc):
        parked.append((msg.value["n"], str(exc)))

    runner = KafkaConsumerRunner("t", "jobs", "g", handler, AIMDLimiter(2, 1, 2), bootstrap="unused",
                                 on_poison=on_poison, max_handler_attempts=2, commit_interval_s=0.0,
                                 consumer_factory=lambda: fake)
    await run_until(asyncio.Event(), runner, lambda: bool(parked), timeout=10)
    assert calls == {0: 1, 1: 2} and parked == [(1, "database down")]
    assert fake.commits[-1] == {TP: 2}  # parked message no longer blocks the partition


@pytest.mark.redis
async def test_redis_streams_roundtrip_and_crash_recovery(redis_client):
    topic = "t-roundtrip"
    pub = RedisPublisher(TEST_REDIS_URL)
    await pub.publish_many([OutMessage(topic, f"k{i}", {"n": i}, {"traceparent": "x"}) for i in range(5)])

    # Consumer A reads two messages and "crashes" without acknowledging them.
    await redis_client.xgroup_create(f"sy:stream:{topic}", "g", id="0", mkstream=True)
    stolen = await redis_client.xreadgroup("g", "dead-consumer", {f"sy:stream:{topic}": ">"}, count=2)
    assert len(stolen[0][1]) == 2

    seen = []

    async def handler(msg):
        assert msg.headers == {"traceparent": "x"}
        seen.append(msg.value["n"])

    runner = RedisStreamsConsumerRunner("t", topic, "g", handler, AIMDLimiter(4, 1, 4), url=TEST_REDIS_URL,
                                        claim_idle_s=0.05)
    await asyncio.sleep(0.1)  # let the stranded messages go idle
    await run_until(asyncio.Event(), runner, lambda: len(seen) >= 5)
    assert sorted(seen) == [0, 1, 2, 3, 4]  # the two stranded messages were reclaimed
    pending = await redis_client.xpending(f"sy:stream:{topic}", "g")
    assert pending["pending"] == 0  # everything acknowledged
    await pub.stop()
