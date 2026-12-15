"""Kafka offset bookkeeping for concurrent processing.

Kafka tracks progress with one committed offset per partition: "everything before N is done".
When messages from a partition are processed concurrently they finish out of order, so we may
only commit up to the lowest offset that is still in flight. Committing further would lose that
message if we crashed; committing less only causes harmless redeliveries.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Hashable, Iterable


class OffsetTracker:
    def __init__(self) -> None:
        self._inflight: dict[Hashable, set[int]] = defaultdict(set)
        self._highest_seen: dict[Hashable, int] = {}

    def started(self, partition: Hashable, offset: int) -> None:
        self._inflight[partition].add(offset)
        if offset > self._highest_seen.get(partition, -1):
            self._highest_seen[partition] = offset

    def finished(self, partition: Hashable, offset: int) -> None:
        inflight = self._inflight.get(partition)
        if inflight is not None:
            inflight.discard(offset)

    def committable(self) -> dict[Hashable, int]:
        """Next offset to consume for each partition (Kafka commits 'next offset', not 'last done')."""
        out = {}
        for partition, highest in self._highest_seen.items():
            inflight = self._inflight.get(partition)
            out[partition] = min(inflight) if inflight else highest + 1
        return out

    def forget(self, partitions: Iterable[Hashable]) -> None:
        """Drop state for partitions moved to another consumer during a rebalance."""
        for partition in partitions:
            self._inflight.pop(partition, None)
            self._highest_seen.pop(partition, None)

    def inflight_count(self) -> int:
        return sum(len(s) for s in self._inflight.values())
