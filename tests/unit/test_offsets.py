from switchyard.bus.offsets import OffsetTracker


def test_commit_stops_at_lowest_inflight_offset():
    t = OffsetTracker()
    for off in (10, 11, 12, 13):
        t.started("p0", off)
    t.finished("p0", 12)
    t.finished("p0", 13)
    # 10 and 11 are still running: committing past 10 could lose them on a crash.
    assert t.committable() == {"p0": 10}
    t.finished("p0", 10)
    assert t.committable() == {"p0": 11}
    t.finished("p0", 11)
    assert t.committable() == {"p0": 14}  # Kafka commits the *next* offset to read


def test_partitions_are_independent():
    t = OffsetTracker()
    t.started("p0", 5)
    t.started("p1", 100)
    t.finished("p1", 100)
    assert t.committable() == {"p0": 5, "p1": 101}


def test_forget_drops_revoked_partitions_and_late_finishes_are_harmless():
    t = OffsetTracker()
    t.started("p0", 1)
    t.started("p1", 1)
    t.forget(["p0"])
    t.finished("p0", 1)  # a task finishing after its partition was revoked
    assert t.committable() == {"p1": 1}
    assert t.inflight_count() == 1
