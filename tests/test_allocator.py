import threading

import pytest

from app.allocator import Allocator, CountConflict
from app.metrics import Metrics
from app.wal import Wal, encode_record


def make(tmp_path, delay_ms: int = 0):
    metrics = Metrics()
    wal = Wal(str(tmp_path / "a.wal"), fsync_delay_ms=delay_ms)
    alloc = Allocator(wal, metrics)
    alloc.recover()
    return alloc, wal, metrics


def test_sequential_contiguous_ranges(tmp_path):
    a, _, _ = make(tmp_path)
    r1 = a.claim("A", 3)
    assert (r1.allocation.start, r1.allocation.end) == (1, 3)
    assert not r1.replayed
    r2 = a.claim("B", 4)
    assert (r2.allocation.start, r2.allocation.end) == (4, 7)


def test_same_order_retry_is_idempotent_and_fsynced_once(tmp_path):
    a, _, m = make(tmp_path)
    a.claim("A", 3)
    assert m.fsync_count == 1
    r = a.claim("A", 3)
    assert r.replayed
    assert (r.allocation.start, r.allocation.end) == (1, 3)
    assert m.fsync_count == 1  # replay does not write or fsync again


def test_same_order_different_count_conflicts(tmp_path):
    a, _, m = make(tmp_path)
    a.claim("A", 3)
    with pytest.raises(CountConflict) as ei:
        a.claim("A", 5)
    assert ei.value.existing.count == 3
    assert m.fsync_count == 1  # conflict does not append to the WAL


def test_restart_recovers_and_retry_gets_original_range(tmp_path):
    a, _, _ = make(tmp_path)
    a.claim("A", 3)
    a.claim("B", 4)

    # simulate crash after fsync + restart: new Allocator on the same WAL
    a2, _, _ = make(tmp_path)
    r = a2.claim("A", 3)
    assert r.replayed and (r.allocation.start, r.allocation.end) == (1, 3)
    r2 = a2.claim("B", 4)
    assert r2.replayed and (r2.allocation.start, r2.allocation.end) == (4, 7)
    # next fresh order continues right after, no gap and no overlap
    r3 = a2.claim("C", 2)
    assert (r3.allocation.start, r3.allocation.end) == (8, 9)


def test_torn_tail_ignored_and_service_continues(tmp_path):
    a, _, _ = make(tmp_path)
    a.claim("A", 2)
    a.claim("B", 3)

    # crash leaves half a record for order "HALF" at the WAL tail
    blob = encode_record({"seq": 99, "order_id": "HALF", "start": 6, "count": 5, "ts": 1.0})
    with open(a._wal.path, "ab") as fh:
        fh.write(blob[: len(blob) // 2])

    a2, _, _ = make(tmp_path)
    assert a2.get("A").start == 1 and a2.get("B").start == 3  # prior issues kept
    assert a2.get("HALF") is None  # half record is not a claim
    r = a2.claim("C", 2)
    assert r.allocation.start == 6  # no number burned by the torn record


def test_fsync_failure_burns_no_range(tmp_path, monkeypatch):
    a, w, _ = make(tmp_path)

    def boom(record):
        raise OSError("disk on fire")

    monkeypatch.setattr(w, "append", boom)
    with pytest.raises(OSError):
        a.claim("A", 3)
    monkeypatch.undo()
    r = a.claim("A", 3)
    assert r.allocation.start == 1  # the failed attempt left no gap


def test_concurrent_claims_never_overlap(tmp_path):
    a, _, m = make(tmp_path, delay_ms=2)  # slow disk widens the race window
    n, per = 16, 5
    results: dict[int, object] = {}
    errors: list[Exception] = []
    barrier = threading.Barrier(n)

    def worker(i: int) -> None:
        try:
            barrier.wait(timeout=10)
            results[i] = a.claim(f"O-{i}", per).allocation
        except Exception as exc:  # pragma: no cover - failure path
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)

    assert not errors
    assert len(results) == n
    intervals = sorted((al.start, al.end) for al in results.values())
    # disjoint and exactly contiguous: 1..n*per with no gaps
    assert intervals[0][0] == 1
    for (s1, e1), (s2, e2) in zip(intervals, intervals[1:]):
        assert e1 < s2
        assert s2 == e1 + 1
    assert intervals[-1][1] == n * per
    assert m.fsync_count == n  # one fsync per fresh claim
