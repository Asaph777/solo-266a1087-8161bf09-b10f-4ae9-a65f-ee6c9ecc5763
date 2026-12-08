"""Old-volume overlap recovery: keep records, refuse re-print, report overlaps."""
import os

import pytest

from app.allocator import Allocator, OverlapConflict
from app.metrics import Metrics
from app.wal import Wal, encode_record, scan


def write_old(path, records, torn: bytes = b"") -> int:
    blob = b"".join(encode_record(r) for r in records)
    with open(path, "wb") as fh:
        fh.write(blob + torn)
    return len(blob)


def make(tmp_path, delay_ms: int = 0, records: list[dict] | None = None, torn: bytes = b""):
    wal_path = str(tmp_path / "a.wal")
    if records is not None:
        write_old(wal_path, records, torn)
    metrics = Metrics()
    wal = Wal(wal_path, fsync_delay_ms=delay_ms)
    alloc = Allocator(wal, metrics)
    alloc.recover()
    return alloc, wal, metrics


def old_records() -> list[dict]:
    # Two old orders with one complete record each, sharing barcode 2.
    return [
        {"seq": 1, "order_id": "OLD-A", "start": 1, "count": 2, "ts": 1.0},  # 1-2
        {"seq": 2, "order_id": "OLD-B", "start": 2, "count": 2, "ts": 2.0},  # 2-3
        {"seq": 3, "order_id": "OLD-C", "start": 4, "count": 5, "ts": 3.0},  # 4-8, clean
    ]


def test_recovery_keeps_overlapping_records_and_computes_next_start(tmp_path):
    path = str(tmp_path / "a.wal")
    valid = write_old(path, old_records())
    a, _, _ = make(tmp_path, records=old_records())
    assert a.get("OLD-A").start == 1 and a.get("OLD-A").end == 2
    assert a.get("OLD-B").start == 2 and a.get("OLD-B").end == 3
    assert a.get("OLD-C").start == 4 and a.get("OLD-C").end == 8
    snap = a.snapshot()
    assert snap["next_start"] == 9  # max recorded tail (8) + 1
    assert snap["conflicted_order_ids"] == ["OLD-A", "OLD-B"]
    # the WAL bytes are untouched: no rewrite, no truncation of old records
    after = scan(path)
    assert not after.torn_tail
    assert after.valid_bytes == after.file_bytes == valid
    assert [r["order_id"] for r in after.records] == ["OLD-A", "OLD-B", "OLD-C"]


def test_overlapping_order_refused_even_with_matching_count(tmp_path):
    a, _, m = make(tmp_path, records=old_records())
    before = m.fsync_count
    with pytest.raises(OverlapConflict) as ei:
        a.claim("OLD-A", 2)
    assert ei.value.existing.start == 1 and ei.value.existing.end == 2
    assert ei.value.other_orders == ["OLD-B"]
    assert ei.value.details[0].overlap_start == 2
    assert ei.value.details[0].overlap_end == 2
    assert m.fsync_count == before  # no WAL write, no fresh fsync
    # and the count-mismatch path reports the overlap too, not a bland conflict
    with pytest.raises(OverlapConflict):
        a.claim("OLD-A", 7)
    assert m.fsync_count == before


def test_clean_old_order_replays_and_new_order_continues(tmp_path):
    a, _, m = make(tmp_path, records=old_records())
    r = a.claim("OLD-C", 5)
    assert r.replayed and (r.allocation.start, r.allocation.end) == (4, 8)
    new = a.claim("NEW-1", 3)
    assert not new.replayed
    assert (new.allocation.start, new.allocation.end) == (9, 11)
    assert m.fsync_count == 1  # only the new claim fsynced
    # new claim doesn't overlap anything, so it is replayable
    again = a.claim("NEW-1", 3)
    assert again.replayed and again.allocation.start == 9


def test_lookup_lists_direct_overlaps_and_segments(tmp_path):
    a, _, _ = make(tmp_path, records=old_records())
    q = a.lookup("OLD-A")
    assert q.overlapped and not q.as_dict()["reprint_allowed"]
    assert q.as_dict()["overlapping_orders"] == ["OLD-B"]
    assert q.as_dict()["overlaps"] == [
        {"order_id": "OLD-B", "start": 2, "end": 3, "overlap_start": 2, "overlap_end": 2}
    ]
    q = a.lookup("OLD-C")
    assert q.as_dict()["overlapped"] is False and q.as_dict()["reprint_allowed"] is True
    assert a.lookup("NOPE") is None


def test_restart_again_keeps_same_rules_and_old_bytes(tmp_path):
    path = str(tmp_path / "a.wal")
    write_old(path, old_records())
    a, _, _ = make(tmp_path)
    # first restart: refuse overlapped, allocate after max tail
    with pytest.raises(OverlapConflict):
        a.claim("OLD-B", 2)
    n = a.claim("NEW-1", 2)
    assert n.allocation.start == 9
    a.close()
    size_after_first = os.path.getsize(path)

    # second restart: identical recovery decisions, new order continues
    b, _, m2 = make(tmp_path)
    with pytest.raises(OverlapConflict):
        b.claim("OLD-A", 2)
    r = b.claim("NEW-1", 2)
    assert r.replayed and r.allocation.start == 9
    n2 = b.claim("NEW-2", 2)
    assert n2.allocation.start == 11
    assert b.snapshot()["next_start"] == 13
    # old records still byte-for-byte on disk, followed by the new ones
    scanned = scan(path)
    assert [r["order_id"] for r in scanned.records[:3]] == ["OLD-A", "OLD-B", "OLD-C"]
    assert size_after_first < os.path.getsize(path)


def test_overlap_with_torn_tail_keeps_valid_prefix(tmp_path):
    records = old_records()
    torn = encode_record({"seq": 4, "order_id": "OLD-HALF", "start": 9, "count": 3, "ts": 9.0})
    torn = torn[: len(torn) // 2]
    path = str(tmp_path / "a.wal")
    valid = write_old(path, records, torn)
    b, _, _ = make(tmp_path, records=records, torn=torn)
    assert b.get("OLD-HALF") is None
    planted = b.claim("NEW-1", 2)
    assert planted.allocation.start == 9  # torn record burned no numbers
    # the torn tail was removed; old bytes survive and the new record follows
    scanned = scan(path)
    assert not scanned.torn_tail
    assert scanned.valid_bytes == os.path.getsize(path)
    assert len(scanned.records) == 4 and scanned.records[0]["order_id"] == "OLD-A"
    assert scanned.records[-1]["order_id"] == "NEW-1"
    assert scanned.valid_bytes > valid
