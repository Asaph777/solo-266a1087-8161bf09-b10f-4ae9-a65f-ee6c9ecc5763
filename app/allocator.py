"""Core allocation logic: contiguous, non-overlapping barcode ranges.

A range counts as issued if and only if its WAL record is complete and
fsync'd. The in-memory map is just a cache of the WAL, rebuilt on startup.
The threading lock serializes claim() so concurrent stations can never
receive overlapping ranges.
"""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass

from .metrics import Metrics
from .wal import Wal, scan


@dataclass(frozen=True)
class Allocation:
    order_id: str
    start: int
    count: int

    @property
    def end(self) -> int:
        return self.start + self.count - 1


class CountConflict(Exception):
    """Same inspection order re-claiming with a different piece count."""

    def __init__(self, existing: Allocation, requested_count: int):
        super().__init__(
            f"order {existing.order_id!r} already holds {existing.count} pieces "
            f"(range {existing.start}-{existing.end}), got request for {requested_count}"
        )
        self.existing = existing
        self.requested_count = requested_count


@dataclass(frozen=True)
class ClaimResult:
    allocation: Allocation
    replayed: bool  # True = idempotent replay of an existing claim
    wait_ms: float  # time spent waiting for the allocation lock
    fsync_ms: float


@dataclass(frozen=True)
class RecoveryInfo:
    records_replayed: int
    orders: int
    next_start: int
    torn_tail: bool
    truncated_bytes: int
    wal_bytes: int

    def as_dict(self) -> dict:
        return {
            "records_replayed": self.records_replayed,
            "orders": self.orders,
            "next_start": self.next_start,
            "torn_tail": self.torn_tail,
            "truncated_bytes": self.truncated_bytes,
            "wal_bytes": self.wal_bytes,
        }


class Allocator:
    def __init__(self, wal: Wal, metrics: Metrics | None = None):
        self._wal = wal
        self._metrics = metrics
        self._lock = threading.Lock()
        self._allocations: dict[str, Allocation] = {}
        self._next_start = 1
        self._seq = 0

    def recover(self) -> RecoveryInfo:
        """Rebuild state from the WAL, truncating a torn tail if present."""
        result = scan(self._wal.path)
        for rec in result.records:
            alloc = Allocation(str(rec["order_id"]), int(rec["start"]), int(rec["count"]))
            self._allocations[alloc.order_id] = alloc
            self._next_start = max(self._next_start, alloc.start + alloc.count)
            self._seq = max(self._seq, int(rec.get("seq", 0)))
        self._wal.open(truncate_to=result.valid_bytes if result.torn_tail else None)
        return RecoveryInfo(
            records_replayed=len(result.records),
            orders=len(self._allocations),
            next_start=self._next_start,
            torn_tail=result.torn_tail,
            truncated_bytes=result.file_bytes - result.valid_bytes,
            wal_bytes=result.file_bytes,
        )

    def claim(self, order_id: str, count: int) -> ClaimResult:
        t0 = time.perf_counter()
        with self._lock:
            wait_ms = (time.perf_counter() - t0) * 1000.0
            existing = self._allocations.get(order_id)
            if existing is not None:
                if existing.count != count:
                    raise CountConflict(existing, count)
                # Idempotent replay: no new write, no fsync needed.
                return ClaimResult(existing, True, wait_ms, 0.0)
            alloc = Allocation(order_id, self._next_start, count)
            self._seq += 1
            record = {
                "seq": self._seq,
                "order_id": order_id,
                "start": alloc.start,
                "count": count,
                "ts": time.time(),
            }
            # Fsync first, then update memory. If append raises, no in-memory
            # state changes and the range is not burned.
            fsync_ms = self._wal.append(record)
            self._allocations[order_id] = alloc
            self._next_start += count
            if self._metrics is not None:
                self._metrics.record_fsync(fsync_ms)
            return ClaimResult(alloc, False, wait_ms, fsync_ms)

    def get(self, order_id: str) -> Allocation | None:
        with self._lock:
            return self._allocations.get(order_id)

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "next_start": self._next_start,
                "orders": {
                    oid: {"start": a.start, "end": a.end, "count": a.count}
                    for oid, a in sorted(self._allocations.items())
                },
            }

    def close(self) -> None:
        self._wal.close()
