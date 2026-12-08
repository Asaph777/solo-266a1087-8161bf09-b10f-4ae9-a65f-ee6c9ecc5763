"""Core allocation logic: contiguous, non-overlapping barcode ranges.

A range counts as issued if and only if its WAL record is complete and
fsync'd. The in-memory map is just a cache of the WAL, rebuilt on startup.
The threading lock serializes claim() so concurrent stations can never
receive overlapping ranges.

Old volumes may contain complete records whose ranges overlap (written by an
older/buggy version). Those records are kept byte-for-byte in the WAL, but an
order whose range directly overlaps another order's range is *never* re-issued:
re-printing it could put two different inspection orders on the same barcode.
The conflict set is rebuilt from the WAL on every startup, so the same rule
applies after each restart.
"""
from __future__ import annotations

import heapq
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


@dataclass(frozen=True)
class OverlapDetail:
    """One directly overlapping order and the shared barcode segment."""

    order_id: str  # the *other* inspection order
    start: int  # that order's full range
    end: int
    overlap_start: int  # shared segment (inclusive)
    overlap_end: int

    def as_dict(self) -> dict:
        return {
            "order_id": self.order_id,
            "start": self.start,
            "end": self.end,
            "overlap_start": self.overlap_start,
            "overlap_end": self.overlap_end,
        }


class CountConflict(Exception):
    """Same inspection order re-claiming with a different piece count."""

    def __init__(self, existing: Allocation, requested_count: int):
        super().__init__(
            f"order {existing.order_id!r} already holds {existing.count} pieces "
            f"(range {existing.start}-{existing.end}), got request for {requested_count}"
        )
        self.existing = existing
        self.requested_count = requested_count


class OverlapConflict(Exception):
    """Order's recorded range overlaps another order: re-print is refused."""

    def __init__(self, existing: Allocation, details: list[OverlapDetail], requested_count: int):
        super().__init__(
            f"order {existing.order_id!r} range {existing.start}-{existing.end} "
            f"overlaps {len(details)} other order(s); re-print refused"
        )
        self.existing = existing
        self.details = details
        self.requested_count = requested_count

    @property
    def other_orders(self) -> list[str]:
        return [d.order_id for d in self.details]

    def as_detail(self) -> dict:
        return {
            "error": "range_overlap",
            "order_id": self.existing.order_id,
            "existing_range": [self.existing.start, self.existing.end],
            "existing_count": self.existing.count,
            "requested_count": self.requested_count,
            "overlapping_orders": self.other_orders,
            "overlaps": [d.as_dict() for d in self.details],
        }


@dataclass(frozen=True)
class ClaimResult:
    allocation: Allocation
    replayed: bool  # True = idempotent replay of an existing claim
    wait_ms: float  # time spent waiting for the allocation lock
    fsync_ms: float


@dataclass(frozen=True)
class ClaimLookup:
    """Result of GET /v1/claims/{order_id}: range plus overlap audit."""

    allocation: Allocation
    details: list[OverlapDetail]

    @property
    def overlapped(self) -> bool:
        return bool(self.details)

    def as_dict(self) -> dict:
        return {
            "order_id": self.allocation.order_id,
            "start": self.allocation.start,
            "end": self.allocation.end,
            "count": self.allocation.count,
            "overlapped": self.overlapped,
            "reprint_allowed": not self.overlapped,
            "overlapping_orders": [d.order_id for d in self.details],
            "overlaps": [d.as_dict() for d in self.details],
        }


@dataclass(frozen=True)
class RecoveryInfo:
    records_replayed: int
    orders: int
    next_start: int
    torn_tail: bool
    truncated_bytes: int
    wal_bytes: int
    overlapping_orders: int = 0
    overlapping_pairs: int = 0
    overlap_segments: int = 0

    def as_dict(self) -> dict:
        return {
            "records_replayed": self.records_replayed,
            "orders": self.orders,
            "next_start": self.next_start,
            "torn_tail": self.torn_tail,
            "truncated_bytes": self.truncated_bytes,
            "wal_bytes": self.wal_bytes,
            "overlapping_orders": self.overlapping_orders,
            "overlapping_pairs": self.overlapping_pairs,
            "overlap_segments": self.overlap_segments,
        }


def _scan_overlaps(
    allocations: dict[str, Allocation],
) -> tuple[set[str], int, int]:
    """Find directly overlapping orders without enumerating every pair.

    Sweep line over ranges sorted by start, with a min-heap of active ends.
    Returns (conflicted order ids, number of overlapping order pairs, number of
    merged overlap segments). Recovery stays O(n log n) on large old volumes.
    """
    ranges = sorted(
        (a.start, a.end, a.order_id) for a in allocations.values() if a.count > 0
    )
    conflicted: set[str] = set()
    pairs = 0
    active: list[tuple[int, str]] = []  # (end, order_id) for intervals still open
    max_end = 0
    for idx, (start, end, oid) in enumerate(ranges):
        # A range conflicts when it reaches back over an already-seen range, or
        # when the next range starts before it ends. Any range in an
        # overlapping pair is caught by at least one of these two checks.
        reaches_back = max_end >= start
        reaches_forward = idx + 1 < len(ranges) and ranges[idx + 1][0] <= end
        if reaches_back or reaches_forward:
            conflicted.add(oid)
        while active and active[0][0] < start:
            heapq.heappop(active)
        pairs += len(active)  # every still-open range intersects this one
        heapq.heappush(active, (end, oid))
        max_end = max(max_end, end)
    segments: list[list[int]] = []
    for start, end, _oid in ranges:
        if segments and start <= segments[-1][1]:
            segments[-1][1] = max(segments[-1][1], end)
        else:
            segments.append([start, end])
    return conflicted, pairs, len(segments)


def _overlap_details(
    order_id: str, alloc: Allocation, allocations: dict[str, Allocation]
) -> list[OverlapDetail]:
    """All orders whose recorded range directly overlaps ``alloc``'s range."""
    details: list[OverlapDetail] = []
    for other in allocations.values():
        if other.order_id == order_id or other.count <= 0:
            continue
        lo = max(alloc.start, other.start)
        hi = min(alloc.end, other.end)
        if lo <= hi:
            details.append(OverlapDetail(other.order_id, other.start, other.end, lo, hi))
    details.sort(key=lambda d: (d.overlap_start, d.order_id))
    return details


class Allocator:
    def __init__(self, wal: Wal, metrics: Metrics | None = None):
        self._wal = wal
        self._metrics = metrics
        self._lock = threading.Lock()
        self._allocations: dict[str, Allocation] = {}
        self._conflicted: set[str] = set()
        self._next_start = 1
        self._seq = 0

    def recover(self) -> RecoveryInfo:
        """Rebuild state from the WAL, truncating a torn tail if present.

        Old records are replayed exactly as stored; overlapping ones are
        indexed but never rewritten or dropped.
        """
        result = scan(self._wal.path)
        for rec in result.records:
            alloc = Allocation(str(rec["order_id"]), int(rec["start"]), int(rec["count"]))
            self._allocations[alloc.order_id] = alloc
            if alloc.count > 0:
                # New orders always start after the highest recorded tail.
                self._next_start = max(self._next_start, alloc.start + alloc.count)
            self._seq = max(self._seq, int(rec.get("seq", 0)))
        self._conflicted, pairs, segments = _scan_overlaps(self._allocations)
        self._wal.open(truncate_to=result.valid_bytes if result.torn_tail else None)
        return RecoveryInfo(
            records_replayed=len(result.records),
            orders=len(self._allocations),
            next_start=self._next_start,
            torn_tail=result.torn_tail,
            truncated_bytes=result.file_bytes - result.valid_bytes,
            wal_bytes=result.file_bytes,
            overlapping_orders=len(self._conflicted),
            overlapping_pairs=pairs,
            overlap_segments=segments,
        )

    def claim(self, order_id: str, count: int) -> ClaimResult:
        t0 = time.perf_counter()
        with self._lock:
            wait_ms = (time.perf_counter() - t0) * 1000.0
            existing = self._allocations.get(order_id)
            if existing is not None:
                # An order whose recorded range overlaps another order's range
                # must never be re-printed, even if the count matches: two
                # inspection orders could end up on the same barcode. This
                # takes precedence over the count check so the station always
                # sees the overlap reason.
                if order_id in self._conflicted:
                    details = _overlap_details(order_id, existing, self._allocations)
                    raise OverlapConflict(existing, details, count)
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

    def lookup(self, order_id: str) -> ClaimLookup | None:
        """Range plus directly overlapping orders, for the labeling station audit.

        The conflict set answers most queries in O(1); overlap details are only
        computed for orders that actually overlap another range.
        """
        with self._lock:
            alloc = self._allocations.get(order_id)
            if alloc is None:
                return None
            details = (
                _overlap_details(order_id, alloc, self._allocations)
                if order_id in self._conflicted
                else []
            )
            return ClaimLookup(alloc, details)

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "next_start": self._next_start,
                "conflicted_orders": len(self._conflicted),
                "conflicted_order_ids": sorted(self._conflicted),
                "orders": {
                    oid: {"start": a.start, "end": a.end, "count": a.count}
                    for oid, a in sorted(self._allocations.items())
                },
            }

    def close(self) -> None:
        self._wal.close()
