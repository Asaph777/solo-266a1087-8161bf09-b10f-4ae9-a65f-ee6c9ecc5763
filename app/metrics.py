"""In-memory metrics: fsync counts and per-claim timings for the demos."""
from __future__ import annotations

import threading
from collections import deque


class Metrics:
    def __init__(self, recent_limit: int = 500):
        self._lock = threading.Lock()
        self._recent: deque[dict] = deque(maxlen=recent_limit)
        self.fsync_count = 0
        self.fsync_total_ms = 0.0
        self.claims_total = 0
        self.replays_total = 0
        self.conflicts_total = 0
        self.overlap_refusals_total = 0

    def record_fsync(self, ms: float) -> None:
        with self._lock:
            self.fsync_count += 1
            self.fsync_total_ms += ms

    def record_claim(self, entry: dict) -> None:
        with self._lock:
            self.claims_total += 1
            if entry.get("replayed"):
                self.replays_total += 1
            self._recent.append(entry)

    def record_conflict(self) -> None:
        with self._lock:
            self.conflicts_total += 1

    def record_overlap_refusal(self) -> None:
        with self._lock:
            self.overlap_refusals_total += 1

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "fsync_count": self.fsync_count,
                "fsync_total_ms": round(self.fsync_total_ms, 3),
                "claims_total": self.claims_total,
                "replays_total": self.replays_total,
                "conflicts_total": self.conflicts_total,
                "overlap_refusals_total": self.overlap_refusals_total,
                "recent_claims": list(self._recent),
            }
