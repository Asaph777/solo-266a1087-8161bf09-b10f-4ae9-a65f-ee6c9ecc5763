#!/usr/bin/env python3
"""Old-volume overlap fixture: write complete WAL records with overlapping ranges.

The fixture is deliberately written with the *existing* WAL record format, so
the service replays it as ordinary old records and never rewrites them.

Layout (all default ranges are >= 1 and disjoint except where noted):

  * ``--pairs N`` overlapped order pairs, each a two-record pair:
        OV-<i>-A   start  1+3i  count 2   -> 1-2, 4-5, ...
        OV-<i>-B   start  2+3i  count 2   -> 2-3, 5-6, ...  (overlaps A on one number)
  * ``--tail-orders N`` clean orders after the overlap segment:
        OK-<i>     start 3*pairs+1+2i count 2
  * plus one torn (half-written) record after a clean record, to prove torn-tail
    recovery still applies to old volumes.

With defaults (``--pairs 2``) the fixture produces:

  OLD-OV-0-A 1-2, OLD-OV-0-B 2-3, OLD-OV-1-A 4-5, OLD-OV-1-B 5-6,
  OLD-OK-0 7-8, OLD-OK-1 9-10, OLD-TORN 11-14 (half record -> ignored)

Usage::

    python3 examples/make_overlap_wal.py --out /tmp/old.wal [--pairs N] [--tail-orders N]
                                         [--seed S] [--size-scale K]

``--size-scale K`` multiplies every range so the fixture can emulate a large
barcode space (e.g. ``--size-scale 100`` starts ranges around 100+); the shape
stays the same. Prints a JSON summary of the orders written.
"""
from __future__ import annotations

import argparse
import json
import math
import sys

from common import encode_record


def build(pairs: int, tail_orders: int, size_scale: int = 1, seed: int = 0) -> tuple[bytes, dict]:
    if pairs < 0 or tail_orders < 0 or size_scale < 1:
        raise ValueError("pairs/tail-orders must be >= 0 and size-scale >= 1")
    records: list[dict] = []
    seq = 0
    base = 1 + (seed % 5) * size_scale  # stagger starts a little per seed

    def add(order_id: str, start: int, count: int) -> None:
        nonlocal seq
        seq += 1
        records.append(
            {
                "seq": seq,
                "order_id": order_id,
                "start": start,
                "count": count,
                "ts": 1_700_000_000.0 + seq,
            }
        )

    cursor = base
    for i in range(pairs):
        # A: [c, c+1], B: [c+1, c+2] -> one shared number
        add(f"OLD-OV-{i}-A", cursor, 2 * size_scale)
        add(f"OLD-OV-{i}-B", cursor + size_scale, 2 * size_scale)
        cursor += 3 * size_scale  # next pair starts after both
    for i in range(tail_orders):
        add(f"OLD-OK-{i}", cursor, 2 * size_scale)
        cursor += 2 * size_scale
    # A clean record, then a torn copy of the next record: recovery must keep
    # the clean prefix and drop the half one, exactly as for new volumes.
    torn_start = cursor
    torn_record = {
        "seq": seq + 1,
        "order_id": "OLD-TORN",
        "start": torn_start,
        "count": 4 * size_scale,
        "ts": 1_700_000_000.0 + seq + 1,
    }
    blob = encode_record(torn_record)
    torn = blob[: math.ceil(len(blob) * 0.6)]  # cut inside the payload

    out = b"".join(encode_record(r) for r in records) + torn
    summary = {
        "orders": [
            {"order_id": r["order_id"], "start": r["start"], "end": r["start"] + r["count"] - 1}
            for r in records
        ],
        "torn_order": torn_record,
        "torn_bytes": len(torn),
        "valid_bytes": len(out) - len(torn),
        "total_bytes": len(out),
    }
    return out, summary


def main() -> None:
    ap = argparse.ArgumentParser(description="Write an old-volume overlap fixture WAL.")
    ap.add_argument("--out", required=True, help="WAL path to write (truncated if it exists)")
    ap.add_argument("--pairs", type=int, default=2, help="overlapping order pairs (default 2)")
    ap.add_argument("--tail-orders", type=int, default=2, help="clean orders after overlaps (default 2)")
    ap.add_argument("--size-scale", type=int, default=1, help="barcode-space multiplier (default 1)")
    ap.add_argument("--seed", type=int, default=0, help="shift the starting number (default 0)")
    args = ap.parse_args()

    try:
        blob, summary = build(args.pairs, args.tail_orders, args.size_scale, args.seed)
    except ValueError as exc:
        raise SystemExit(f"FAIL: {exc}") from exc
    with open(args.out, "wb") as fh:
        fh.write(blob)
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    print(f"wrote {len(blob)} bytes to {args.out}", file=sys.stderr)


if __name__ == "__main__":
    main()
