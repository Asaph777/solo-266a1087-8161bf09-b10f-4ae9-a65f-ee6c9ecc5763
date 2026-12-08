#!/usr/bin/env python3
"""Demo 4 — 旧卷里两张（或多张）送检单的完整 WAL 记录条码重叠。

流程：
  1. 停服；备份当前 WAL，写入可调规模的“撞号旧卷”夹具（完整记录 + 末尾半条）；
  2. 启服，记录从启动到可领号的耗时（含 WAL 恢复扫描）以及 /v1/state 的
     recovery 明细；
  3. 记录第一次按单号查询撞号明细的耗时；
  4. 校验：叠号旧单补打一律 409 range_overlap（整单拒绝），查询结果列出直接
     叠号的送检单和交叠号段；未叠号旧单照常取回原号段；新单从最大尾号 +1 起领；
  5. 再次重启，校验恢复结果与拒绝规则不变；
  6. 默认还原原 WAL（KEEP_WAL=1 可保留夹具现场）。

运行：python3 examples/demo4_old_overlap.py

环境变量：
  PAIRS        撞号单对数量（默认 200，可调规模）
  TAIL_ORDERS  叠号段之后的未撞号旧单数（默认 50）
  SIZE_SCALE   每单试片数的放大倍数（默认 1；调大可模拟更大的条码空间）
  KEEP_WAL     1 = 结束后保留夹具 WAL，不还原备份
"""
import os
import shutil
import time

from common import START_CMD, STOP_CMD, WAL_FILE, http, sh, show, wait_down, wait_healthy
from make_overlap_wal import build

PAIRS = int(os.environ.get("PAIRS", "200"))
TAIL_ORDERS = int(os.environ.get("TAIL_ORDERS", "50"))
SIZE_SCALE = int(os.environ.get("SIZE_SCALE", "1"))
KEEP_WAL = os.environ.get("KEEP_WAL", "0") == "1"

RUN = str(int(time.time()))


def start_and_time() -> tuple[float, dict]:
    """Run START_CMD and wait for health; return (start->healthy ms, state)."""
    t0 = time.perf_counter()
    sh(START_CMD)
    wait_healthy()
    ready_ms = (time.perf_counter() - t0) * 1000.0
    # include_orders=false: skip the full range table on huge old volumes
    status, st = http("GET", "/v1/state?include_orders=false", timeout=10)
    assert status == 200, (status, st)
    return ready_ms, st


def main() -> None:
    print("[1] stop service, back up the volume WAL, plant an overlapping old volume")
    sh(STOP_CMD)
    wait_down()
    backup = WAL_FILE.with_name(WAL_FILE.name + f".bak-demo4-{RUN}")
    had_wal = WAL_FILE.exists()
    if had_wal:
        shutil.copy2(WAL_FILE, backup)
        print(f"  backed up {WAL_FILE} -> {backup}")
    blob, summary = build(PAIRS, TAIL_ORDERS, SIZE_SCALE)
    WAL_FILE.parent.mkdir(parents=True, exist_ok=True)
    with open(WAL_FILE, "wb") as fh:
        fh.write(blob)
    clean = [o for o in summary["orders"] if "OV" not in o["order_id"]]
    first_pair = summary["orders"][0], summary["orders"][1]
    last_clean = clean[-1]
    pair_count = first_pair[0]["end"] - first_pair[0]["start"] + 1  # pieces per old order
    print(
        f"  fixture: {PAIRS} overlapping pairs + {TAIL_ORDERS} clean orders "
        f"(size_scale={SIZE_SCALE}); first pair {first_pair[0]['order_id']} "
        f"{first_pair[0]['start']}-{first_pair[0]['end']} vs "
        f"{first_pair[1]['order_id']} {first_pair[1]['start']}-{first_pair[1]['end']}; "
        f"last clean {last_clean['order_id']} {last_clean['start']}-{last_clean['end']}; "
        f"torn tail {summary['torn_bytes']} B"
    )

    try:
        print("[2] restart and time until the service can hand out a range")
        ready_ms, st = start_and_time()
        rec = st["recovery"]
        show("recovery", rec)
        print(f"  start -> /healthz ready: {ready_ms:.0f} ms")
        print(f"  in-process WAL replay (recovery_ms): {rec['recovery_ms']} ms")

        new_claim = {"order_id": f"D4-NEW-{RUN}", "count": 3, "station": "ST-04"}
        s, fresh = http("POST", "/v1/claims", new_claim)
        assert s == 200, (s, fresh)
        claimable_ms = ready_ms + fresh["total_ms"]  # start -> first range actually issued
        show("first new claim", fresh)
        print(f"  start -> first range issued: {claimable_ms:.0f} ms")
        max_tail = max(o["end"] for o in summary["orders"])
        assert fresh["start"] == max_tail + 1, (fresh, summary)  # max tail over all old ranges
        print(f"  new order starts at {fresh['start']} = max recorded tail ({max_tail}) + 1")

        print("[3] time the first overlap-detail lookup")
        t0 = time.perf_counter()
        s, queried = http("GET", f"/v1/claims/{first_pair[0]['order_id']}")
        lookup_ms = (time.perf_counter() - t0) * 1000.0
        assert s == 200, (s, queried)
        show(first_pair[0]["order_id"], queried)
        print(f"  first GET with overlap details: {lookup_ms:.2f} ms")
        assert queried["overlapped"] is True and queried["reprint_allowed"] is False
        assert queried["overlapping_orders"] == [first_pair[1]["order_id"]]
        assert queried["overlaps"][0]["overlap_start"] == first_pair[1]["start"]
        assert queried["overlaps"][0]["overlap_end"] == first_pair[0]["end"]

        print("[4] overlapped orders refuse re-print (whole order), clean one replays")
        for oid in (first_pair[0]["order_id"], first_pair[1]["order_id"]):
            s, refused = http("POST", "/v1/claims", {"order_id": oid, "count": pair_count})
            assert s == 409, (s, refused)
            d = refused["detail"]
            assert d["error"] == "range_overlap"
            show(f"{oid} re-print", d)
        s, clean_replay = http(
            "POST",
            "/v1/claims",
            {"order_id": last_clean["order_id"], "count": pair_count, "station": "ST-04"},
        )
        assert s == 200 and clean_replay["replayed"] is True, (s, clean_replay)
        assert (clean_replay["start"], clean_replay["end"]) == (last_clean["start"], last_clean["end"])
        show(f"{last_clean['order_id']} clean replay", clean_replay)

        print("[5] restart again: same recovery state, same refusal rule")
        sh(STOP_CMD)
        wait_down()
        ready_ms2, st2 = start_and_time()
        rec2 = st2["recovery"]
        print(f"  restart #2 start -> ready: {ready_ms2:.0f} ms "
              f"(recovery_ms {rec2['recovery_ms']} ms)")
        assert rec2["overlapping_orders"] == 2 * PAIRS, rec2
        assert st2["next_start"] == fresh["end"] + 1, (st2["next_start"], fresh)
        s, again = http(
            "POST", "/v1/claims", {"order_id": first_pair[0]["order_id"], "count": pair_count}
        )
        assert s == 409, (s, again)
        s, replay_new = http("POST", "/v1/claims", new_claim)
        assert s == 200 and replay_new["replayed"] is True, (s, replay_new)
        s, next = http("POST", "/v1/claims", {"order_id": f"D4-NEXT-{RUN}", "count": 2})
        assert s == 200 and next["start"] == fresh["end"] + 1, (s, next)
        show("next new order after restart #2", next)

        print(
            f"PASS demo4: {2 * PAIRS} overlapped old orders kept as-is, re-print refused; "
            f"start->claimable {claimable_ms:.0f} ms, first overlap lookup {lookup_ms:.2f} ms"
        )
    finally:
        sh(STOP_CMD)
        wait_down()
        if KEEP_WAL:
            print(f"  KEEP_WAL=1: fixture left at {WAL_FILE}; backup at {backup}")
        elif had_wal:
            shutil.copy2(backup, WAL_FILE)
            backup.unlink()
            print(f"  restored original WAL at {WAL_FILE}")
        else:
            WAL_FILE.unlink(missing_ok=True)
            print("  removed fixture WAL (there was none before)")


if __name__ == "__main__":
    main()
