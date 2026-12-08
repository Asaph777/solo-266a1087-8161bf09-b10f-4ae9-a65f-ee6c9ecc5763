#!/usr/bin/env python3
"""Demo 2 — WAL 末尾只有半条记录时的恢复。

流程：
  1. 订单 A、B 正常领号；
  2. 停服，往 WAL 末尾追加半条记录（模拟断电时的撕裂写）；
  3. 启服，校验：A、B 原号段保留；半条不算领用（查不到、号也没被烧掉）；
     恢复日志报告截断；新订单 C 紧接 B 之后领号，服务照常。

运行：python3 examples/demo2_torn_wal.py
停止/启动命令默认走 docker compose，可用 STOP_CMD / START_CMD 覆盖；
WAL 文件路径用 WAL_FILE 覆盖（默认 <repo>/data/allocator.wal）。
"""
import json
import struct
import time
import zlib

from common import START_CMD, STOP_CMD, WAL_FILE, http, sh, show, wait_healthy


def encode(record: dict) -> bytes:
    """与 app/wal.py 相同的记录格式。"""
    payload = json.dumps(record, separators=(",", ":"), sort_keys=True).encode()
    return b"WL" + struct.pack(">I", len(payload)) + payload + struct.pack(
        ">I", zlib.crc32(payload) & 0xFFFFFFFF
    )


def main() -> None:
    run = str(int(time.time()))
    order_a = f"D2-A-{run}"
    order_b = f"D2-B-{run}"
    order_half = f"D2-HALF-{run}"
    order_c = f"D2-C-{run}"

    print("[1] wait for service, then A and B claim ranges")
    wait_healthy()
    s, a = http("POST", "/v1/claims", {"order_id": order_a, "count": 2, "station": "ST-02"})
    assert s == 200, (s, a)
    s, b = http("POST", "/v1/claims", {"order_id": order_b, "count": 3, "station": "ST-02"})
    assert s == 200, (s, b)
    show("A", a)
    show("B", b)

    print("[2] stop the service, then append a torn (half-written) record to the WAL")
    sh(STOP_CMD)
    blob = encode({"seq": 999, "order_id": order_half, "start": b["end"] + 1, "count": 5, "ts": time.time()})
    torn = blob[: len(blob) // 2 + 3]  # 截断在 payload 中间，CRC 缺失
    with open(WAL_FILE, "ab") as fh:
        fh.write(torn)
    print(f"  appended {len(torn)} torn bytes (of a {len(blob)}-byte record) to {WAL_FILE}")

    print("[3] start the service again")
    sh(START_CMD)
    wait_healthy()

    print("[4] previously issued ranges survived")
    s, ga = http("GET", f"/v1/claims/{order_a}")
    assert s == 200 and ga["start"] == a["start"] and ga["end"] == a["end"], (s, ga)
    s, gb = http("GET", f"/v1/claims/{order_b}")
    assert s == 200 and gb["start"] == b["start"] and gb["end"] == b["end"], (s, gb)
    show("A (recovered)", ga)
    show("B (recovered)", gb)

    print("[5] the half record does NOT count as a claim")
    s, not_found = http("GET", f"/v1/claims/{order_half}")
    assert s == 404, (s, not_found)
    print(f"  GET /v1/claims/{order_half} -> 404 (not issued)")

    print("[6] recovery reported the torn tail and truncated it")
    s, st = http("GET", "/v1/state")
    rec = st["recovery"]
    show("recovery", rec)
    assert rec["torn_tail"] is True
    assert rec["truncated_bytes"] == len(torn)
    assert st["next_start"] == b["end"] + 1

    print("[7] service keeps taking orders; C gets the very next numbers")
    s, c = http("POST", "/v1/claims", {"order_id": order_c, "count": 2, "station": "ST-02"})
    assert s == 200, (s, c)
    show("C", c)
    assert c["start"] == b["end"] + 1

    print("PASS demo2: torn tail ignored, prior ranges kept, service continues")


if __name__ == "__main__":
    main()
