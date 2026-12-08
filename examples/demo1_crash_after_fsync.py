#!/usr/bin/env python3
"""Demo 1 — 刷盘后、回执前进程退出；重启后重试仍拿原号段。

流程：
  1. 订单 A 正常领 3 片；
  2. 订单 B 领 4 片，服务端写 WAL + fsync 成功后、HTTP 回执发出前进程退出
     （X-Inject-Crash: after-fsync 演示钩子，需 ENABLE_CRASH_INJECTION=1）；
  3. 容器按 restart 策略自动拉起（本地演示由 _supervise.sh 代劳）；
  4. 校验 B 的号段已持久化，重试取回原号段，改片数报 409，
     下一个新单紧接其后、无空洞无重叠。

运行：python3 examples/demo1_crash_after_fsync.py
"""
import time

from common import http, show, wait_healthy


def main() -> None:
    run = str(int(time.time()))
    order_a, order_b, order_c = f"D1-A-{run}", f"D1-B-{run}", f"D1-C-{run}"

    print("[1] wait for service")
    wait_healthy()

    print("[2] order A claims 3 pieces (normal)")
    s, a = http("POST", "/v1/claims", {"order_id": order_a, "count": 3, "station": "ST-01"})
    assert s == 200 and not a["replayed"], (s, a)
    show("A", a)

    print("[3] order B claims 4 pieces; service fsyncs then dies before the receipt")
    crashed = False
    try:
        http(
            "POST",
            "/v1/claims",
            {"order_id": order_b, "count": 4, "station": "ST-01"},
            headers={"X-Inject-Crash": "after-fsync"},
            timeout=5,
        )
    except OSError as exc:
        crashed = True
        print(f"  connection dropped as expected ({type(exc).__name__}: {exc})")
    if not crashed:
        raise SystemExit(
            "FAIL: expected the connection to drop. Is ENABLE_CRASH_INJECTION=1 set?"
        )

    print("[4] wait for the restart")
    wait_healthy()

    print("[5] B's crashed claim is durable")
    s, got = http("GET", f"/v1/claims/{order_b}")
    assert s == 200, (s, got)
    show("B (recovered)", got)
    assert got["start"] == a["end"] + 1 and got["count"] == 4

    print("[6] B retries -> original range back, idempotent replay")
    s, retry = http("POST", "/v1/claims", {"order_id": order_b, "count": 4, "station": "ST-01"})
    assert s == 200, (s, retry)
    show("B (retry)", retry)
    assert retry["replayed"] is True
    assert retry["start"] == got["start"] and retry["end"] == got["end"]

    print("[7] B retries with a different count -> 409 conflict")
    s, conflict = http("POST", "/v1/claims", {"order_id": order_b, "count": 5})
    assert s == 409, (s, conflict)
    show("B (count=5)", conflict["detail"])

    print("[8] next fresh order C continues right after B — no gap, no overlap")
    s, c = http("POST", "/v1/claims", {"order_id": order_c, "count": 2})
    assert s == 200, (s, c)
    show("C", c)
    assert c["start"] == got["end"] + 1

    print("PASS demo1: crash after fsync -> retry after restart got the original range")


if __name__ == "__main__":
    main()
