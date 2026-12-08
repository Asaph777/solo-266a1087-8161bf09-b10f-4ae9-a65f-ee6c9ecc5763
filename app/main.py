"""FastAPI service: single-machine barcode-range allocator with WAL durability.

打标工位凭送检单号 + 试片数领一段连续条码：
  - 不同单的号段并发也不重叠（进程内锁串行化，先刷盘后改内存）；
  - 同单重试取回原号段（幂等）；片数变了报 409 冲突；
  - 旧卷里与他单叠号的完整记录原样保留，但该单拒绝整单补打（409 range_overlap），
    按单号查询时列出直接叠号的送检单与交叠号段；
  - 领号先写 WAL 并 fsync，刷盘成功才回执；
  - 崩溃恢复时重放 WAL，末尾半条记录截断忽略、不算领用；
  - 新单从所有已记录号段的最大尾号 +1 开始领。
"""
from __future__ import annotations

import os
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field

from .allocator import Allocator, CountConflict, OverlapConflict
from .metrics import Metrics
from .wal import Wal


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    return default if raw is None else raw.strip().lower() in {"1", "true", "yes", "on"}


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    return default if raw is None else int(raw)


class ClaimRequest(BaseModel):
    order_id: str = Field(min_length=1, max_length=128, description="送检单号")
    count: int = Field(ge=1, le=1_000_000, description="试片数")
    station: str | None = Field(default=None, max_length=64, description="打标工位号（可选，仅用于统计）")


class FsyncDelayRequest(BaseModel):
    ms: int = Field(ge=0, le=10_000)


def create_app(
    wal_path: str | None = None,
    fsync_delay_ms: int | None = None,
    enable_crash_injection: bool | None = None,
) -> FastAPI:
    wal_path = wal_path or os.environ.get("WAL_PATH", os.path.join("data", "allocator.wal"))
    if fsync_delay_ms is None:
        fsync_delay_ms = _env_int("FSYNC_DELAY_MS", 0)
    if enable_crash_injection is None:
        enable_crash_injection = _env_bool("ENABLE_CRASH_INJECTION", False)

    metrics = Metrics()
    wal = Wal(wal_path, fsync_delay_ms=fsync_delay_ms)
    allocator = Allocator(wal, metrics)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        t0 = time.perf_counter()
        info = allocator.recover().as_dict()
        info["recovery_ms"] = round((time.perf_counter() - t0) * 1000.0, 3)
        app.state.recovery = info
        yield
        allocator.close()

    app = FastAPI(title="barcode-allocator", version="1.0.0", lifespan=lifespan)
    app.state.metrics = metrics
    app.state.wal = wal
    app.state.allocator = allocator
    app.state.enable_crash_injection = enable_crash_injection

    @app.get("/healthz")
    async def healthz() -> dict:
        return {"status": "ok"}

    @app.post("/v1/claims")
    def claim(req: ClaimRequest, x_inject_crash: str | None = Header(default=None)) -> dict:
        t0 = time.perf_counter()
        try:
            result = allocator.claim(req.order_id, req.count)
        except OverlapConflict as exc:
            metrics.record_overlap_refusal()
            raise HTTPException(status_code=409, detail=exc.as_detail()) from exc
        except CountConflict as exc:
            metrics.record_conflict()
            raise HTTPException(
                status_code=409,
                detail={
                    "error": "count_conflict",
                    "order_id": exc.existing.order_id,
                    "existing_count": exc.existing.count,
                    "requested_count": exc.requested_count,
                    "existing_range": [exc.existing.start, exc.existing.end],
                },
            ) from exc
        total_ms = (time.perf_counter() - t0) * 1000.0
        alloc = result.allocation
        metrics.record_claim(
            {
                "ts": time.time(),
                "station": req.station,
                "order_id": alloc.order_id,
                "start": alloc.start,
                "end": alloc.end,
                "count": alloc.count,
                "replayed": result.replayed,
                "wait_ms": round(result.wait_ms, 3),
                "fsync_ms": round(result.fsync_ms, 3),
                "total_ms": round(total_ms, 3),
            }
        )
        if app.state.enable_crash_injection and x_inject_crash == "after-fsync":
            # 演示钩子：模拟“刷盘后、回执前断电”。WAL 已持久化，进程直接退出，
            # 响应永远发不出去；客户端稍后重试应取回原号段。
            os._exit(1)
        return {
            "order_id": alloc.order_id,
            "start": alloc.start,
            "end": alloc.end,
            "count": alloc.count,
            "replayed": result.replayed,
            "wait_ms": round(result.wait_ms, 3),
            "fsync_ms": round(result.fsync_ms, 3),
            "total_ms": round(total_ms, 3),
        }

    @app.get("/v1/claims/{order_id}")
    def get_claim(order_id: str) -> dict:
        found = allocator.lookup(order_id)
        if found is None:
            raise HTTPException(status_code=404, detail={"error": "not_found", "order_id": order_id})
        return found.as_dict()

    @app.get("/v1/state")
    def state(include_orders: bool = True) -> dict:
        snap = allocator.snapshot()
        body = {
            "next_start": snap["next_start"],
            "orders_total": len(snap["orders"]),
            "conflicted_orders": snap["conflicted_orders"],
            "conflicted_order_ids": snap["conflicted_order_ids"],
            "recovery": getattr(app.state, "recovery", None),
        }
        if include_orders:
            body["orders"] = snap["orders"]
        return body

    @app.get("/metrics")
    def get_metrics() -> dict:
        snap = metrics.snapshot()
        snap["wal"] = {"path": wal.path, "fsync_delay_ms": wal.fsync_delay_ms}
        snap["recovery"] = getattr(app.state, "recovery", None)
        return snap

    @app.post("/admin/fsync-delay")
    def set_fsync_delay(req: FsyncDelayRequest) -> dict:
        old = wal.fsync_delay_ms
        wal.fsync_delay_ms = req.ms
        return {"old_ms": old, "new_ms": req.ms}

    return app


app = create_app()
