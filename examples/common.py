"""Shared helpers for the demo scripts. Stdlib only — runs with any python3.

Environment knobs:
  BASE_URL   service base URL            (default http://127.0.0.1:8080)
  COMPOSE    compose command             (default "docker compose")
  STOP_CMD   command to stop the service (default "<COMPOSE> stop allocator")
  START_CMD  command to start it again   (default "<COMPOSE> start allocator")
  WAL_FILE   WAL path on this machine    (default <repo>/data/allocator.wal)
"""
from __future__ import annotations

import json
import os
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BASE_URL = os.environ.get("BASE_URL", "http://127.0.0.1:8080").rstrip("/")
COMPOSE = os.environ.get("COMPOSE", "docker compose")
STOP_CMD = os.environ.get("STOP_CMD", f"{COMPOSE} stop allocator")
START_CMD = os.environ.get("START_CMD", f"{COMPOSE} start allocator")
WAL_FILE = Path(os.environ.get("WAL_FILE", str(ROOT / "data" / "allocator.wal")))


def http(method: str, path: str, body: dict | None = None, headers: dict | None = None,
         timeout: float = 10.0) -> tuple[int, dict]:
    req = urllib.request.Request(
        BASE_URL + path,
        data=json.dumps(body).encode() if body is not None else None,
        method=method,
    )
    req.add_header("Content-Type", "application/json")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode()
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode()
        return exc.code, json.loads(raw) if raw else {}


def wait_healthy(timeout_s: float = 60.0) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            status, _ = http("GET", "/healthz", timeout=2)
            if status == 200:
                return
        except OSError:
            pass
        time.sleep(0.5)
    raise SystemExit("FAIL: service did not become healthy in time")


def sh(cmd: str) -> None:
    print(f"  $ {cmd}")
    subprocess.run(cmd, shell=True, check=True, cwd=ROOT)


def show(label: str, body: dict) -> None:
    print(f"  {label}: {json.dumps(body, ensure_ascii=False)}")
