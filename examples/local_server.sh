#!/usr/bin/env bash
# Docker-less stand-in for the compose lifecycle, so the demos can be tried
# on a bare machine:  examples/local_server.sh start|stop|restart|status
#
# start  — launches uvicorn under a supervise loop (mimics
#          `restart: unless-stopped`) on 127.0.0.1:8080, WAL at data/allocator.wal
# stop   — stops supervisor and server (stays down, like `docker compose stop`)
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PY="$ROOT/.venv/bin/python"
[ -x "$PY" ] || PY="$(command -v python3)"
DATA="$ROOT/data"
SUP_PID="$DATA/supervisor.pid"
mkdir -p "$DATA"

export WAL_PATH="$DATA/allocator.wal"
export ENABLE_CRASH_INJECTION=1
export FSYNC_DELAY_MS=0

is_running() { [ -f "$SUP_PID" ] && kill -0 "$(cat "$SUP_PID")" 2>/dev/null; }

case "${1:-}" in
  start)
    if is_running; then echo "already running (supervisor pid $(cat "$SUP_PID"))"; exit 0; fi
    cd "$ROOT"
    nohup "$ROOT/examples/_supervise.sh" "$PY" -m uvicorn app.main:app \
      --host 127.0.0.1 --port 8080 >>"$DATA/server.log" 2>&1 &
    echo $! >"$SUP_PID"
    echo "started (supervisor pid $(cat "$SUP_PID")); log: $DATA/server.log"
    ;;
  stop)
    if is_running; then kill "$(cat "$SUP_PID")" 2>/dev/null || true; fi
    pkill -f "uvicorn app.main:app" 2>/dev/null || true
    rm -f "$SUP_PID"
    echo "stopped"
    ;;
  restart)
    "$0" stop
    sleep 1
    "$0" start
    ;;
  status)
    if is_running; then echo "running (supervisor pid $(cat "$SUP_PID"))"; else echo "not running"; fi
    ;;
  *)
    echo "usage: $0 start|stop|restart|status" >&2
    exit 2
    ;;
esac
