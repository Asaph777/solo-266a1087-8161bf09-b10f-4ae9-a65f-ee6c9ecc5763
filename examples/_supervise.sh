#!/usr/bin/env bash
# Restart-loop around a command: mimics `restart: unless-stopped` for
# docker-less demo runs. Used by local_server.sh.
set -u
while true; do
  "$@"
  rc=$?
  echo "[supervise] child exited rc=$rc — restarting in 1s"
  sleep 1
done
