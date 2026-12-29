#!/bin/sh
ulimit -n 65535 2>/dev/null || true
ulimit -n 131072 2>/dev/null || true
cd "$(dirname "$0")" || exit 1
PY=""
for candidate in python3 python python3.13 python3.12 python3.11 python3.10; do
  if command -v "$candidate" >/dev/null 2>&1; then PY="$candidate"; break; fi
done
[ -n "$PY" ] || { echo 'Python 3 not found'; exit 1; }
exec "$PY" app.py
