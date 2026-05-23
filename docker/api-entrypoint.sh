#!/usr/bin/env bash
set -euo pipefail

export PYTHONPATH="${PYTHONPATH:-/app}"

until python - <<'PY'
import os
import socket
h = os.environ.get("POSTGRES_HOST", "localhost")
p = int(os.environ.get("POSTGRES_PORT", "5432"))
s = socket.socket()
try:
    s.connect((h, p))
except OSError:
    raise SystemExit(1)
finally:
    s.close()
PY
do
  echo "waiting for postgres..."
  sleep 1
done

python -m alembic upgrade head

exec uvicorn alphastream.api.main:app --host "${API_HOST:-0.0.0.0}" --port "${API_PORT:-8000}"
