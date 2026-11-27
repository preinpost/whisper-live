#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VENV_DIR="${VENV_DIR:-$SCRIPT_DIR/.venv}"
WLK_BIN="${WLK_BIN:-$VENV_DIR/bin/wlk}"
PYTHON_BIN="${PYTHON_BIN:-$VENV_DIR/bin/python}"

HOST="${HOST:-127.0.0.1}"
PORT="${PORT:-8001}"
BACKEND="${BACKEND:-qwen3-streaming}"
MODEL="${MODEL:-TeamUNIVA/qwen3_asr_1.7b_ko}"
LANGUAGE="${LANGUAGE:-ko}"

if [[ ! -x "$WLK_BIN" ]]; then
  echo "Error: wlk executable not found at $WLK_BIN" >&2
  exit 1
fi

is_port_in_use() {
  if command -v lsof >/dev/null 2>&1; then
    if lsof -nP -iTCP:"$PORT" -sTCP:LISTEN >/dev/null 2>&1; then
      return 0
    fi
  fi
  if [[ -x "$PYTHON_BIN" ]]; then
    if "$PYTHON_BIN" - "$HOST" "$PORT" <<'PY'
import socket
import sys

host = sys.argv[1]
port = int(sys.argv[2])
probe_host = "127.0.0.1" if host in ("0.0.0.0", "::", "") else host
try:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(0.5)
        if sock.connect_ex((probe_host, port)) == 0:
            sys.exit(0)
except OSError:
    pass
sys.exit(1)
PY
    then
      return 0
    fi
  fi
  return 1
}

if is_port_in_use; then
  echo "Error: port $PORT is already in use (HOST=$HOST). Override with PORT=<port> ./run_server.sh" >&2
  if command -v lsof >/dev/null 2>&1; then
    lsof -nP -iTCP:"$PORT" -sTCP:LISTEN >&2 || true
  fi
  exit 1
fi

exec "$WLK_BIN" \
  --host "$HOST" \
  --port "$PORT" \
  --pcm-input \
  --backend "$BACKEND" \
  --model "$MODEL" \
  --language "$LANGUAGE" \
  "$@"
