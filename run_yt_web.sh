#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VENV_DIR="${VENV_DIR:-$SCRIPT_DIR/.venv}"
PYTHON_BIN="${PYTHON_BIN:-$VENV_DIR/bin/python}"
YT_WEB_APP="${YT_WEB_APP:-$SCRIPT_DIR/yt_web.py}"

HOST="${HOST:-127.0.0.1}"
PORT="${PORT:-8002}"
WS_URL="${WS_URL:-ws://127.0.0.1:8001/asr}"

if [[ ! -x "$PYTHON_BIN" ]]; then
  echo "Error: python executable not found at $PYTHON_BIN" >&2
  exit 1
fi

if [[ ! -f "$YT_WEB_APP" ]]; then
  echo "Error: yt_web.py not found at $YT_WEB_APP" >&2
  exit 1
fi

is_port_in_use() {
  if command -v lsof >/dev/null 2>&1; then
    if lsof -nP -iTCP:"$PORT" -sTCP:LISTEN >/dev/null 2>&1; then
      return 0
    fi
  fi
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
  return 1
}

if is_port_in_use; then
  echo "Error: port $PORT is already in use (HOST=$HOST). Override with PORT=<port> ./run_yt_web.sh" >&2
  if command -v lsof >/dev/null 2>&1; then
    lsof -nP -iTCP:"$PORT" -sTCP:LISTEN >&2 || true
  fi
  exit 1
fi

TS_DNS=""
if command -v tailscale >/dev/null 2>&1; then
  TS_DNS="$(tailscale status --json 2>/dev/null | "$PYTHON_BIN" -c 'import json,sys; d=json.load(sys.stdin); print((d.get("Self",{}).get("DNSName") or "").rstrip("."))' 2>/dev/null || true)"
fi
TS_HOST="${TS_DNS:-<your-tailscale-host>.ts.net}"

echo "============================================================"
echo " YouTube Live 실시간 전사 웹 뷰어 (WhisperLiveKit)"
echo "============================================================"
echo " - 웹 뷰어 접속 주소 : http://${HOST}:${PORT}"
echo " - 연결 대상 WLK 서버: ${WS_URL}"
echo " - Tailscale Serve   : tailscale serve --bg ${PORT}"
echo " - Tailscale HTTPS   : https://${TS_HOST} (wss:// 자동 전환)"
echo " - 안내: 터미널 1에 ./run_server.sh (:8001)가 떠 있어야 합니다."
echo "============================================================"

exec "$PYTHON_BIN" "$YT_WEB_APP" \
  --host "$HOST" \
  --port "$PORT" \
  --ws-url "$WS_URL" \
  "$@"
