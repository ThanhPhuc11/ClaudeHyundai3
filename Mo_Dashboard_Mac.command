#!/usr/bin/env bash
set -euo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$DIR"

URL="http://127.0.0.1:8088"

if curl -fsS --max-time 1 "$URL/api/status" >/dev/null 2>&1; then
  echo "Dashboard dang chay san tai $URL — dang mo trinh duyet..."
  open "$URL"
  exit 0
fi

if [ -x "$DIR/.venv/bin/relay-dashboard" ]; then
  CMD=("$DIR/.venv/bin/relay-dashboard")
elif [ -x "$DIR/.venv/bin/python" ]; then
  CMD=("$DIR/.venv/bin/python" -m relay_bridge.dashboard)
else
  echo "Khong tim thay .venv trong $DIR"
  read -r -p "Nhan Enter de dong..."
  exit 1
fi

echo "Dang khoi dong TEST2 Dashboard tai $URL ..."
nohup "${CMD[@]}" >/tmp/relay_dashboard.log 2>&1 &

for _ in $(seq 1 30); do
  if curl -fsS --max-time 1 "$URL/api/status" >/dev/null 2>&1; then
    open "$URL"
    echo "Da mo $URL (log: /tmp/relay_dashboard.log)"
    exit 0
  fi
  sleep 0.3
done

echo "Khoi dong cham hon du kien. Xem log tai /tmp/relay_dashboard.log"
open "$URL"
