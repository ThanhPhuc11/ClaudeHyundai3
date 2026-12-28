#!/usr/bin/env bash
set -euo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$DIR"

URL="http://127.0.0.1:8088"

if [ ! -x "$DIR/.venv/bin/python" ]; then
  echo "Khong tim thay .venv trong $DIR"
  echo "Hay chay: python3 -m venv .venv && .venv/bin/pip install -e bridge"
  read -r -p "Nhan Enter de dong..."
  exit 1
fi

# .venv cu (tao truoc khi them pillow) co the thieu thu vien: kiem tra va cai lai neu can.
PY="$DIR/.venv/bin/python"
if ! "$PY" -c "import relay_bridge, PIL, paho.mqtt" >/dev/null 2>&1; then
  echo "Thieu thu vien (relay_bridge / pillow / paho-mqtt). Dang cai: pip install -e bridge ..."
  if ! "$PY" -m pip install -e "$DIR/bridge"; then
    echo "Cai thu vien that bai. Kiem tra mang roi chay lai: .venv/bin/pip install -e bridge"
    read -r -p "Nhan Enter de dong..."
    exit 1
  fi
fi

if [ -x "$DIR/.venv/bin/relay-dashboard" ]; then
  CMD=("$DIR/.venv/bin/relay-dashboard")
else
  CMD=("$PY" -m relay_bridge.dashboard)
fi

if curl -fsS --max-time 1 "$URL/api/status" >/dev/null 2>&1; then
  echo "Dashboard dang chay san tai $URL — dang mo trinh duyet..."
  open "$URL"
  exit 0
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
