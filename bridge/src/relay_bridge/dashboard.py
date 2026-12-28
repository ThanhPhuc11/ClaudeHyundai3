#!/usr/bin/env python3
"""TEST2 local web dashboard: http://127.0.0.1:8088

Quan ly 2 tien trinh con:
    proxy_a.py --listen 127.0.0.1:<proxy-port>     (may A -> EMQX)
    run_b.py --mock | --agent | --base-url URL | --tcp-port N (may B -> ESP32-S3 native USB)
Gui thu GET/POST/PUT/PATCH/DELETE/SSE qua proxy A, luu lich su, va stream log
stdout/stderr cua ca hai tien trinh ve trinh duyet (SSE).

    .venv/bin/python TEST2/dashboard.py
    .venv/bin/python TEST2/dashboard.py --port 8088 --proxy-port 8080 --no-autostart

Chi lang nghe tren 127.0.0.1. Khong bao gio tra ve EMQX_PASSWORD / RELAY_API_KEY.
"""

import argparse
import json
import os
import signal
import subprocess
import sys
import threading
import time
from collections import deque
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

HERE = Path(__file__).resolve().parent
# bridge/src/relay_bridge/dashboard.py -> project root is 3 levels up.
ROOT = HERE.parents[2]  # HERE is the package dir
DEV_DIR = ROOT / "TEST2"  # legacy spool + TEST2/.env live here

import httpx  # noqa: E402

from relay_bridge.mqtt_common import env_candidates, load_env  # noqa: E402

NATIVE_VID = 0x303A
LOG_MAX = 500
HISTORY_MAX = 200
BODY_STORE_MAX = 256 * 1024
REQ_BODY_MAX = 32 * 1024 * 1024  # dashboard tester may carry a 20 MiB relay body as JSON
SECRET_KEYS = ("EMQX_PASSWORD", "RELAY_API_KEY")


def now_text():
    return datetime.now().strftime("%H:%M:%S.%f")[:-3]


def now_full():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


class Secrets:
    """Collect secret values so they can be masked in logs and API output."""

    def __init__(self):
        self.values = set()
        self.refresh()

    def refresh(self):
        found = set()
        for key in SECRET_KEYS:
            v = os.environ.get(key)
            if v:
                found.add(v)
        for env_file in env_candidates():
          if env_file.is_file():
            try:
                for raw in env_file.read_text(encoding="utf-8").splitlines():
                    line = raw.strip()
                    if line.startswith("export "):
                        line = line[7:]
                    if "=" not in line or line.startswith("#"):
                        continue
                    k, v = line.split("=", 1)
                    v = v.strip().strip("\"'")
                    if k.strip() in SECRET_KEYS and v:
                        found.add(v)
            except OSError:
                pass
        self.values = {v for v in found if len(v) >= 4}

    def mask(self, text):
        if not text:
            return text
        for v in self.values:
            if v in text:
                text = text.replace(v, "***")
        return text


SECRETS = Secrets()


class LogBuffer:
    def __init__(self, maxlen=LOG_MAX):
        self.cv = threading.Condition()
        self.lines = deque(maxlen=maxlen)
        self.seq = 0

    def add(self, source, text):
        text = SECRETS.mask(text.rstrip("\r\n"))
        with self.cv:
            self.seq += 1
            item = {"seq": self.seq, "t": now_text(), "src": source, "line": text}
            self.lines.append(item)
            self.cv.notify_all()
        return item

    def snapshot(self):
        with self.cv:
            return list(self.lines), self.seq

    def clear(self):
        with self.cv:
            self.lines.clear()
            self.cv.notify_all()

    def wait_after(self, seq, timeout):
        with self.cv:
            if self.seq <= seq:
                self.cv.wait(timeout)
            return [x for x in self.lines if x["seq"] > seq], self.seq


LOGS = LogBuffer()


def native_usb_ports():
    try:
        from serial.tools import list_ports
    except Exception:
        return []
    return sorted(p.device for p in list_ports.comports() if p.vid == NATIVE_VID)


class ManagedProc:
    def __init__(self, name, label):
        self.name = name
        self.label = label
        self.lock = threading.RLock()
        self.proc = None
        self.cmd = None
        self.started_at = None
        self.exit_code = None
        self.mode = None
        self.detail = {}
        self.state = {}  # parsed from output

    def running(self):
        return self.proc is not None and self.proc.poll() is None

    def start(self, cmd, mode=None, detail=None):
        with self.lock:
            if self.running():
                return False
            env = dict(os.environ)
            env["PYTHONUNBUFFERED"] = "1"
            self.proc = subprocess.Popen(
                cmd, cwd=str(ROOT), stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                stdin=subprocess.DEVNULL, env=env, start_new_session=True,
            )
            self.cmd = cmd
            self.mode = mode
            self.detail = detail or {}
            self.started_at = time.time()
            self.exit_code = None
            self.state = {}
            proc = self.proc
            LOGS.add("dashboard", f"[dashboard] khoi dong {self.label}: {' '.join(self._safe_cmd(cmd))}")
            threading.Thread(target=self._reader, args=(proc,), daemon=True,
                             name=f"read-{self.name}").start()
            return True

    @staticmethod
    def _safe_cmd(cmd):
        return [Path(c).name if c.endswith(".py") else c for c in cmd[1:]]

    def _reader(self, proc):
        try:
            for raw in iter(proc.stdout.readline, b""):
                line = raw.decode("utf-8", "replace")
                self._observe(line)
                try:
                    parse_flow_line(self.name, line)
                except Exception:
                    pass
                LOGS.add(self.name, line)
        except Exception as exc:
            LOGS.add("dashboard", f"[dashboard] loi doc log {self.label}: {exc}")
        code = proc.wait()
        with self.lock:
            if self.proc is proc:
                self.exit_code = code
                self.state["connected"] = False
                self.state["usb_open"] = False
        LOGS.add("dashboard", f"[dashboard] {self.label} da thoat (ma {code})")

    def _observe(self, line):
        with self.lock:
            if self.name == "proxy_a":
                if "MQTT connected" in line or "[proxy-a] subscribed" in line:
                    self.state["connected"] = True
                elif "MQTT disconnected" in line or "connect refused" in line:
                    self.state["connected"] = False
            else:
                if line.startswith("Mo /dev/") or line.startswith("Mo "):
                    self.state["usb_open"] = True
                    parts = line.split()
                    if len(parts) > 1:
                        self.state["open_port"] = parts[1].rstrip(".")
                elif ("Link dong" in line or "Link loi" in line or "Khong mo duoc" in line
                      or "Cho cong USB" in line):
                    self.state["usb_open"] = False
                elif "Noi toi simulator" in line:
                    self.state["usb_open"] = None

    def stop(self, timeout=5.0):
        with self.lock:
            proc = self.proc
            if proc is None or proc.poll() is not None:
                return False
            LOGS.add("dashboard", f"[dashboard] dung {self.label}")
            try:
                os.killpg(proc.pid, signal.SIGTERM)
            except Exception:
                proc.terminate()
        try:
            proc.wait(timeout)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except Exception:
                proc.kill()
            proc.wait(3)
        return True


class Manager:
    def __init__(self, proxy_port, autostart=True):
        self.proxy_port = proxy_port
        self.autostart = autostart
        self.proxy_a = ManagedProc("proxy_a", "Proxy A")
        self.run_b = ManagedProc("run_b", "May B")
        self.b_mode = "mock"
        self.b_base_url = "https://api.anthropic.com"
        self.b_tcp_port = 9000
        self.lock = threading.RLock()

    def proxy_cmd(self):
        return [sys.executable, "-u", "-m", "relay_bridge.proxy_a", "--listen", f"127.0.0.1:{self.proxy_port}"]

    def b_cmd(self, mode, base_url, tcp_port):
        cmd = [sys.executable, "-u", "-m", "relay_bridge.machine_b"]
        if mode == "tcp":
            cmd += ["--mock", "--tcp-port", str(tcp_port)]
        elif mode == "base_url":
            cmd += ["--base-url", base_url]
        elif mode == "agent":
            cmd += ["--agent", "--spool-dir", str(DEV_DIR / "spool")]
        else:
            cmd += ["--mock"]
        cmd += ["--ctrl-port", str(CTRL_PORT)]
        return cmd

    def start_proxy(self):
        return self.proxy_a.start(self.proxy_cmd(), mode="proxy")

    def start_b(self, mode=None, base_url=None, tcp_port=None):
        with self.lock:
            if mode:
                if mode not in ("mock", "agent", "base_url", "tcp"):
                    raise ValueError("che do B khong hop le")
                self.b_mode = mode
            if base_url:
                u = urlsplit(base_url)
                if u.scheme not in ("http", "https") or not u.netloc:
                    raise ValueError("base-url phai la http(s)://...")
                self.b_base_url = base_url
            if tcp_port:
                self.b_tcp_port = int(tcp_port)
            if self.b_mode == "base_url" and not os.environ.get("RELAY_API_KEY"):
                raise ValueError("Chua co RELAY_API_KEY trong moi truong, khong the chay B voi --base-url")
            return self.run_b.start(self.b_cmd(self.b_mode, self.b_base_url, self.b_tcp_port),
                                    mode=self.b_mode)

    def control(self, name, action, **opts):
        target = {"proxy_a": self.proxy_a, "run_b": self.run_b}.get(name)
        if target is None or action not in ("start", "stop", "restart"):
            raise ValueError("yeu cau khong hop le")
        if action in ("stop", "restart"):
            target.stop()
        if action in ("start", "restart"):
            if name == "proxy_a":
                self.start_proxy()
            else:
                self.start_b(opts.get("mode"), opts.get("base_url"), opts.get("tcp_port"))
        elif name == "run_b" and opts.get("mode"):
            pass

    def status(self):
        SECRETS.refresh()
        ports = native_usb_ports()
        pa, rb = self.proxy_a, self.run_b
        with pa.lock:
            pa_running = pa.running()
            pa_info = {
                "running": pa_running,
                "pid": pa.proc.pid if pa_running else None,
                "emqx_connected": bool(pa_running and pa.state.get("connected")),
                "listen": f"127.0.0.1:{self.proxy_port}",
                "exit_code": pa.exit_code,
                "uptime_s": int(time.time() - pa.started_at) if pa_running and pa.started_at else None,
            }
        with rb.lock:
            rb_running = rb.running()
            opened = rb.state.get("open_port")
            usb_open = bool(rb_running and rb.state.get("usb_open") and (not opened or opened in ports
                                                                        or self.b_mode == "tcp"))
            rb_info = {
                "running": rb_running,
                "pid": rb.proc.pid if rb_running else None,
                "mode": self.b_mode,
                "base_url": self.b_base_url,
                "tcp_port": self.b_tcp_port,
                "usb_ports": ports,
                "usb_port": (opened if opened in ports else (ports[0] if ports else None)),
                "usb_open": usb_open,
                "exit_code": rb.exit_code,
                "uptime_s": int(time.time() - rb.started_at) if rb_running and rb.started_at else None,
                "relay_api_key_set": bool(os.environ.get("RELAY_API_KEY")),
            }
        return {
            "proxy_a": pa_info,
            "run_b": rb_info,
            "emqx": {
                "host": os.environ.get("EMQX_HOST"),
                "port": os.environ.get("EMQX_PORT", "8883"),
                "device_id": os.environ.get("RELAY_DEVICE_ID", "dev1"),
            },
            "monitor": dict(MONITOR.state),
            "time": now_full(),
        }

    def shutdown(self):
        for p in (self.proxy_a, self.run_b):
            try:
                p.stop()
            except Exception:
                pass


# ---------------------------------------------------------------- live data flow (4 boxes)
import re
import uuid

FLOW_BOXES = ("a_emqx", "emqx_esp32", "esp32_b", "b_upstream")
FLOW_MAX = 100
FLOW_RE = re.compile(r"\[flow:(a_emqx|esp32_b|b_upstream)\]\s*(.*)")
BYTES_RE = re.compile(r"(\d+) bytes")


def flow_direction(text):
    """'out' = going away from A toward B/API, 'in' = coming back toward A."""
    t = text.lstrip()
    if t.startswith("<-") or t.startswith("B -> ESP32") or t.startswith("ESP32 -> EMQX"):
        return "in"
    if t.startswith("->") or t.startswith("ESP32 -> B") or t.startswith("EMQX -> ESP32"):
        return "out"
    if "<-" in t:
        return "in"
    if "->" in t:
        return "out"
    return "info"


class FlowStore:
    def __init__(self, maxlen=FLOW_MAX):
        self.cv = threading.Condition()
        self.boxes = {b: deque(maxlen=maxlen) for b in FLOW_BOXES}
        self.stats = {b: {"tx": 0, "tx_bytes": 0, "rx": 0, "rx_bytes": 0, "events": 0} for b in FLOW_BOXES}
        self.seq = 0
        self.events = deque(maxlen=maxlen * len(FLOW_BOXES))

    def add(self, box, text, direction=None, nbytes=None):
        if box not in self.boxes:
            return None
        text = SECRETS.mask(str(text).rstrip())
        direction = direction or flow_direction(text)
        if nbytes is None:
            m = BYTES_RE.search(text)
            nbytes = int(m.group(1)) if m else 0
        with self.cv:
            self.seq += 1
            item = {"seq": self.seq, "t": now_text(), "box": box, "dir": direction,
                    "bytes": nbytes, "text": text}
            self.boxes[box].append(item)
            self.events.append(item)
            st = self.stats[box]
            st["events"] += 1
            if direction == "out":
                st["tx"] += 1
                st["tx_bytes"] += nbytes
            elif direction == "in":
                st["rx"] += 1
                st["rx_bytes"] += nbytes
            self.cv.notify_all()
        return item

    def snapshot(self):
        """Newest first, up to FLOW_MAX per box."""
        with self.cv:
            return ({b: list(reversed(self.boxes[b])) for b in FLOW_BOXES},
                    {b: dict(v) for b, v in self.stats.items()}, self.seq)

    def clear(self, box=None):
        with self.cv:
            targets = [box] if box in self.boxes else list(FLOW_BOXES)
            for b in targets:
                self.boxes[b].clear()
                self.stats[b] = {"tx": 0, "tx_bytes": 0, "rx": 0, "rx_bytes": 0, "events": 0}
            self.events = deque((e for e in self.events if e["box"] not in targets),
                                maxlen=FLOW_MAX * len(FLOW_BOXES))
            self.cv.notify_all()

    def wait_after(self, seq, timeout):
        with self.cv:
            if self.seq <= seq:
                self.cv.wait(timeout)
            return [e for e in self.events if e["seq"] > seq], self.seq


FLOW = FlowStore()


def parse_flow_line(source, line):
    """Turn a child-process stdout line into a flow event (or None)."""
    m = FLOW_RE.search(line)
    if not m:
        return None
    box, text = m.group(1), m.group(2).strip()
    if source == "proxy_a" and box != "a_emqx":
        return None
    if source == "run_b" and box == "a_emqx":
        return None
    return FLOW.add(box, text)


_FRAME_NAMES = {1: "REQ_META", 2: "REQ_CHUNK", 3: "REQ_END", 4: "RESP_META", 5: "RESP_CHUNK",
                6: "RESP_END", 7: "ERROR"}


class Rel1Scanner:
    """Incremental REL1 scanner for MQTT payloads that may split or join frames."""

    def __init__(self):
        self.buf = bytearray()

    def feed(self, data):
        import struct

        self.buf += data
        frames = []
        while len(self.buf) >= 16:
            magic, version, type_id, flags, req_id, length = struct.unpack_from("<IBBHII", self.buf)
            if magic != 0x314C4552 or version != 1 or length > 65536:
                at = self.buf.find(b"REL1", 1)
                if at < 0:
                    del self.buf[:-3]
                    break
                del self.buf[:at]
                continue
            if len(self.buf) < 16 + length:
                break
            frames.append((type_id, req_id, bytes(self.buf[16:16 + length])))
            del self.buf[:16 + length]
        return frames


def safe_preview(payload, limit=70):
    if not payload:
        return ""
    text = payload.decode("utf-8", "replace")
    text = "".join(ch if ch.isprintable() else " " for ch in text)
    text = " ".join(text.split())
    if len(text) > limit:
        text = text[:limit] + "..."
    return text


class MqttMonitor:
    """Read-only observer of relay/<dev>/# on EMQX. Never publishes."""

    def __init__(self):
        self.state = {"enabled": False, "connected": False, "detail": "tat"}
        self.client = None
        self.device_id = os.environ.get("RELAY_DEVICE_ID", "dev1")
        self.scanners = {}
        self.lock = threading.Lock()

    def start(self):
        host = os.environ.get("EMQX_HOST")
        if not host:
            self.state = {"enabled": False, "connected": False, "detail": "thieu EMQX_HOST"}
            return
        try:
            from .mqtt_common import make_client, reason_failed
        except Exception as exc:
            self.state = {"enabled": False, "connected": False, "detail": f"loi import: {type(exc).__name__}"}
            return
        self._reason_failed = reason_failed
        port = int(os.environ.get("EMQX_PORT", "8883"))
        tls = port != 1883
        client_id = f"relay-dash-mon-{uuid.uuid4().hex[:8]}"
        try:
            client = make_client(client_id, tls=tls, username=os.environ.get("EMQX_USERNAME"),
                                 password=os.environ.get("EMQX_PASSWORD"))
            client.on_connect = self._on_connect
            client.on_disconnect = self._on_disconnect
            client.on_message = self._on_message
            client.connect_async(host, port, keepalive=60)
            client.loop_start()
            self.client = client
            self.state = {"enabled": True, "connected": False, "detail": "dang ket noi"}
            LOGS.add("dashboard", f"[dashboard] MQTT monitor {client_id} -> {host}:{port} relay/{self.device_id}/#")
        except Exception as exc:
            self.state = {"enabled": True, "connected": False, "detail": f"loi: {type(exc).__name__}"}
            LOGS.add("dashboard", f"[dashboard] MQTT monitor khong khoi dong duoc: {type(exc).__name__}")

    def stop(self):
        if self.client is not None:
            try:
                self.client.loop_stop()
                self.client.disconnect()
            except Exception:
                pass

    def _on_connect(self, client, userdata, flags, reason_code, *args):
        if self._reason_failed(reason_code):
            self.state.update(connected=False, detail=f"bi tu choi: {reason_code}")
            return
        client.subscribe(f"relay/{self.device_id}/#", qos=0)
        self.state.update(connected=True, detail="dang nghe")
        FLOW.add("emqx_esp32", f"MQTT monitor da ket noi EMQX, subscribe relay/{self.device_id}/#", "info", 0)

    def _on_disconnect(self, client, userdata, *args):
        if self.state.get("connected"):
            FLOW.add("emqx_esp32", "MQTT monitor mat ket noi EMQX (se tu ket noi lai)", "info", 0)
        self.state.update(connected=False, detail="mat ket noi")

    def _on_message(self, client, userdata, msg):
        try:
            topic = msg.topic
            payload = bytes(msg.payload)
            if topic.endswith("/req"):
                direction, label = "out", "EMQX -> ESP32"
            elif topic.endswith("/res"):
                direction, label = "in", "ESP32 -> EMQX"
            else:
                direction, label = "info", topic
            with self.lock:
                scanner = self.scanners.setdefault(topic, Rel1Scanner())
                frames = scanner.feed(payload)
            parts = []
            for type_id, req_id, body in frames[:10]:
                name = f"{_FRAME_NAMES.get(type_id, type_id)}#{req_id}"
                if type_id in (1, 4, 7) and body:
                    prev = safe_preview(body, 90)
                    if prev:
                        name += f' "{prev}"'
                parts.append(name)
            if len(frames) > 10:
                parts.append(f"+{len(frames) - 10}")
            desc = ", ".join(parts) if parts else "(manh frame dang cho du)"
            FLOW.add("emqx_esp32", f"{label}: {len(payload)} bytes [{desc}]", direction, len(payload))
        except Exception as exc:
            FLOW.add("emqx_esp32", f"loi doc goi MQTT: {type(exc).__name__}", "info", 0)


MONITOR = MqttMonitor()


HISTORY = deque(maxlen=HISTORY_MAX)
HISTORY_LOCK = threading.Lock()
_hist_id = 0


def add_history(item):
    global _hist_id
    with HISTORY_LOCK:
        _hist_id += 1
        item["id"] = _hist_id
        HISTORY.appendleft(item)
        return item


def history_list():
    with HISTORY_LOCK:
        out = []
        for h in HISTORY:
            out.append({k: h.get(k) for k in ("id", "time", "method", "path", "status", "duration_ms",
                                              "error", "resp_bytes", "chunks")})
        return out


def history_get(hid):
    with HISTORY_LOCK:
        for h in HISTORY:
            if h["id"] == hid:
                return h
    return None


def parse_headers_text(text):
    pairs = []
    if isinstance(text, list):
        for p in text:
            pairs.append((str(p[0]), str(p[1])))
        return pairs
    for raw in (text or "").splitlines():
        line = raw.strip()
        if not line:
            continue
        if ":" not in line:
            raise ValueError(f"Header sai dinh dang (can 'Key: Value'): {line}")
        k, v = line.split(":", 1)
        if not k.strip():
            raise ValueError(f"Header sai dinh dang: {line}")
        pairs.append((k.strip(), v.strip()))
    return pairs


def clip(text):
    if text is None:
        return ""
    if len(text) > BODY_STORE_MAX:
        return text[:BODY_STORE_MAX] + f"\n... (cat bot, tong {len(text)} ky tu)"
    return text


METHODS = {"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"}


# ---------------------------------------------------------------- ESP32 network control (Wi-Fi / SIM)
CTRL_PORT = 18099
CTRL_TIMEOUTS = {"get_net_status": 12.0, "wifi_scan": 18.0, "set_wifi": 18.0, "set_sim": 12.0}


def _ctrl_unavailable(message, error):
    return {"ok": False, "error": error, "message": message, "uplink": "wifi", "sim_installed": False,
            "sim_status": "not_installed"}


def esp32_ctrl(manager, cmd_obj):
    """Forward a control command to run_b's localhost control port. Never logs secrets."""
    rb = manager.run_b
    if not rb.running():
        return _ctrl_unavailable("May B (run_b.py) chua chay. Bam Start o muc May B.", "run_b_stopped")
    cmd = cmd_obj.get("cmd")
    timeout = CTRL_TIMEOUTS.get(cmd, 12.0)
    try:
        r = httpx.post(f"http://127.0.0.1:{CTRL_PORT}/ctrl", json=cmd_obj, timeout=timeout, trust_env=False)
    except httpx.ConnectError:
        return _ctrl_unavailable("Khong ket noi duoc cong dieu khien cua May B (127.0.0.1:%d). "
                                 "Hay Restart May B de bat --ctrl-port." % CTRL_PORT, "ctrl_unreachable")
    except httpx.TimeoutException:
        return _ctrl_unavailable("Het thoi gian cho phan hoi tu May B / ESP32.", "timeout")
    except Exception as exc:
        return _ctrl_unavailable(f"Loi goi dieu khien: {type(exc).__name__}", "error")
    try:
        data = r.json()
    except Exception:
        data = {"ok": False, "message": f"Phan hoi khong hop le (HTTP {r.status_code})"}
    if not isinstance(data, dict):
        data = {"ok": False, "message": "Phan hoi khong hop le"}
    if r.status_code >= 400:
        data.setdefault("ok", False)
    for k in ("password", "pin", "wifi_pass", "sim_pin"):
        data.pop(k, None)
    label = cmd if cmd != "set_wifi" else f"set_wifi ssid={cmd_obj.get('ssid', '')}"
    if cmd == "set_sim":
        label = f"set_sim apn={cmd_obj.get('apn', '')}"
    if cmd != "get_net_status" or not data.get("ok"):
        LOGS.add("dashboard", f"[dashboard] ESP32 {label} -> ok={data.get('ok')}"
                 + (f" ({data.get('error')})" if data.get("error") else ""))
    return data


def validate_wifi_connect(data):
    if not isinstance(data, dict):
        raise ValueError("body phai la JSON object")
    ssid = data.get("ssid")
    password = data.get("password", "")
    if not isinstance(ssid, str) or not ssid.strip():
        raise ValueError("Can nhap ten Wi-Fi (SSID)")
    if len(ssid.encode("utf-8")) > 32:
        raise ValueError("SSID toi da 32 byte")
    if password is None:
        password = ""
    if not isinstance(password, str):
        raise ValueError("Mat khau phai la chuoi")
    if len(password.encode("utf-8")) > 64:
        raise ValueError("Mat khau toi da 64 byte")
    return {"cmd": "set_wifi", "ssid": ssid, "password": password}


def validate_sim_config(data):
    if not isinstance(data, dict):
        raise ValueError("body phai la JSON object")
    apn = data.get("apn")
    pin = data.get("pin", "")
    if not isinstance(apn, str) or not apn.strip():
        raise ValueError("Can nhap APN")
    if len(apn) >= 64:
        raise ValueError("APN qua dai")
    if pin is None:
        pin = ""
    if not isinstance(pin, str):
        raise ValueError("PIN phai la chuoi")
    if pin and not (pin.isdigit() and 4 <= len(pin) <= 8):
        raise ValueError("SIM PIN gom 4-8 chu so")
    return {"cmd": "set_sim", "apn": apn.strip(), "pin": pin}



class DashboardServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, addr, manager):
        super().__init__(addr, Handler)
        self.manager = manager


class Handler(BaseHTTPRequestHandler):
    server_version = "TEST2Dashboard/1.0"
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass

    # --- helpers ---
    def _host_ok(self):
        host = (self.headers.get("Host") or "").rsplit(":", 1)[0].strip("[]").lower()
        return host in ("127.0.0.1", "localhost")

    def _send(self, status, body, ctype="application/json; charset=utf-8"):
        if isinstance(body, (dict, list)):
            body = json.dumps(body, ensure_ascii=False)
        if isinstance(body, str):
            body = body.encode("utf-8")
        body = SECRETS.mask(body.decode("utf-8", "replace")).encode("utf-8") if ctype.startswith(
            ("application/json", "text/")) else body
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self):
        n = int(self.headers.get("Content-Length") or 0)
        if n > REQ_BODY_MAX:
            raise ValueError("body qua lon")
        raw = self.rfile.read(n) if n else b"{}"
        return json.loads(raw.decode("utf-8") or "{}")

    def _sse_start(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("X-Accel-Buffering", "no")
        self.send_header("Connection", "close")
        self.end_headers()
        self.close_connection = True

    def _sse(self, event, data):
        payload = SECRETS.mask(json.dumps(data, ensure_ascii=False))
        self.wfile.write(f"event: {event}\ndata: {payload}\n\n".encode("utf-8"))
        self.wfile.flush()

    # --- routes ---
    def do_GET(self):
        if not self._host_ok():
            return self._send(403, {"error": "forbidden host"})
        u = urlsplit(self.path)
        path = u.path
        if path in ("/", "/index.html"):
            return self._send(200, PAGE, "text/html; charset=utf-8")
        if path == "/api/status":
            return self._send(200, self.server.manager.status())
        if path == "/api/history":
            return self._send(200, {"items": history_list()})
        if path == "/api/esp32/status":
            return self._send(200, esp32_ctrl(self.server.manager, {"cmd": "get_net_status"}))
        if path.startswith("/api/history/"):
            try:
                hid = int(path.rsplit("/", 1)[1])
            except ValueError:
                return self._send(400, {"error": "id khong hop le"})
            item = history_get(hid)
            return self._send(200, item) if item else self._send(404, {"error": "khong tim thay"})
        if path == "/api/logs":
            return self._stream_logs()
        if path == "/api/flow":
            if "snapshot=1" in (u.query or "") or "application/json" in (self.headers.get("Accept") or ""):
                boxes, stats, seq = FLOW.snapshot()
                return self._send(200, {"boxes": boxes, "stats": stats, "seq": seq,
                                        "monitor": dict(MONITOR.state)})
            return self._stream_flow()
        if path == "/api/flow/snapshot":
            boxes, stats, seq = FLOW.snapshot()
            return self._send(200, {"boxes": boxes, "stats": stats, "seq": seq,
                                    "monitor": dict(MONITOR.state)})
        if path == "/api/logs/snapshot":
            lines, seq = LOGS.snapshot()
            return self._send(200, {"lines": lines, "seq": seq})
        return self._send(404, {"error": "not found"})

    def do_POST(self):
        if not self._host_ok():
            return self._send(403, {"error": "forbidden host"})
        path = urlsplit(self.path).path
        try:
            if path == "/api/send":
                data = self._read_json()
                return self._send_request(data)
            if path == "/api/esp32/wifi/scan":
                return self._send(200, esp32_ctrl(self.server.manager, {"cmd": "wifi_scan"}))
            if path == "/api/esp32/wifi/connect":
                cmd = validate_wifi_connect(self._read_json())
                return self._send(200, esp32_ctrl(self.server.manager, cmd))
            if path == "/api/esp32/sim/config":
                cmd = validate_sim_config(self._read_json())
                return self._send(200, esp32_ctrl(self.server.manager, cmd))
            if path == "/api/control":
                data = self._read_json()
                self.server.manager.control(data.get("name"), data.get("action"),
                                            mode=data.get("mode"), base_url=data.get("base_url"),
                                            tcp_port=data.get("tcp_port"))
                time.sleep(0.3)
                return self._send(200, self.server.manager.status())
            if path == "/api/flow/clear":
                try:
                    data = self._read_json()
                except Exception:
                    data = {}
                FLOW.clear(data.get("box") if isinstance(data, dict) else None)
                return self._send(200, {"ok": True})
            if path == "/api/logs/clear":
                LOGS.clear()
                return self._send(200, {"ok": True})
            if path == "/api/history/clear":
                with HISTORY_LOCK:
                    HISTORY.clear()
                return self._send(200, {"ok": True})
        except ValueError as exc:
            return self._send(400, {"error": str(exc)})
        except Exception as exc:
            return self._send(500, {"error": f"{type(exc).__name__}: {exc}"})
        return self._send(404, {"error": "not found"})

    def _stream_logs(self):
        self._sse_start()
        lines, seq = LOGS.snapshot()
        try:
            self._sse("snapshot", {"lines": lines})
            last_ping = time.monotonic()
            while True:
                new, cur = LOGS.wait_after(seq, 1.0)
                if cur < seq:  # never happens, seq only grows
                    seq = cur
                if new:
                    seq = new[-1]["seq"]
                    for item in new:
                        self._sse("log", item)
                elif cur != seq and not new:
                    # lines were dropped from ring before delivery; resync
                    seq = cur
                if time.monotonic() - last_ping > 15:
                    self.wfile.write(b": ping\n\n")
                    self.wfile.flush()
                    last_ping = time.monotonic()
        except (BrokenPipeError, ConnectionResetError, OSError):
            return

    def _stream_flow(self):
        self._sse_start()
        boxes, stats, seq = FLOW.snapshot()
        try:
            self._sse("snapshot", {"boxes": boxes, "stats": stats, "monitor": dict(MONITOR.state)})
            last_ping = time.monotonic()
            while True:
                new, cur = FLOW.wait_after(seq, 1.0)
                if new:
                    seq = new[-1]["seq"]
                    _, stats, _ = FLOW.snapshot()
                    for item in new:
                        self._sse("flow", item)
                    self._sse("stats", {"stats": stats, "monitor": dict(MONITOR.state)})
                elif cur < seq:
                    seq = cur
                if time.monotonic() - last_ping > 15:
                    _, stats, _ = FLOW.snapshot()
                    self._sse("stats", {"stats": stats, "monitor": dict(MONITOR.state)})
                    self.wfile.write(b": ping\n\n")
                    self.wfile.flush()
                    last_ping = time.monotonic()
        except (BrokenPipeError, ConnectionResetError, OSError):
            return

    def _send_request(self, data):
        method = str(data.get("method") or "GET").upper()
        path = str(data.get("path") or "/")
        if method not in METHODS:
            return self._send(400, {"error": f"method khong ho tro: {method}"})
        if not path.startswith("/"):
            path = "/" + path
        try:
            headers = parse_headers_text(data.get("headers"))
        except ValueError as exc:
            return self._send(400, {"error": str(exc)})
        body = data.get("body") or ""
        if not isinstance(body, str):
            body = json.dumps(body, ensure_ascii=False)
        timeout = float(data.get("timeout") or 600)
        port = self.server.manager.proxy_port
        url = f"http://127.0.0.1:{port}{path}"

        self._sse_start()
        t0 = time.monotonic()
        record = {
            "time": now_full(), "method": method, "path": path,
            "request_headers": [[k, v] for k, v in headers], "request_body": clip(body),
            "status": None, "response_headers": [], "response_body": "", "duration_ms": None,
            "error": None, "resp_bytes": 0, "chunks": 0,
        }
        resp_text = []
        try:
            self._sse("start", {"method": method, "path": path, "time": record["time"]})
            send_headers = [(k, v) for k, v in headers if k.lower() not in ("host", "content-length")]
            content = body.encode("utf-8") if body and method not in ("GET", "HEAD") else None
            if body and method in ("GET", "HEAD"):
                content = body.encode("utf-8")
            with httpx.Client(timeout=httpx.Timeout(timeout, connect=5.0), trust_env=False) as client:
                with client.stream(method, url, headers=send_headers, content=content) as resp:
                    record["status"] = resp.status_code
                    record["response_headers"] = [[k, v] for k, v in resp.headers.multi_items()]
                    self._sse("head", {"status": resp.status_code,
                                       "reason": resp.reason_phrase,
                                       "http_version": resp.http_version,
                                       "headers": record["response_headers"],
                                       "elapsed_ms": int((time.monotonic() - t0) * 1000)})
                    for chunk in resp.iter_bytes():
                        if not chunk:
                            continue
                        record["resp_bytes"] += len(chunk)
                        record["chunks"] += 1
                        text = chunk.decode("utf-8", "replace")
                        resp_text.append(text)
                        self._sse("chunk", {"text": text, "bytes": len(chunk),
                                            "elapsed_ms": int((time.monotonic() - t0) * 1000)})
        except httpx.ConnectError:
            record["error"] = f"Khong ket noi duoc proxy A tai 127.0.0.1:{port} (proxy A co dang chay?)"
        except httpx.TimeoutException as exc:
            record["error"] = f"Het thoi gian cho: {type(exc).__name__}"
        except (BrokenPipeError, ConnectionResetError):
            record["error"] = "Trinh duyet ngat ket noi"
        except Exception as exc:
            record["error"] = f"{type(exc).__name__}: {exc}"
        record["duration_ms"] = int((time.monotonic() - t0) * 1000)
        record["response_body"] = clip("".join(resp_text))
        for k in ("request_body", "response_body"):
            record[k] = SECRETS.mask(record[k])
        record["request_headers"] = [[k, SECRETS.mask(v)] for k, v in record["request_headers"]]
        record["response_headers"] = [[k, SECRETS.mask(v)] for k, v in record["response_headers"]]
        saved = add_history(record)
        try:
            if record["error"]:
                self._sse("error", {"error": record["error"], "id": saved["id"]})
            self._sse("end", {"id": saved["id"], "status": record["status"],
                              "duration_ms": record["duration_ms"], "bytes": record["resp_bytes"],
                              "chunks": record["chunks"], "error": record["error"]})
        except OSError:
            pass


PAGE = r"""<!doctype html>
<html lang="vi">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>TEST2 Dashboard - A <-> EMQX <-> ESP32-S3 <-> B</title>
<style>
:root{--bg:#0f1419;--panel:#171e26;--panel2:#1e2732;--line:#2b3642;--fg:#e6edf3;--mut:#8b98a5;--acc:#4ea1ff;--ok:#3fb950;--bad:#f85149;--warn:#d29922}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--fg);font:14px/1.45 -apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif}
header{display:flex;align-items:center;gap:16px;padding:12px 18px;border-bottom:1px solid var(--line);background:var(--panel);flex-wrap:wrap}
header h1{font-size:17px;margin:0;font-weight:600}
header .sub{color:var(--mut);font-size:12px}
.chips{display:flex;gap:8px;flex-wrap:wrap;margin-left:auto}
.chip{display:flex;align-items:center;gap:6px;background:var(--panel2);border:1px solid var(--line);border-radius:999px;padding:4px 10px;font-size:12px}
.dot{width:9px;height:9px;border-radius:50%;background:var(--bad);display:inline-block}
.dot.ok{background:var(--ok)}.dot.warn{background:var(--warn)}
main{display:grid;grid-template-columns:minmax(420px,1.1fr) minmax(380px,1fr);gap:14px;padding:14px 18px}
@media (max-width:1000px){main{grid-template-columns:1fr}}
.card{background:var(--panel);border:1px solid var(--line);border-radius:10px;padding:12px 14px;margin-bottom:14px}
.card h2{font-size:14px;margin:0 0 10px;font-weight:600;display:flex;align-items:center;gap:8px}
.card h2 .right{margin-left:auto;font-weight:400}
.row{display:flex;gap:8px;align-items:center;flex-wrap:wrap}
label{color:var(--mut);font-size:12px;display:block;margin:8px 0 3px}
select,input,textarea,button{font:inherit;color:var(--fg);background:var(--panel2);border:1px solid var(--line);border-radius:6px;padding:6px 8px}
textarea{width:100%;resize:vertical;font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:12.5px}
input{min-width:0}
button{cursor:pointer;background:#243140}
button:hover{border-color:var(--acc)}
button.primary{background:#1f6feb;border-color:#1f6feb;font-weight:600}
button.small{padding:3px 8px;font-size:12px}
button.preset{background:#1d2a38}
button:disabled{opacity:.5;cursor:default}
.mono{font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:12.5px}
.muted{color:var(--mut)}
.proc{display:grid;grid-template-columns:110px 1fr auto;gap:6px 10px;align-items:center;padding:6px 0;border-top:1px solid var(--line)}
.proc:first-of-type{border-top:none}
#respMeta{margin:8px 0;font-size:12.5px}
#respBody{background:#0b0f14;border:1px solid var(--line);border-radius:6px;padding:8px;min-height:120px;max-height:380px;overflow:auto;white-space:pre-wrap;word-break:break-word;margin:0}
.st{font-weight:600}.st.ok{color:var(--ok)}.st.bad{color:var(--bad)}
table{width:100%;border-collapse:collapse;font-size:12.5px}
th,td{text-align:left;padding:5px 6px;border-bottom:1px solid var(--line);vertical-align:top}
th{color:var(--mut);font-weight:500}
tbody tr{cursor:pointer}
tbody tr:hover{background:var(--panel2)}
tbody tr.sel{background:#22344a}
#histWrap{max-height:300px;overflow:auto}
#detail{display:none;margin-top:10px}
#detail pre{background:#0b0f14;border:1px solid var(--line);border-radius:6px;padding:8px;max-height:260px;overflow:auto;white-space:pre-wrap;word-break:break-word;margin:4px 0 8px}
.tabs button.active{background:#1f6feb;border-color:#1f6feb}
#logView{background:#0b0f14;border:1px solid var(--line);border-radius:6px;padding:6px 8px;height:520px;overflow:auto;font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:12px;white-space:pre-wrap;word-break:break-word}
.lg{display:block}
.lg .t{color:#6b7785}
.lg .s{display:inline-block;min-width:78px;font-weight:600}
.lg.proxy_a .s{color:#79c0ff}.lg.run_b .s{color:#d2a8ff}.lg.dashboard .s{color:#ffa657}
.lg.req{color:#e6edf3}
.pill{font-size:11px;padding:1px 6px;border-radius:4px;background:#243140;color:var(--mut)}
.flowSec{padding:14px 18px 0}
.pipe{display:flex;align-items:center;gap:8px;flex-wrap:wrap;font-weight:600;font-size:13px;margin-bottom:10px}
.pipe .node{background:var(--panel2);border:1px solid var(--line);border-radius:8px;padding:4px 10px}
.pipe .arr{color:var(--acc);font-size:16px}
.flowGrid{display:grid;grid-template-columns:1fr 1fr;gap:12px}
@media (max-width:900px){.flowGrid{grid-template-columns:1fr}}
.fbox{background:var(--panel);border:1px solid var(--line);border-radius:10px;padding:10px 12px;display:flex;flex-direction:column;min-width:0}
.fbox h3{margin:0 0 6px;font-size:13.5px;display:flex;align-items:center;gap:8px;flex-wrap:wrap}
.fbox h3 .badge{font-weight:400;font-size:11px;padding:1px 7px;border-radius:999px;background:#243140;color:var(--mut);border:1px solid var(--line)}
.fbox h3 .badge.ok{color:var(--ok);border-color:#245c33}
.fbox h3 button{margin-left:auto}
.fstats{font-size:11.5px;color:var(--mut);margin-bottom:6px}
.fstats .o{color:#79c0ff}.fstats .i{color:#d2a8ff}
.fstream{background:#0b0f14;border:1px solid var(--line);border-radius:6px;height:230px;overflow:auto;padding:4px 6px;font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:11.5px}
.fe{display:flex;gap:6px;padding:2px 0;border-bottom:1px dashed #1c2530;align-items:baseline}
.fe .t{color:#6b7785;flex:none}
.fe .d{flex:none;font-weight:700;width:14px;text-align:center}
.fe.out .d{color:#79c0ff}.fe.in .d{color:#d2a8ff}.fe.info .d{color:var(--warn)}
.fe .x{white-space:pre-wrap;word-break:break-word}
.fe.fresh{animation:flash 1.2s ease-out}
@keyframes flash{from{background:#1f3a5a}to{background:transparent}}
.fempty{color:var(--mut);padding:6px 2px}
.netBadges{display:flex;gap:8px;flex-wrap:wrap;margin-bottom:8px}
.nb{font-size:12px;padding:3px 9px;border-radius:999px;background:var(--panel2);border:1px solid var(--line);color:var(--mut)}
.nb.ok{color:var(--ok);border-color:#245c33}.nb.bad{color:var(--bad);border-color:#6e2a28}.nb.warn{color:var(--warn)}
.netTabs{display:flex;gap:6px;margin:6px 0 4px}
.netTabs button.active{background:#1f6feb;border-color:#1f6feb}
.netPane input[type=text],.netPane input[type=password],.netPane input:not([type]){flex:1;width:100%}
.pwWrap{display:flex;gap:6px;align-items:center}
.scanList{display:flex;flex-wrap:wrap;gap:6px;margin-top:6px}
.scanList button{font-size:12px;padding:3px 8px}
.apnPresets button.active{background:#1f6feb;border-color:#1f6feb}
#netMsg{margin-top:8px;font-size:12.5px;white-space:pre-wrap}
</style>
</head>
<body>
<header>
  <div><h1>TEST2 Dashboard</h1><div class="sub">A (proxy 127.0.0.1:<span id="pp">8080</span>) &harr; EMQX &harr; ESP32-S3 &harr; B (native USB)</div></div>
  <div class="chips">
    <span class="chip"><span class="dot" id="dA"></span>Proxy A: <span id="sA">...</span></span>
    <span class="chip"><span class="dot" id="dM"></span>EMQX: <span id="sM">...</span></span>
    <span class="chip"><span class="dot" id="dB"></span>Máy B: <span id="sB">...</span></span>
    <span class="chip"><span class="dot" id="dU"></span>USB ESP32: <span id="sU">...</span></span>
  </div>
</header>
<div class="flowSec">
  <div class="pipe">
    <span class="muted" style="font-weight:400">Luồng dữ liệu thực tế:</span>
    <span class="node">A</span><span class="arr">⇄</span><span class="node">EMQX</span><span class="arr">⇄</span><span class="node">ESP32-S3</span><span class="arr">⇄</span><span class="node">B</span><span class="arr">⇄</span><span class="node">Agent/API</span>
    <span class="muted" style="font-weight:400;font-size:11px;margin-left:auto">Mới nhất ở trên cùng</span>
  </div>
  <div class="flowGrid">
    <div class="fbox" data-box="a_emqx">
      <h3>Ô 1: A ⇄ EMQX <span class="badge" id="fb_a_emqx">TX 0 · RX 0</span><button class="small" onclick="clearFlow('a_emqx')">Xóa luồng</button></h3>
      <div class="fstats" id="fs_a_emqx">proxy_a: request HTTP từ A, batch publish lên EMQX, batch nhận về</div>
      <div class="fstream" id="fl_a_emqx"><div class="fempty">Chưa có sự kiện.</div></div>
    </div>
    <div class="fbox" data-box="emqx_esp32">
      <h3>Ô 2: EMQX ⇄ ESP32 <span class="badge" id="monBadge">MQTT monitor: ...</span> <span class="badge" id="fb_emqx_esp32">0 gói</span><button class="small" onclick="clearFlow('emqx_esp32')">Xóa luồng</button></h3>
      <div class="fstats" id="fs_emqx_esp32">client chỉ-đọc subscribe relay/&lt;dev&gt;/# trên EMQX</div>
      <div class="fstream" id="fl_emqx_esp32"><div class="fempty">Chưa có gói MQTT nào.</div></div>
    </div>
    <div class="fbox" data-box="esp32_b">
      <h3>Ô 3: ESP32 ⇄ B (USB) <span class="badge" id="usbBadge">USB: ...</span> <span class="badge" id="fb_esp32_b">0 · 0 byte</span><button class="small" onclick="clearFlow('esp32_b')">Xóa luồng</button></h3>
      <div class="fstats" id="fs_esp32_b">byte/frame REL1 đọc-ghi thật trên cổng native USB</div>
      <div class="fstream" id="fl_esp32_b"><div class="fempty">Chưa có dữ liệu USB.</div></div>
    </div>
    <div class="fbox" data-box="b_upstream">
      <h3>Ô 4: B ⇄ Agent / API <span class="badge" id="modeBadge">chế độ: ...</span> <span class="badge" id="fb_b_upstream">0 request</span><button class="small" onclick="clearFlow('b_upstream')">Xóa luồng</button></h3>
      <div class="fstats" id="fs_b_upstream">request Máy B nhận được và phản hồi gửi ngược lại</div>
      <div class="fstream" id="fl_b_upstream"><div class="fempty">Chưa có sự kiện.</div></div>
    </div>
  </div>
</div>
<main>
<section>
  <div class="card">
    <h2>Quản lý tiến trình</h2>
    <div class="proc">
      <b>Proxy A</b><span class="muted mono" id="pAinfo">-</span>
      <span class="row"><button class="small" onclick="ctl('proxy_a','start')">Start</button><button class="small" onclick="ctl('proxy_a','stop')">Stop</button><button class="small" onclick="ctl('proxy_a','restart')">Restart</button></span>
    </div>
    <div class="proc">
      <b>Máy B</b><span class="muted mono" id="pBinfo">-</span>
      <span class="row"><button class="small" onclick="ctl('run_b','start')">Start</button><button class="small" onclick="ctl('run_b','stop')">Stop</button><button class="small" onclick="ctl('run_b','restart')">Restart</button></span>
    </div>
    <div class="row" style="margin-top:8px">
      <span class="muted" style="font-size:12px">Chế độ B:</span>
      <select id="bMode" onchange="modeChanged()">
        <option value="mock">--mock (trả lời giả, an toàn)</option>
        <option value="agent">--agent (agent đọc spool &amp; trả lời chuẩn Anthropic)</option>
        <option value="base_url">--base-url (API thật, cần RELAY_API_KEY)</option>
        <option value="tcp">--tcp-port (bước 2A, simulator)</option>
      </select>
      <input id="bBase" size="30" value="https://api.anthropic.com" style="display:none">
      <input id="bTcp" type="number" size="6" value="9000" style="display:none;width:80px">
      <button class="small" onclick="applyMode()">Áp dụng &amp; khởi động lại B</button>
      <span class="muted" id="modeMsg" style="font-size:12px"></span>
    </div>
  </div>

  <div class="card" id="netCard">
    <h2>Kết nối mạng ESP32 (Uplink) <span class="right"><button class="small" onclick="netRefresh()">Làm mới trạng thái</button></span></h2>
    <div class="netBadges">
      <span class="nb" id="nbUplink">Uplink: ...</span>
      <span class="nb" id="nbWifi">Wi-Fi: ...</span>
      <span class="nb" id="nbMqtt">EMQX: ...</span>
      <span class="nb" id="nbSim">Mạch SIM: Chưa lắp</span>
    </div>
    <div class="netTabs tabs">
      <button class="small active" id="tabWifi" onclick="netTab('wifi')">Wi-Fi</button>
      <button class="small" id="tabSim" onclick="netTab('sim')">SIM Data 4G (lắp sau)</button>
    </div>
    <div class="netPane" id="paneWifi">
      <label>Tên Wi-Fi (SSID)</label>
      <div class="row">
        <input id="wifiSsid" type="text" placeholder="Nhập tay hoặc bấm Quét Wi-Fi để chọn" autocomplete="off" style="flex:1">
        <button id="scanBtn" onclick="netScan()">Quét Wi-Fi</button>
      </div>
      <div class="scanList" id="scanList"></div>
      <label>Mật khẩu Wi-Fi</label>
      <div class="pwWrap">
        <input id="wifiPass" type="password" placeholder="Để trống nếu mạng mở" autocomplete="new-password">
        <button class="small" id="pwEye" type="button" onclick="togglePw('wifiPass','pwEye')" title="Hiện/ẩn mật khẩu">👁</button>
      </div>
      <div class="row" style="margin-top:10px">
        <button class="primary" id="wifiConnBtn" onclick="netConnect()">Kết nối (Connect)</button>
        <button onclick="netRefresh()">Làm mới trạng thái</button>
      </div>
    </div>
    <div class="netPane" id="paneSim" style="display:none">
      <label>Nhà mạng (APN)</label>
      <div class="row apnPresets">
        <button class="small" data-apn="v-internet" onclick="apnPreset('v-internet', this)">Viettel (v-internet)</button>
        <button class="small" data-apn="m3-world" onclick="apnPreset('m3-world', this)">VinaPhone (m3-world)</button>
        <button class="small" data-apn="m-wap" onclick="apnPreset('m-wap', this)">MobiFone (m-wap)</button>
        <button class="small" data-apn="" onclick="apnPreset('', this)">Tùy chỉnh</button>
      </div>
      <label>APN</label>
      <input id="simApn" type="text" value="v-internet" autocomplete="off">
      <label>SIM PIN (không bắt buộc)</label>
      <div class="pwWrap">
        <input id="simPin" type="password" placeholder="Để trống nếu SIM không có PIN" autocomplete="new-password">
        <button class="small" id="pinEye" type="button" onclick="togglePw('simPin','pinEye')" title="Hiện/ẩn PIN">👁</button>
      </div>
      <div class="muted" style="font-size:12px;margin-top:8px">Chưa lắp mạch SIM — cấu hình sẽ được lưu sẵn vào NVS của ESP32 để dùng ngay khi gắn module 4G/LTE (SIM7600 / A7670 / EC200).</div>
      <div class="row" style="margin-top:10px"><button class="primary" id="simSaveBtn" onclick="simSave()">Lưu cấu hình SIM</button></div>
    </div>
    <div id="netMsg" class="muted">Đang đọc trạng thái mạng ESP32 ...</div>
  </div>

  <div class="card">
    <h2>Gửi thử request <span class="right muted" style="font-size:12px">qua http://127.0.0.1:<span class="pp2">8080</span></span></h2>
    <div class="row">
      <button class="preset" onclick="preset('root')">GET /</button>
      <button class="preset" onclick="preset('post')">POST /v1/messages</button>
      <button class="preset" onclick="preset('sse')">GET /stream (SSE)</button>
    </div>
    <div class="row" style="margin-top:8px">
      <select id="method"><option>GET</option><option>POST</option><option>PUT</option><option>PATCH</option><option>DELETE</option><option>HEAD</option><option>OPTIONS</option></select>
      <input id="path" value="/" style="flex:1">
      <button class="primary" id="sendBtn" onclick="send()">Gửi</button>
    </div>
    <label>Headers (mỗi dòng một <span class="mono">Key: Value</span>)</label>
    <textarea id="headers" rows="3"></textarea>
    <label>Body</label>
    <textarea id="body" rows="6"></textarea>
    <div id="respMeta" class="mono muted">Chưa gửi request nào.</div>
    <pre id="respBody" class="mono"></pre>
  </div>

  <div class="card">
    <h2>Lịch sử request <span class="right"><button class="small" onclick="clearHist()">Xóa lịch sử</button></span></h2>
    <div id="histWrap">
    <table>
      <thead><tr><th>#</th><th>Thời gian</th><th>Method</th><th>Path</th><th>Status</th><th>Thời lượng</th></tr></thead>
      <tbody id="histBody"><tr><td colspan="6" class="muted">Chưa có request.</td></tr></tbody>
    </table>
    </div>
    <div id="detail">
      <div class="row"><b id="dTitle"></b><button class="small" style="margin-left:auto" onclick="$('detail').style.display='none'">Đóng</button></div>
      <label>Request headers</label><pre id="dReqH" class="mono"></pre>
      <label>Request body</label><pre id="dReqB" class="mono"></pre>
      <label>Response headers</label><pre id="dResH" class="mono"></pre>
      <label>Response body</label><pre id="dResB" class="mono"></pre>
    </div>
  </div>
</section>
<section>
  <div class="card">
    <h2>Log trực tiếp
      <span class="right row tabs">
        <button class="small active" data-f="all" onclick="setFilter('all')">Tất cả</button>
        <button class="small" data-f="proxy_a" onclick="setFilter('proxy_a')">Proxy A</button>
        <button class="small" data-f="run_b" onclick="setFilter('run_b')">Máy B / USB</button>
        <label style="margin:0 4px;display:flex;gap:4px;align-items:center"><input type="checkbox" id="autoScroll" checked>Tự cuộn (mới nhất trên cùng)</label>
        <button class="small" onclick="clearLogs()">Xóa</button>
      </span>
    </h2>
    <div id="logView"></div>
    <div class="muted" style="font-size:11px;margin-top:6px">Mỗi request tới proxy A (kể cả curl / Claude Code) được ghi dạng <span class="mono">[proxy-a] METHOD /path -&gt; status (ms)</span>. Tối đa 500 dòng gần nhất.</div>
  </div>
</section>
</main>
<script>
const $ = id => document.getElementById(id);
let filter = 'all', logs = [], status = null, sending = false;
const SRC = {proxy_a:'Proxy A', run_b:'Máy B', dashboard:'Dashboard'};

function esc(s){return String(s==null?'':s).replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));}

async function refreshStatus(){
  try{
    const r = await fetch('/api/status'); status = await r.json();
    const a = status.proxy_a, b = status.run_b;
    $('pp').textContent = a.listen.split(':').pop(); document.querySelector('.pp2').textContent = a.listen.split(':').pop();
    $('dA').className = 'dot' + (a.running ? ' ok' : '');
    $('sA').textContent = a.running ? 'đang chạy' : 'đã dừng';
    $('dM').className = 'dot' + (a.emqx_connected ? ' ok' : (a.running ? ' warn' : ''));
    $('sM').textContent = (a.emqx_connected ? 'đã kết nối' : 'chưa kết nối') + (status.emqx.host ? ' (' + status.emqx.host + ')' : '');
    $('dB').className = 'dot' + (b.running ? ' ok' : '');
    const modeName = {mock:'mock', agent:'agent', base_url:'base-url', tcp:'tcp'}[b.mode] || b.mode;
    $('sB').textContent = (b.running ? 'đang chạy' : 'đã dừng') + ' [' + modeName + ']';
    const tcp = b.mode === 'tcp';
    $('dU').className = 'dot' + (tcp ? (b.running ? 'warn' : '') : (b.usb_open ? ' ok' : (b.usb_ports.length ? ' warn' : '')));
    $('sU').textContent = tcp ? 'chế độ TCP (2A)' : (b.usb_port ? b.usb_port + (b.usb_open ? ' (đã mở)' : ' (chưa mở)') : 'chưa cắm');
    $('pAinfo').textContent = a.listen + (a.pid ? '  pid ' + a.pid : '') + (a.uptime_s!=null ? '  ' + a.uptime_s + 's' : '') + (!a.running && a.exit_code!=null ? '  thoát mã ' + a.exit_code : '');
    $('pBinfo').textContent = (b.pid ? 'pid ' + b.pid : '') + (b.uptime_s!=null ? '  ' + b.uptime_s + 's' : '') + (!b.running && b.exit_code!=null ? '  thoát mã ' + b.exit_code : '') + (b.mode==='base_url' ? '  ' + b.base_url + (b.relay_api_key_set ? '' : '  (thiếu RELAY_API_KEY)') : '');
    if (!window._modeInit) { $('bMode').value = b.mode; $('bBase').value = b.base_url; $('bTcp').value = b.tcp_port; modeChanged(); window._modeInit = true; }
  }catch(e){
    ['dA','dM','dB','dU'].forEach(i => $(i).className = 'dot');
    $('sA').textContent = 'dashboard không phản hồi';
  }
}
function modeChanged(){
  const m = $('bMode').value;
  $('bBase').style.display = m === 'base_url' ? '' : 'none';
  $('bTcp').style.display = m === 'tcp' ? '' : 'none';
}
async function ctl(name, action, extra){
  const body = Object.assign({name, action}, extra || {});
  const r = await fetch('/api/control', {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify(body)});
  const j = await r.json();
  if (!r.ok) { $('modeMsg').textContent = j.error || 'lỗi'; } else { $('modeMsg').textContent = ''; }
  refreshStatus();
}
function applyMode(){
  ctl('run_b', 'restart', {mode: $('bMode').value, base_url: $('bBase').value, tcp_port: parseInt($('bTcp').value || '9000', 10)});
}

const SAMPLE = JSON.stringify({model:"claude-sonnet-4-5", max_tokens:64, messages:[{role:"user", content:"Xin chào từ TEST2 dashboard"}]}, null, 2);
function preset(k){
  if (k === 'root') { $('method').value = 'GET'; $('path').value = '/'; $('headers').value = ''; $('body').value = ''; }
  if (k === 'post') { $('method').value = 'POST'; $('path').value = '/v1/messages'; $('headers').value = 'content-type: application/json\nx-api-key: fake-key-from-A\nanthropic-version: 2023-06-01'; $('body').value = SAMPLE; }
  if (k === 'sse') { $('method').value = 'GET'; $('path').value = '/stream'; $('headers').value = 'accept: text/event-stream'; $('body').value = ''; }
}

async function send(){
  if (sending) return;
  sending = true; $('sendBtn').disabled = true;
  const payload = {method: $('method').value, path: $('path').value, headers: $('headers').value, body: $('body').value};
  $('respBody').textContent = '';
  $('respMeta').innerHTML = '<span class="muted">Đang gửi ' + esc(payload.method + ' ' + payload.path) + ' ...</span>';
  let headInfo = '';
  try{
    const r = await fetch('/api/send', {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify(payload)});
    if (!r.ok) { const j = await r.json(); throw new Error(j.error || ('HTTP ' + r.status)); }
    const reader = r.body.getReader(); const dec = new TextDecoder(); let buf = '';
    while (true) {
      const {value, done} = await reader.read();
      if (done) break;
      buf += dec.decode(value, {stream:true});
      let idx;
      while ((idx = buf.indexOf('\n\n')) >= 0) {
        const block = buf.slice(0, idx); buf = buf.slice(idx + 2);
        let ev = 'message', data = '';
        block.split('\n').forEach(l => { if (l.startsWith('event:')) ev = l.slice(6).trim(); else if (l.startsWith('data:')) data += l.slice(5).trim(); });
        if (!data) continue;
        const d = JSON.parse(data);
        if (ev === 'head') {
          const cls = d.status < 400 ? 'ok' : 'bad';
          headInfo = '<span class="st ' + cls + '">' + d.status + ' ' + esc(d.reason || '') + '</span> <span class="muted">' + esc(d.http_version) + ' · header sau ' + d.elapsed_ms + ' ms</span><br><span class="muted">' + d.headers.map(h => esc(h[0] + ': ' + h[1])).join('<br>') + '</span>';
          $('respMeta').innerHTML = headInfo;
        } else if (ev === 'chunk') {
          $('respBody').textContent += d.text;
          $('respBody').scrollTop = $('respBody').scrollHeight;
        } else if (ev === 'error') {
          $('respMeta').innerHTML = headInfo + '<div class="st bad">Lỗi: ' + esc(d.error) + '</div>';
        } else if (ev === 'end') {
          $('respMeta').innerHTML = (headInfo || '') + '<div class="muted">Xong sau ' + d.duration_ms + ' ms · ' + d.bytes + ' byte · ' + d.chunks + ' chunk · lịch sử #' + d.id + '</div>' + (d.error ? '<div class="st bad">Lỗi: ' + esc(d.error) + '</div>' : '');
        }
      }
    }
  }catch(e){
    $('respMeta').innerHTML = '<span class="st bad">Lỗi: ' + esc(e.message) + '</span>';
  }
  sending = false; $('sendBtn').disabled = false;
  loadHistory();
}

async function loadHistory(){
  const r = await fetch('/api/history'); const j = await r.json();
  const tb = $('histBody');
  if (!j.items.length) { tb.innerHTML = '<tr><td colspan="6" class="muted">Chưa có request.</td></tr>'; return; }
  tb.innerHTML = j.items.map(h => {
    const st = h.error ? '<span class="st bad">lỗi</span>' : (h.status == null ? '-' : '<span class="st ' + (h.status < 400 ? 'ok' : 'bad') + '">' + h.status + '</span>');
    return '<tr data-id="' + h.id + '" onclick="showDetail(' + h.id + ')"><td>' + h.id + '</td><td class="mono">' + esc((h.time || '').slice(11)) + '</td><td><b>' + esc(h.method) + '</b></td><td class="mono">' + esc(h.path) + '</td><td>' + st + '</td><td>' + (h.duration_ms == null ? '-' : h.duration_ms + ' ms') + '</td></tr>';
  }).join('');
}
function fmtH(list){ return (list || []).map(h => h[0] + ': ' + h[1]).join('\n') || '(không có)'; }
async function showDetail(id){
  const r = await fetch('/api/history/' + id); if (!r.ok) return; const h = await r.json();
  document.querySelectorAll('#histBody tr').forEach(tr => tr.classList.toggle('sel', tr.dataset.id == id));
  $('detail').style.display = 'block';
  $('dTitle').textContent = '#' + h.id + '  ' + h.method + ' ' + h.path + '  → ' + (h.status == null ? '-' : h.status) + '  (' + h.duration_ms + ' ms)  ' + h.time + (h.error ? '  Lỗi: ' + h.error : '');
  $('dReqH').textContent = fmtH(h.request_headers);
  $('dReqB').textContent = h.request_body || '(rỗng)';
  $('dResH').textContent = fmtH(h.response_headers);
  $('dResB').textContent = h.response_body || '(rỗng)';
}
async function clearHist(){ await fetch('/api/history/clear', {method:'POST'}); $('detail').style.display = 'none'; loadHistory(); }

function visible(l){ return filter === 'all' || l.src === filter || (filter === 'run_b' && false); }
function lineHtml(l){
  const req = /\[proxy-a\] \S+ \S+ -> /.test(l.line) ? ' req' : '';
  return '<span class="lg ' + esc(l.src) + req + '"><span class="t">' + esc(l.t) + '</span> <span class="s">' + esc(SRC[l.src] || l.src) + '</span> ' + esc(l.line) + '</span>';
}
function renderLogs(){
  const v = $('logView');
  v.innerHTML = logs.filter(visible).slice().reverse().map(lineHtml).join('');
  if ($('autoScroll').checked) v.scrollTop = 0;
}
function appendLog(l){
  logs.push(l); if (logs.length > 500) logs.shift();
  if (!visible(l)) return;
  const v = $('logView');
  v.insertAdjacentHTML('afterbegin', lineHtml(l));
  while (v.childNodes.length > 500) v.removeChild(v.lastChild);
  if ($('autoScroll').checked) v.scrollTop = 0;
}
function setFilter(f){ filter = f; document.querySelectorAll('.tabs button[data-f]').forEach(b => b.classList.toggle('active', b.dataset.f === f)); renderLogs(); }
async function clearLogs(){ await fetch('/api/logs/clear', {method:'POST'}); logs = []; renderLogs(); }
function connectLogs(){
  const es = new EventSource('/api/logs');
  es.addEventListener('snapshot', e => { logs = JSON.parse(e.data).lines; renderLogs(); });
  es.addEventListener('log', e => appendLog(JSON.parse(e.data)));
  es.onerror = () => {};
}
const FLOW_BOXES = ['a_emqx', 'emqx_esp32', 'esp32_b', 'b_upstream'];
let flowData = {a_emqx: [], emqx_esp32: [], esp32_b: [], b_upstream: []};
let flowStats = {};
function flowItemHtml(e, fresh){
  const arrow = e.dir === 'out' ? '→' : (e.dir === 'in' ? '←' : '•');
  return '<div class="fe ' + esc(e.dir || 'info') + (fresh ? ' fresh' : '') + '"><span class="t">' + esc(e.t) + '</span><span class="d">' + arrow + '</span><span class="x">' + esc(e.text) + '</span></div>';
}
function renderFlowBox(box){
  const v = $('fl_' + box);
  const list = flowData[box] || [];
  v.innerHTML = list.length ? list.map(e => flowItemHtml(e, false)).join('') : '<div class="fempty">Chưa có sự kiện.</div>';
  v.scrollTop = 0;
}
function renderFlowStats(){
  FLOW_BOXES.forEach(box => {
    const st = flowStats[box] || {tx:0, tx_bytes:0, rx:0, rx_bytes:0, events:0};
    const el = $('fb_' + box);
    if (box === 'emqx_esp32') el.textContent = (st.tx + st.rx) + ' gói · ' + (st.tx_bytes + st.rx_bytes) + ' byte';
    else if (box === 'esp32_b') el.textContent = (st.tx + st.rx) + ' đợt · ' + (st.tx_bytes + st.rx_bytes) + ' byte';
    else if (box === 'b_upstream') el.textContent = st.tx + ' request · ' + st.rx + ' phản hồi';
    else el.textContent = 'TX ' + st.tx + ' (' + st.tx_bytes + ' B) · RX ' + st.rx + ' (' + st.rx_bytes + ' B)';
  });
}
function prependFlow(e){
  const box = e.box;
  if (!flowData[box]) return;
  flowData[box].unshift(e);
  if (flowData[box].length > 100) flowData[box].length = 100;
  const v = $('fl_' + box);
  const empty = v.querySelector('.fempty'); if (empty) empty.remove();
  v.insertAdjacentHTML('afterbegin', flowItemHtml(e, true));
  while (v.querySelectorAll('.fe').length > 100) v.removeChild(v.lastElementChild);
  v.scrollTop = 0;
}
async function clearFlow(box){
  await fetch('/api/flow/clear', {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({box})});
  flowData[box] = [];
  flowStats[box] = {tx:0, tx_bytes:0, rx:0, rx_bytes:0, events:0};
  renderFlowBox(box); renderFlowStats();
}
function updateFlowBadges(mon){
  if (mon) {
    const b = $('monBadge');
    b.textContent = 'MQTT monitor: ' + (!mon.enabled ? (mon.detail || 'tắt') : (mon.connected ? 'đang nghe' : (mon.detail || 'chưa kết nối')));
    b.className = 'badge' + (mon.connected ? ' ok' : '');
  }
  if (status) {
    const rb = status.run_b;
    $('usbBadge').textContent = rb.mode === 'tcp' ? 'TCP simulator' : ('USB: ' + (rb.usb_port || 'chưa cắm') + (rb.usb_open ? ' (đã mở)' : ''));
    $('usbBadge').className = 'badge' + (rb.usb_open ? ' ok' : '');
    const modeName = {mock:'mock', agent:'agent', base_url:'real', tcp:'tcp'}[rb.mode] || rb.mode;
    $('modeBadge').textContent = 'chế độ: ' + modeName;
  }
}
function connectFlow(){
  const es = new EventSource('/api/flow');
  es.addEventListener('snapshot', ev => {
    const d = JSON.parse(ev.data);
    FLOW_BOXES.forEach(b => { flowData[b] = (d.boxes && d.boxes[b]) || []; renderFlowBox(b); });
    flowStats = d.stats || {}; renderFlowStats(); updateFlowBadges(d.monitor);
  });
  es.addEventListener('flow', ev => prependFlow(JSON.parse(ev.data)));
  es.addEventListener('stats', ev => { const d = JSON.parse(ev.data); flowStats = d.stats || {}; renderFlowStats(); updateFlowBadges(d.monitor); });
  es.onerror = () => {};
}

// ---------------- ESP32 network (Wi-Fi / SIM)
let netBusy = false, netLast = null;
function netMsg(text, cls){ const m = $('netMsg'); m.textContent = text || ''; m.className = cls || 'muted'; }
function netTab(which){
  $('paneWifi').style.display = which === 'wifi' ? '' : 'none';
  $('paneSim').style.display = which === 'sim' ? '' : 'none';
  $('tabWifi').classList.toggle('active', which === 'wifi');
  $('tabSim').classList.toggle('active', which === 'sim');
}
function togglePw(inputId, btnId){
  const i = $(inputId); const show = i.type === 'password';
  i.type = show ? 'text' : 'password';
  $(btnId).textContent = show ? '🙈' : '👁';
}
function renderNet(d){
  netLast = d;
  const up = d && d.uplink ? d.uplink : null;
  $('nbUplink').textContent = 'Uplink: ' + (up === 'sim' ? 'SIM' : (up === 'wifi' ? 'Wi-Fi' : '?'));
  const w = $('nbWifi');
  if (d && d.ok !== false && d.wifi_ssid !== undefined) {
    if (d.wifi_connected) {
      w.textContent = 'Wi-Fi: ' + (d.wifi_ssid || '?') + (d.ip ? ' · IP ' + d.ip : '') + (d.rssi ? ' · ' + d.rssi + ' dBm' : '');
      w.className = 'nb ok';
    } else {
      w.textContent = 'Wi-Fi: ' + (d.wifi_ssid ? d.wifi_ssid + ' · chưa kết nối' : 'chưa cấu hình');
      w.className = 'nb warn';
    }
    $('nbMqtt').textContent = 'EMQX: ' + (d.mqtt_connected ? 'đã kết nối' : 'chưa kết nối');
    $('nbMqtt').className = 'nb' + (d.mqtt_connected ? ' ok' : ' warn');
    if (d.wifi_ssid && !$('wifiSsid').value && !window._ssidTouched) $('wifiSsid').value = d.wifi_ssid;
    if (d.sim_apn && !window._apnTouched) { $('simApn').value = d.sim_apn; markApn(); }
  } else {
    w.textContent = 'Wi-Fi: không rõ'; w.className = 'nb';
    $('nbMqtt').textContent = 'EMQX: không rõ'; $('nbMqtt').className = 'nb';
  }
  $('nbSim').textContent = 'Mạch SIM: ' + (d && d.sim_installed ? 'Đã lắp' : 'Chưa lắp');
}
async function netCall(url, body, method){
  const opt = {method: method || 'POST'};
  if (body !== undefined) { opt.headers = {'Content-Type':'application/json'}; opt.body = JSON.stringify(body); }
  const r = await fetch(url, opt);
  return await r.json();
}
async function netRefresh(silent){
  try{
    const d = await netCall('/api/esp32/status', undefined, 'GET');
    renderNet(d);
    if (d.ok) { if (!silent) netMsg(d.message || 'Đã cập nhật trạng thái.', 'muted'); }
    else netMsg(d.message || d.error || 'Không đọc được trạng thái ESP32.', 'st bad');
    return d;
  }catch(e){ netMsg('Lỗi: ' + e.message, 'st bad'); }
}
async function netScan(){
  if (netBusy) return;
  netBusy = true; $('scanBtn').disabled = true;
  netMsg('Đang quét Wi-Fi quanh ESP32 ...', 'muted');
  try{
    const d = await netCall('/api/esp32/wifi/scan', {});
    renderNet(d);
    const list = $('scanList');
    if (!d.ok) { netMsg(d.message || 'Quét Wi-Fi thất bại.', 'st bad'); list.innerHTML = ''; }
    else {
      const nets = d.networks || [];
      list.innerHTML = nets.length ? nets.map((n, i) => '<button type="button" data-i="' + i + '">' + esc(n.ssid) + ' <span class="muted">' + esc(n.rssi) + ' dBm · ' + esc(n.auth || '') + '</span></button>').join('') : '<span class="muted">Không thấy mạng nào.</span>';
      list.querySelectorAll('button').forEach(b => b.onclick = () => { $('wifiSsid').value = nets[+b.dataset.i].ssid; window._ssidTouched = true; $('wifiPass').focus(); });
      netMsg('Tìm thấy ' + nets.length + ' mạng. Bấm vào một mạng để điền SSID, hoặc tự nhập tay.', 'muted');
    }
  }catch(e){ netMsg('Lỗi: ' + e.message, 'st bad'); }
  netBusy = false; $('scanBtn').disabled = false;
}
async function netConnect(){
  const ssid = $('wifiSsid').value;
  if (!ssid.trim()) { netMsg('Hãy nhập tên Wi-Fi (SSID).', 'st bad'); return; }
  $('wifiConnBtn').disabled = true;
  netMsg('Đang gửi cấu hình Wi-Fi "' + ssid + '" tới ESP32 ...', 'muted');
  try{
    const d = await netCall('/api/esp32/wifi/connect', {ssid: ssid, password: $('wifiPass').value});
    renderNet(d);
    if (!d.ok) { netMsg(d.message || 'Không gửi được cấu hình Wi-Fi.', 'st bad'); }
    else {
      netMsg('ESP32 đã nhận cấu hình và đang kết nối "' + ssid + '". Đang kiểm tra trạng thái ...', 'muted');
      let last = d;
      for (let i = 0; i < 8; i++) {
        await new Promise(res => setTimeout(res, 2000));
        last = await netCall('/api/esp32/status', undefined, 'GET');
        renderNet(last);
        if (last.ok && last.wifi_connected && last.wifi_ssid === ssid) break;
      }
      if (last.ok && last.wifi_connected && last.wifi_ssid === ssid) {
        netMsg('Đã kết nối Wi-Fi "' + ssid + '"' + (last.ip ? ' · IP ' + last.ip : '') + (last.mqtt_connected ? ' · EMQX đã kết nối' : ' · đang chờ kết nối EMQX') + '. Cấu hình đã lưu vào NVS.', 'st ok');
        $('wifiPass').value = '';
      } else {
        netMsg('ESP32 chưa kết nối được "' + ssid + '" sau ~16 giây. Kiểm tra lại SSID/mật khẩu rồi thử lại (cấu hình đã được lưu).', 'st bad');
      }
    }
  }catch(e){ netMsg('Lỗi: ' + e.message, 'st bad'); }
  $('wifiConnBtn').disabled = false;
}
function markApn(){
  const v = $('simApn').value;
  document.querySelectorAll('.apnPresets button').forEach(b => b.classList.toggle('active', b.dataset.apn !== '' && b.dataset.apn === v));
}
function apnPreset(apn, btn){
  window._apnTouched = true;
  if (apn) $('simApn').value = apn; else { $('simApn').value = ''; $('simApn').focus(); }
  document.querySelectorAll('.apnPresets button').forEach(b => b.classList.toggle('active', b === btn));
}
async function simSave(){
  const apn = $('simApn').value;
  if (!apn.trim()) { netMsg('Hãy nhập APN.', 'st bad'); return; }
  $('simSaveBtn').disabled = true;
  try{
    const d = await netCall('/api/esp32/sim/config', {apn: apn, pin: $('simPin').value});
    renderNet(d);
    if (d.ok) { netMsg('Đã lưu cấu hình SIM (APN ' + apn + ') vào NVS của ESP32. Mạch SIM chưa lắp.', 'st ok'); $('simPin').value = ''; }
    else netMsg(d.message || 'Không lưu được cấu hình SIM.', 'st bad');
  }catch(e){ netMsg('Lỗi: ' + e.message, 'st bad'); }
  $('simSaveBtn').disabled = false;
}
document.addEventListener('DOMContentLoaded', () => {
  $('wifiSsid').addEventListener('input', () => { window._ssidTouched = true; });
  $('simApn').addEventListener('input', () => { window._apnTouched = true; markApn(); });
  netRefresh(true);
});
document.addEventListener('keydown', e => { if ((e.metaKey || e.ctrlKey) && e.key === 'Enter') send(); });
refreshStatus().then(() => updateFlowBadges(null)); loadHistory(); connectLogs(); connectFlow();
setInterval(refreshStatus, 2000);
setInterval(loadHistory, 5000);
</script>
</body>
</html>
"""


def build_parser():
    p = argparse.ArgumentParser(description="TEST2 local web dashboard")
    p.add_argument("--port", type=int, default=8088)
    p.add_argument("--proxy-port", type=int, default=8080)
    p.add_argument("--no-autostart", action="store_true", help="khong tu khoi dong proxy_a / run_b")
    p.add_argument("--b-mode", choices=("mock", "agent", "base_url", "real", "tcp"), default="mock")
    p.add_argument("--b-base-url", default="https://api.anthropic.com")
    p.add_argument("--b-tcp-port", type=int, default=9000)
    p.add_argument("--no-mqtt-monitor", action="store_true",
                   help="khong mo client MQTT chi-doc de theo doi relay/<dev>/#")
    return p


def main(argv=None):
    load_env()
    SECRETS.refresh()
    args = build_parser().parse_args(argv)
    manager = Manager(args.proxy_port, autostart=not args.no_autostart)
    manager.b_mode = "base_url" if args.b_mode == "real" else args.b_mode
    manager.b_base_url = args.b_base_url
    manager.b_tcp_port = args.b_tcp_port
    server = DashboardServer(("127.0.0.1", args.port), manager)
    stop_once = threading.Event()

    def shutdown(signum=None, frame=None):
        if stop_once.is_set():
            return
        stop_once.set()
        LOGS.add("dashboard", "[dashboard] dang tat, dung cac tien trinh con ...")
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGHUP, signal.SIG_IGN)

    if not args.no_autostart:
        try:
            manager.start_b()
        except ValueError as exc:
            LOGS.add("dashboard", f"[dashboard] khong khoi dong duoc May B: {exc}")
        manager.start_proxy()
    if not args.no_mqtt_monitor:
        MONITOR.start()
    print(f"[dashboard] http://127.0.0.1:{args.port}  (proxy A: 127.0.0.1:{args.proxy_port})", flush=True)
    try:
        server.serve_forever(poll_interval=0.5)
    finally:
        manager.shutdown()
        MONITOR.stop()
        server.server_close()
        print("[dashboard] da dung.", flush=True)


if __name__ == "__main__":
    main()
