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
ROOT = HERE.parent
sys.path.insert(0, str(HERE))

import httpx  # noqa: E402

from mqtt_common import load_env  # noqa: E402

NATIVE_VID = 0x303A
LOG_MAX = 500
HISTORY_MAX = 200
BODY_STORE_MAX = 256 * 1024
REQ_BODY_MAX = 4 * 1024 * 1024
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
        env_file = HERE / ".env"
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
        return [sys.executable, "-u", str(HERE / "proxy_a.py"), "--listen", f"127.0.0.1:{self.proxy_port}"]

    def b_cmd(self, mode, base_url, tcp_port):
        cmd = [sys.executable, "-u", str(HERE / "run_b.py")]
        if mode == "tcp":
            cmd += ["--mock", "--tcp-port", str(tcp_port)]
        elif mode == "base_url":
            cmd += ["--base-url", base_url]
        elif mode == "agent":
            cmd += ["--agent", "--spool-dir", str(HERE / "spool")]
        else:
            cmd += ["--mock"]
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
            "time": now_full(),
        }

    def shutdown(self):
        for p in (self.proxy_a, self.run_b):
            try:
                p.stop()
            except Exception:
                pass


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
        if path.startswith("/api/history/"):
            try:
                hid = int(path.rsplit("/", 1)[1])
            except ValueError:
                return self._send(400, {"error": "id khong hop le"})
            item = history_get(hid)
            return self._send(200, item) if item else self._send(404, {"error": "khong tim thay"})
        if path == "/api/logs":
            return self._stream_logs()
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
            if path == "/api/control":
                data = self._read_json()
                self.server.manager.control(data.get("name"), data.get("action"),
                                            mode=data.get("mode"), base_url=data.get("base_url"),
                                            tcp_port=data.get("tcp_port"))
                time.sleep(0.3)
                return self._send(200, self.server.manager.status())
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
        <label style="margin:0 4px;display:flex;gap:4px;align-items:center"><input type="checkbox" id="autoScroll" checked>Tự cuộn</label>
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
  v.innerHTML = logs.filter(visible).map(lineHtml).join('');
  if ($('autoScroll').checked) v.scrollTop = v.scrollHeight;
}
function appendLog(l){
  logs.push(l); if (logs.length > 500) logs.shift();
  if (!visible(l)) return;
  const v = $('logView');
  v.insertAdjacentHTML('beforeend', lineHtml(l));
  while (v.childNodes.length > 500) v.removeChild(v.firstChild);
  if ($('autoScroll').checked) v.scrollTop = v.scrollHeight;
}
function setFilter(f){ filter = f; document.querySelectorAll('.tabs button[data-f]').forEach(b => b.classList.toggle('active', b.dataset.f === f)); renderLogs(); }
async function clearLogs(){ await fetch('/api/logs/clear', {method:'POST'}); logs = []; renderLogs(); }
function connectLogs(){
  const es = new EventSource('/api/logs');
  es.addEventListener('snapshot', e => { logs = JSON.parse(e.data).lines; renderLogs(); });
  es.addEventListener('log', e => appendLog(JSON.parse(e.data)));
  es.onerror = () => {};
}
document.addEventListener('keydown', e => { if ((e.metaKey || e.ctrlKey) && e.key === 'Enter') send(); });
refreshStatus(); loadHistory(); connectLogs();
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
    print(f"[dashboard] http://127.0.0.1:{args.port}  (proxy A: 127.0.0.1:{args.proxy_port})", flush=True)
    try:
        server.serve_forever(poll_interval=0.5)
    finally:
        manager.shutdown()
        server.server_close()
        print("[dashboard] da dung.", flush=True)


if __name__ == "__main__":
    main()
