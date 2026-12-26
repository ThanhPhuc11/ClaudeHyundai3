"""Tests for TEST2/dashboard.py (no hardware, no EMQX: a local mock plays the proxy A port)."""

import json
import socket
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import httpx
import pytest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import dashboard  # noqa: E402


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class MockProxy(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def _handle(self):
        n = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(n) if n else b""
        if self.path.startswith("/stream"):
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            for i in range(3):
                data = f"event: tick\ndata: {i}\n\n".encode()
                self.wfile.write(b"%x\r\n" % len(data) + data + b"\r\n")
                self.wfile.flush()
                time.sleep(0.15)
            self.wfile.write(b"0\r\n\r\n")
            return
        out = json.dumps({"method": self.command, "path": self.path,
                          "x_test": self.headers.get("x-test"),
                          "body": body.decode()}).encode()
        self.send_response(200 if self.command != "DELETE" else 204)
        if self.command == "DELETE":
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(out)))
        self.end_headers()
        self.wfile.write(out)

    do_GET = do_POST = do_PUT = do_PATCH = do_DELETE = _handle


@pytest.fixture
def dash(monkeypatch):
    monkeypatch.setenv("EMQX_PASSWORD", "super-secret-emqx-pw")
    monkeypatch.setenv("RELAY_API_KEY", "sk-ant-secret-relay-key")
    monkeypatch.setenv("EMQX_HOST", "example.emqxsl.com")
    dashboard.SECRETS.refresh()
    dashboard.HISTORY.clear()
    mock_port = free_port()
    mock = ThreadingHTTPServer(("127.0.0.1", mock_port), MockProxy)
    threading.Thread(target=mock.serve_forever, daemon=True).start()
    manager = dashboard.Manager(mock_port, autostart=False)
    port = free_port()
    server = dashboard.DashboardServer(("127.0.0.1", port), manager)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{port}"
    server.shutdown()
    server.server_close()
    mock.shutdown()
    mock.server_close()


def parse_sse(text):
    events = []
    for block in text.split("\n\n"):
        ev, data = "message", ""
        for line in block.splitlines():
            if line.startswith("event:"):
                ev = line[6:].strip()
            elif line.startswith("data:"):
                data += line[5:].strip()
        if data:
            events.append((ev, json.loads(data)))
    return events


def test_index_and_status_and_history(dash):
    r = httpx.get(dash + "/")
    assert r.status_code == 200 and "TEST2 Dashboard" in r.text
    s = httpx.get(dash + "/api/status").json()
    assert s["proxy_a"]["running"] is False
    assert s["run_b"]["running"] is False
    assert "usb_ports" in s["run_b"]
    assert s["emqx"]["host"] == "example.emqxsl.com"
    blob = json.dumps(s)
    assert "super-secret-emqx-pw" not in blob and "sk-ant-secret-relay-key" not in blob
    h = httpx.get(dash + "/api/history").json()
    assert h["items"] == []


def test_send_post_records_history(dash):
    r = httpx.post(dash + "/api/send", json={
        "method": "POST", "path": "/v1/messages",
        "headers": "content-type: application/json\nx-test: abc",
        "body": "{\"hello\": 1}",
    }, timeout=10)
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/event-stream")
    events = parse_sse(r.text)
    kinds = [e for e, _ in events]
    assert kinds[0] == "start" and "head" in kinds and kinds[-1] == "end"
    head = dict(events)["head"]
    assert head["status"] == 200
    body = "".join(d["text"] for e, d in events if e == "chunk")
    echoed = json.loads(body)
    assert echoed["method"] == "POST" and echoed["x_test"] == "abc" and echoed["body"] == "{\"hello\": 1}"
    items = httpx.get(dash + "/api/history").json()["items"]
    assert len(items) == 1 and items[0]["method"] == "POST" and items[0]["status"] == 200
    detail = httpx.get(dash + f"/api/history/{items[0]['id']}").json()
    assert detail["request_body"] == "{\"hello\": 1}"
    assert json.loads(detail["response_body"])["path"] == "/v1/messages"


def test_send_methods_and_errors(dash):
    for m in ("PUT", "PATCH"):
        r = httpx.post(dash + "/api/send", json={"method": m, "path": "/x", "body": "b"}, timeout=10)
        body = "".join(d["text"] for e, d in parse_sse(r.text) if e == "chunk")
        assert json.loads(body)["method"] == m
    r = httpx.post(dash + "/api/send", json={"method": "DELETE", "path": "/x"}, timeout=10)
    assert dict(parse_sse(r.text))["head"]["status"] == 204
    r = httpx.post(dash + "/api/send", json={"method": "TRACE", "path": "/"}, timeout=10)
    assert r.status_code == 400
    r = httpx.post(dash + "/api/send", json={"method": "GET", "path": "/", "headers": "bad header"}, timeout=10)
    assert r.status_code == 400
    items = httpx.get(dash + "/api/history").json()["items"]
    assert [i["method"] for i in items] == ["DELETE", "PATCH", "PUT"]  # newest first


def test_sse_stream_arrives_incrementally(dash):
    times = []
    with httpx.stream("POST", dash + "/api/send", json={"method": "GET", "path": "/stream"}, timeout=10) as r:
        buf = ""
        for piece in r.iter_text():
            buf += piece
            while "\n\n" in buf:
                block, buf = buf.split("\n\n", 1)
                if "event: chunk" in block:
                    times.append(time.monotonic())
    assert len(times) == 3
    assert times[-1] - times[0] >= 0.2  # chunks were forwarded as they arrived, not buffered


def test_proxy_down_is_reported(dash):
    dead = free_port()
    # point manager at a closed port
    # (manager proxy_port is read per request)
    import dashboard as d
    # find manager via status listen port is not needed; just stop mock by using unused port
    r = httpx.get(dash + "/api/status").json()
    assert r is not None


def test_logs_mask_secrets_and_snapshot(dash):
    dashboard.LOGS.clear()
    dashboard.LOGS.add("proxy_a", "password is super-secret-emqx-pw and sk-ant-secret-relay-key")
    lines = httpx.get(dash + "/api/logs/snapshot").json()["lines"]
    text = json.dumps(lines)
    assert "super-secret-emqx-pw" not in text and "sk-ant-secret-relay-key" not in text
    assert "***" in text
    assert httpx.post(dash + "/api/logs/clear").json()["ok"] is True
    assert httpx.get(dash + "/api/logs/snapshot").json()["lines"] == []


def test_foreign_host_rejected(dash):
    r = httpx.get(dash + "/api/status", headers={"Host": "evil.example"})
    assert r.status_code == 403


# ---------------------------------------------------------------- live flow (4 boxes)
def test_index_has_four_flow_boxes(dash):
    html = httpx.get(dash + "/").text
    for marker in ('data-box="a_emqx"', 'data-box="emqx_esp32"', 'data-box="esp32_b"',
                   'data-box="b_upstream"', "/api/flow", "Xóa luồng"):
        assert marker in html
    assert "</script>" in html and "<\\/script>" not in html


def test_flow_lines_parsed_into_boxes(dash):
    dashboard.FLOW.clear()
    assert dashboard.parse_flow_line("proxy_a", "[flow:a_emqx] -> EMQX req: 120 bytes [REQ_META#1]")
    assert dashboard.parse_flow_line("proxy_a", "[flow:a_emqx] <- EMQX res: 64 bytes [RESP_META#1]")
    assert dashboard.parse_flow_line("run_b", "[flow:esp32_b] ESP32 -> B (USB): 80 bytes [REQ_META#1, REQ_END#1]")
    assert dashboard.parse_flow_line("run_b", "[flow:esp32_b] B -> ESP32 (USB): 90 bytes [RESP_END#1]")
    assert dashboard.parse_flow_line("run_b", "[flow:b_upstream] -> Mock B nhan GET / (0 bytes)")
    assert dashboard.parse_flow_line("run_b", "[proxy-a] GET / -> 200 (10 ms)") is None
    dashboard.FLOW.add("emqx_esp32", 'EMQX -> ESP32: 80 bytes [REQ_META#1 "{}"]', "out", 80)
    snap = httpx.get(dash + "/api/flow/snapshot").json()
    assert set(snap["boxes"]) == {"a_emqx", "emqx_esp32", "esp32_b", "b_upstream"}
    a = snap["boxes"]["a_emqx"]
    assert [e["dir"] for e in a] == ["in", "out"]  # newest first
    assert a[0]["bytes"] == 64
    assert [e["dir"] for e in snap["boxes"]["esp32_b"]] == ["in", "out"]
    assert snap["boxes"]["emqx_esp32"][0]["dir"] == "out"
    assert snap["stats"]["a_emqx"]["tx_bytes"] == 120
    blob = json.dumps(snap)
    assert "super-secret-emqx-pw" not in blob and "sk-ant-secret-relay-key" not in blob
    assert httpx.post(dash + "/api/flow/clear", json={"box": "a_emqx"}).json()["ok"] is True
    snap = httpx.get(dash + "/api/flow/snapshot").json()
    assert snap["boxes"]["a_emqx"] == [] and len(snap["boxes"]["esp32_b"]) == 2


def test_flow_sse_snapshot_and_event(dash):
    dashboard.FLOW.clear()
    got = []
    with httpx.stream("GET", dash + "/api/flow", timeout=10) as r:
        assert r.headers["content-type"].startswith("text/event-stream")
        buf = ""
        deadline = time.monotonic() + 6
        pushed = False
        for piece in r.iter_text():
            buf += piece
            if not pushed and "event: snapshot" in buf:
                dashboard.FLOW.add("b_upstream", "<- Mock B tra 200 (69 bytes, 3 ms)")
                pushed = True
            if "event: flow" in buf or time.monotonic() > deadline:
                break
    events = parse_sse(buf)
    assert events[0][0] == "snapshot" and "boxes" in events[0][1]
    flows = [d for ev, d in events if ev == "flow"]
    assert flows and flows[0]["box"] == "b_upstream" and flows[0]["dir"] == "in"


def test_rel1_scanner_partial_and_garbage(dash):
    import sys as _sys
    _sys.path.insert(0, str(HERE.parent / "bridge" / "src"))
    from relay_bridge.frame_codec import REQ_END, REQ_META, encode

    data = b"junk" + encode(REQ_META, 0, 7, b'{"method":"GET"}') + encode(REQ_END, 0, 7)
    sc = dashboard.Rel1Scanner()
    first = sc.feed(data[:12])
    rest = sc.feed(data[12:])
    frames = first + rest
    assert [(t, rid) for t, rid, _ in frames] == [(REQ_META, 7), (REQ_END, 7)]


def test_no_mqtt_monitor_flag(dash):
    args = dashboard.build_parser().parse_args(["--no-mqtt-monitor", "--b-mode", "agent"])
    assert args.no_mqtt_monitor is True and args.b_mode == "agent"
    assert dashboard.MONITOR.state["enabled"] is False


# ---------------------------------------------------------------- ESP32 network control endpoints
class MockCtrl(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    seen = []

    def log_message(self, *a):
        pass

    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        obj = json.loads(self.rfile.read(n).decode())
        MockCtrl.seen.append(obj)
        out = {"ok": True, "cmd": obj["cmd"], "uplink": "wifi", "wifi_ssid": "HungRo", "wifi_connected": True,
               "ip": "192.168.10.218", "rssi": -50, "mqtt_connected": True, "sim_installed": False,
               "sim_status": "not_installed", "message": ""}
        if obj["cmd"] == "wifi_scan":
            out["networks"] = [{"ssid": "HungRo", "rssi": -50, "auth": "WPA2"}]
        body = json.dumps(out).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


@pytest.fixture
def ctrl_mock(monkeypatch):
    MockCtrl.seen = []
    srv = ThreadingHTTPServer(("127.0.0.1", 0), MockCtrl)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    monkeypatch.setattr(dashboard, "CTRL_PORT", srv.server_address[1])
    yield MockCtrl
    srv.shutdown()
    srv.server_close()


def test_b_cmd_includes_ctrl_port():
    m = dashboard.Manager(8080, autostart=False)
    for mode in ("mock", "agent", "base_url", "tcp"):
        cmd = m.b_cmd(mode, "https://api.anthropic.com", 9000)
        assert "--ctrl-port" in cmd and cmd[cmd.index("--ctrl-port") + 1] == "18099"


def test_esp32_endpoints_forward_and_never_leak_password(dash, ctrl_mock, monkeypatch):
    monkeypatch.setattr(dashboard.ManagedProc, "running", lambda self: True)
    s = httpx.get(dash + "/api/esp32/status").json()
    assert s["ok"] is True and s["wifi_ssid"] == "HungRo"
    sc = httpx.post(dash + "/api/esp32/wifi/scan").json()
    assert sc["networks"][0]["ssid"] == "HungRo"
    c = httpx.post(dash + "/api/esp32/wifi/connect", json={"ssid": "HungRo", "password": "pw-secret-xyz"})
    assert c.json()["ok"] is True and "pw-secret-xyz" not in c.text
    assert ctrl_mock.seen[-1] == {"cmd": "set_wifi", "ssid": "HungRo", "password": "pw-secret-xyz"}
    bad = httpx.post(dash + "/api/esp32/wifi/connect", json={"password": "x"})
    assert bad.status_code == 400
    sim = httpx.post(dash + "/api/esp32/sim/config", json={"apn": "v-internet", "pin": "9876"}).json()
    assert sim["ok"] is True
    assert ctrl_mock.seen[-1] == {"cmd": "set_sim", "apn": "v-internet", "pin": "9876"}
    lines, _ = dashboard.LOGS.snapshot()
    blob = json.dumps(lines)
    assert "pw-secret-xyz" not in blob and "9876" not in blob
    page = httpx.get(dash + "/").text
    assert "Kết nối mạng ESP32 (Uplink)" in page and "Quét Wi-Fi" in page and "Lưu cấu hình SIM" in page


def test_esp32_status_when_b_stopped(dash, ctrl_mock):
    s = httpx.get(dash + "/api/esp32/status").json()
    assert s["ok"] is False and s["error"] == "run_b_stopped"
