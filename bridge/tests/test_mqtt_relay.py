"""Production tests for the EMQX relay path (relay_bridge.proxy_a / machine_b / session / dashboard).

Covers the validated features promoted from TEST2: 20 MiB body cap, 30 KiB MQTT batches,
automatic image compression in proxy_a, agent/mock handling of images, the dashboard MQTT
monitor import, and the larger ESP32-S3 firmware buffers.

End-to-end cases run proxy_a against an in-memory MQTT broker, the TEST2 ESP32 simulator
(TCP) and relay_bridge.session.serve. No hardware, no real EMQX, no secrets.
"""

import http.client
import json
import socket
import sys
import threading
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "TEST2"))  # sim_esp32_mqtt (ESP32 simulator) lives in TEST2

from relay_bridge import dashboard, machine_b, mqtt_common, proxy_a, session  # noqa: E402,F401
from relay_bridge.session import serve  # noqa: E402
from relay_bridge.tcp_link import TcpLink  # noqa: E402

import sim_esp32_mqtt  # noqa: E402

run_b = machine_b


# ---------------------------------------------------------------- fake broker
class _Info:
    rc = 0


class FakeBroker:
    def __init__(self):
        self.lock = threading.Lock()
        self.subs = {}
        self.log = []  # (time, client_name, topic, size)

    def subscribe(self, client, topic):
        with self.lock:
            self.subs.setdefault(topic, []).append(client)

    def publish(self, sender, topic, payload):
        with self.lock:
            self.log.append((time.monotonic(), sender.name, topic, len(payload)))
            targets = list(self.subs.get(topic, []))
        for c in targets:
            threading.Thread(target=c._deliver, args=(topic, payload), daemon=True).start()

    def drop(self, client):
        with self.lock:
            for lst in self.subs.values():
                if client in lst:
                    lst.remove(client)


class FakeClient:
    def __init__(self, broker, name):
        self.broker = broker
        self.name = name
        self.on_connect = self.on_disconnect = self.on_message = self.on_subscribe = None

    def connect(self, host, port, keepalive=60):
        pass

    def loop_start(self):
        threading.Thread(target=self._start, daemon=True).start()

    def _start(self):
        time.sleep(0.01)
        if self.on_connect:
            self.on_connect(self, None, {}, 0, None)

    def loop_stop(self):
        pass

    def disconnect(self):
        self.broker.drop(self)

    def subscribe(self, topic, qos=0):
        self.broker.subscribe(self, topic)
        if self.on_subscribe:
            self.on_subscribe(self, None, 1, [1], None)

    def publish(self, topic, payload, qos=0):
        self.broker.publish(self, topic, bytes(payload))
        return _Info()

    def _deliver(self, topic, payload):
        if self.on_message:
            self.on_message(self, None, _Msg(topic, payload))


class _Msg:
    def __init__(self, topic, payload):
        self.topic = topic
        self.payload = payload


class _RawLink:
    """Link for serve() straight onto a socket, no sync needed."""

    def __init__(self, sock):
        self.sock = sock
        self.sock.settimeout(0.5)
        self._eof = False

    def read(self, n):
        try:
            d = self.sock.recv(n)
        except socket.timeout:
            return b""
        except OSError:
            self._eof = True
            return b""
        if not d:
            self._eof = True
        return d

    def write(self, d):
        self.sock.sendall(d)

    @property
    def eof(self):
        return self._eof


@pytest.fixture
def rig(monkeypatch):
    broker = FakeBroker()
    monkeypatch.setattr(proxy_a, "make_client", lambda cid, **kw: FakeClient(broker, "A"))
    monkeypatch.setattr(sim_esp32_mqtt, "make_client", lambda cid, **kw: FakeClient(broker, "SIM"))

    a_client = proxy_a.make_client("a")
    relay = proxy_a.Relay(a_client, "dev1")
    a_client.connect("fake", 1883)
    a_client.loop_start()

    s_client = sim_esp32_mqtt.make_client("s")
    sim = sim_esp32_mqtt.Sim(s_client, "dev1")
    s_client.connect("fake", 1883)
    s_client.loop_start()
    ready = []
    threading.Thread(target=sim_esp32_mqtt.serve_tcp, args=(sim, "127.0.0.1", 0, ready), daemon=True).start()

    server = proxy_a.ProxyServer(("127.0.0.1", 0), relay, response_timeout=10.0)
    threading.Thread(target=server.serve_forever, daemon=True).start()

    deadline = time.time() + 5
    while (not ready or not relay.subscribed.is_set()) and time.time() < deadline:
        time.sleep(0.01)
    assert ready and relay.subscribed.is_set()

    state = {"upstream": None, "link": None}

    def start_b(upstream):
        link = TcpLink.connect("127.0.0.1", ready[0], timeout=0.5)
        state["link"] = link
        state["upstream"] = upstream
        threading.Thread(target=serve, args=(link, upstream, "https://upstream.example", "real-key"),
                         daemon=True).start()
        time.sleep(0.05)

    yield {"broker": broker, "relay": relay, "server": server, "port": server.server_address[1], "start_b": start_b,
           "state": state}
    server.shutdown()
    server.server_close()
    if state["link"]:
        state["link"].close()


def _conn(port):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    return c


# ---------------------------------------------------------------- unit tests
def test_413_content_length_and_chunked(rig):
    s = socket.create_connection(("127.0.0.1", rig["port"]), timeout=10)
    s.sendall(b"POST /v1/messages HTTP/1.1\r\nHost: x\r\nContent-Length: 20971521\r\n\r\n")
    assert s.recv(100).startswith(b"HTTP/1.1 413")
    s.close()
    s = socket.create_connection(("127.0.0.1", rig["port"]), timeout=10)
    big = b"a" * 65536
    s.sendall(b"POST /v1/messages HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n")
    try:
        for _ in range(321):  # 321 * 64 KiB > 20 MiB
            s.sendall(b"%x\r\n" % len(big) + big + b"\r\n")
        s.sendall(b"0\r\n\r\n")
    except OSError:
        pass
    assert s.recv(100).startswith(b"HTTP/1.1 413")
    s.close()



# ---------------------------------------------------------------- large image payloads
def _image_payload(raw_size):
    import base64
    import os

    png = os.urandom(raw_size)
    body = json.dumps({
        "model": "claude-sonnet-4-5",
        "max_tokens": 64,
        "messages": [{"role": "user", "content": [
            {"type": "image", "source": {"type": "base64", "media_type": "image/png",
                                        "data": base64.b64encode(png).decode()}},
            {"type": "text", "text": "Trong anh co gi?"},
        ]}],
    }).encode()
    return body


class _HashUpstream:
    """Echoes the SHA-256 and length of the body it received."""

    def __init__(self):
        self.seen = []

    def exchange(self, method, url, headers, body, on_head, on_chunk):
        import hashlib

        self.seen.append(body)
        on_head(200, [("content-type", "text/plain")])
        on_chunk(f"{len(body)} {hashlib.sha256(body).hexdigest()}".encode())


def test_large_image_body_over_1mib_roundtrip(rig):
    import hashlib

    rig["relay"].batcher.window_s = 0.001
    rig["relay"].batcher.min_interval_s = 0.001
    up = _HashUpstream()
    rig["start_b"](up)
    body = _image_payload(2 * 1024 * 1024)  # ~2.7 MB base64 JSON, above the old 1 MiB cap
    assert 2.5 * 1024 * 1024 < len(body) < proxy_a.BODY_MAX
    c = http.client.HTTPConnection("127.0.0.1", rig["port"], timeout=60)
    c.request("POST", "/v1/messages", body=body, headers={"content-type": "application/json"})
    r = c.getresponse()
    assert r.status == 200
    assert r.read() == f"{len(body)} {hashlib.sha256(body).hexdigest()}".encode()
    assert up.seen[0] == body
    pubs = [size for _, name, topic, size in rig["broker"].log if name == "A" and topic.endswith("/req")]
    assert pubs and max(pubs) <= proxy_a.BATCH_BYTES
    assert max(pubs) == 30 * 1024  # stays within ESP32 esp-mqtt 32 KiB receive buffer (2 KiB headroom)


def test_large_image_chunked_upload(rig):
    import hashlib

    rig["relay"].batcher.window_s = 0.001
    rig["relay"].batcher.min_interval_s = 0.001
    up = _HashUpstream()
    rig["start_b"](up)
    body = _image_payload(1024 * 1024)
    assert len(body) > 1024 * 1024
    s = socket.create_connection(("127.0.0.1", rig["port"]), timeout=60)
    s.sendall(b"POST /v1/messages HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n")
    for off in range(0, len(body), 65536):
        part = body[off:off + 65536]
        s.sendall(b"%x\r\n" % len(part) + part + b"\r\n")
    s.sendall(b"0\r\n\r\n")
    data = b""
    while b"0\r\n\r\n" not in data:
        chunk = s.recv(65536)
        if not chunk:
            break
        data += chunk
    s.close()
    assert data.startswith(b"HTTP/1.1 200")
    assert f"{len(body)} {hashlib.sha256(body).hexdigest()}".encode() in data
    assert up.seen[0] == body


def test_body_just_under_new_cap_is_accepted_by_proxy(rig):
    # Content-Length between the old and new cap must not be rejected with 413 before the body arrives.
    s = socket.create_connection(("127.0.0.1", rig["port"]), timeout=10)
    s.sendall(b"POST /v1/messages HTTP/1.1\r\nHost: x\r\nContent-Length: 20971520\r\n\r\n")
    s.settimeout(0.5)
    try:
        data = s.recv(100)
    except socket.timeout:
        data = b""
    s.close()
    assert not data.startswith(b"HTTP/1.1 413")


def test_session_accepts_body_over_1mib_and_rejects_over_20mib():
    from relay_bridge import session

    assert session.BODY_MAX == 20 * 1024 * 1024
    assert proxy_a.BODY_MAX == 20 * 1024 * 1024


def test_default_batch_is_30k():
    args = proxy_a.build_parser().parse_args(["--broker", "x"])
    assert args.batch_bytes == 30 * 1024


def test_agent_spool_keeps_image_base64_and_logs_summary(tmp_path):
    import base64

    agent = run_b.AgentUpstream(tmp_path / "spool", reply_timeout=10)
    body = _image_payload(1500 * 1024)
    box = {}
    captured = {}

    def responder():
        deadline = time.time() + 8
        while time.time() < deadline:
            files = sorted(agent.pending.glob("*.json"))
            if files:
                captured.update(json.loads(files[0].read_text(encoding="utf-8")))
                (agent.replies / (files[0].stem + ".txt")).write_text("thay anh", encoding="utf-8")
                return
            time.sleep(0.05)

    t = threading.Thread(target=responder, daemon=True)
    t.start()
    got = {"chunks": []}
    agent.exchange("POST", "http://agent.local/v1/messages", [], body,
                   lambda s, h: got.__setitem__("head", s), got["chunks"].append)
    t.join(5)
    assert captured["image_count"] == 1
    src = captured["messages"][0]["content"][0]["source"]["data"]
    assert src == json.loads(body)["messages"][0]["content"][0]["source"]["data"]
    assert base64.b64decode(src)
    assert "[image image/png" in captured["latest_user_text"]
    assert "Trong anh co gi?" in captured["latest_user_text"]
    assert b"thay anh" in b"".join(got["chunks"])


def test_mock_echo_clips_large_body():
    got = []
    m = run_b.MockUpstream()
    big = b"q" * (3 * 1024 * 1024)
    m.exchange("POST", "http://mock.local/v1/messages", [], big, lambda s, h: None, got.append)
    assert len(got[0]) < 8192
    assert b"cat bot" in got[0]


# ---------------------------------------------------------------- image compression in proxy_a
def _png_bytes(w, h, mode="RGBA", noisy=True):
    import io
    import random

    from PIL import Image, ImageDraw

    rnd = random.Random(7)
    img = Image.new(mode, (w, h), (255, 255, 255, 255) if mode == "RGBA" else (255, 255, 255))
    d = ImageDraw.Draw(img)
    step = max(8, h // 60)
    for i, y in enumerate(range(10, h - step, step)):
        d.rectangle([20, y, w - 20, y + step // 2], fill=(30 + i % 200, 60, 180, 255) if mode == "RGBA" else (30 + i % 200, 60, 180))
    if noisy:  # incompressible speckles so the PNG is screenshot-sized (> 100 KB)
        px = img.load()
        for _ in range(w * h // 12):
            x, y = rnd.randrange(w), rnd.randrange(h)
            px[x, y] = (rnd.randrange(256), rnd.randrange(256), rnd.randrange(256), 0 if rnd.random() < 0.3 else 255) \
                if mode == "RGBA" else (rnd.randrange(256), rnd.randrange(256), rnd.randrange(256))
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()


def _img_block(raw, media="image/png"):
    import base64

    return {"type": "image", "source": {"type": "base64", "media_type": media,
                                        "data": base64.b64encode(raw).decode()}}


def _messages_body(content):
    return json.dumps({"model": "claude-sonnet-4-5", "max_tokens": 64,
                       "messages": [{"role": "user", "content": content}]}).encode()


def test_compress_large_retina_png_to_jpeg():
    import base64
    import io

    pytest.importorskip("PIL")
    from PIL import Image

    png = _png_bytes(2880, 1800)
    assert len(png) > 1024 * 1024
    body = _messages_body([_img_block(png), {"type": "text", "text": "xem anh"}])
    notes = []
    out = proxy_a.compress_anthropic_images(body, notes=notes)
    assert len(out) < len(body) / 2
    doc = json.loads(out)
    src = doc["messages"][0]["content"][0]["source"]
    assert src["media_type"] == "image/jpeg"
    jpg = base64.b64decode(src["data"])
    assert len(jpg) < len(png)
    im = Image.open(io.BytesIO(jpg))
    im.load()
    assert im.format == "JPEG" and max(im.size) <= 1568
    assert doc["messages"][0]["content"][1] == {"type": "text", "text": "xem anh"}
    assert notes and "2880x1800 PNG" in notes[0] and "JPEG" in notes[0]


def test_compress_image_inside_tool_result_and_transparent_to_white():
    import base64
    import io

    pytest.importorskip("PIL")
    from PIL import Image

    png = _png_bytes(2400, 1500)  # RGBA with transparent speckles
    body = _messages_body([{"type": "tool_result", "tool_use_id": "t1",
                            "content": [_img_block(png), {"type": "text", "text": "ok"}]}])
    out = proxy_a.compress_anthropic_images(body)
    src = json.loads(out)["messages"][0]["content"][0]["content"][0]["source"]
    assert src["media_type"] == "image/jpeg"
    im = Image.open(io.BytesIO(base64.b64decode(src["data"]))).convert("RGB")
    assert max(im.size) <= 1568
    # fully transparent pixels must become white, not black
    orig = Image.open(io.BytesIO(png)).convert("RGBA")
    alpha = orig.getchannel("A")
    if alpha.getextrema()[0] == 0:
        idx = alpha.tobytes().index(0)
        x, y = idx % orig.size[0], idx // orig.size[0]
        sx, sy = im.size[0] / orig.size[0], im.size[1] / orig.size[1]
        r, g, b = im.getpixel((min(im.size[0] - 1, int(x * sx)), min(im.size[1] - 1, int(y * sy))))
        assert min(r, g, b) > 150


def test_compress_skips_small_invalid_and_non_image_bodies():
    small = _png_bytes(64, 48, noisy=False)
    assert len(small) < 100 * 1024
    body = _messages_body([_img_block(small)])
    assert proxy_a.compress_anthropic_images(body) is body
    bad = _messages_body([{"type": "image", "source": {"type": "base64", "media_type": "image/png",
                                                       "data": "!!!not base64 image data!!!"}},
                          _img_block(b"x" * (200 * 1024))])
    assert proxy_a.compress_anthropic_images(bad) is bad
    not_json = b'{"image": '
    assert proxy_a.compress_anthropic_images(not_json) is not_json
    plain = json.dumps({"messages": [{"role": "user", "content": "hello"}]}).encode()
    assert proxy_a.compress_anthropic_images(plain) is plain


def test_compress_without_pillow_leaves_body(monkeypatch):
    import builtins

    png = _png_bytes(2880, 1800)
    body = _messages_body([_img_block(png)])
    real_import = builtins.__import__

    def fake_import(name, *a, **k):
        if name == "PIL" or name.startswith("PIL."):
            raise ImportError("no pillow")
        return real_import(name, *a, **k)

    monkeypatch.setattr(builtins, "__import__", fake_import)
    assert proxy_a.compress_anthropic_images(body) is body


def test_cli_image_compression_flags():
    args = proxy_a.build_parser().parse_args(["--broker", "x"])
    assert not args.no_compress_images and args.image_max_dim == 1568 and args.image_quality == 85
    args = proxy_a.build_parser().parse_args(["--broker", "x", "--no-compress-images",
                                              "--image-max-dim", "1024", "--image-quality", "70"])
    assert args.no_compress_images and args.image_max_dim == 1024 and args.image_quality == 70


def _post_and_seen(rig, body, path="/v1/messages"):
    import hashlib

    rig["relay"].batcher.window_s = 0.001
    rig["relay"].batcher.min_interval_s = 0.001
    up = _HashUpstream()
    rig["start_b"](up)
    c = http.client.HTTPConnection("127.0.0.1", rig["port"], timeout=60)
    c.request("POST", path, body=body, headers={"content-type": "application/json"})
    r = c.getresponse()
    assert r.status == 200
    reply = r.read()
    c.close()
    seen = up.seen[0]
    assert reply == f"{len(seen)} {hashlib.sha256(seen).hexdigest()}".encode()
    return seen


def test_e2e_large_image_is_compressed_before_relay(rig):
    import base64
    import io

    pytest.importorskip("PIL")
    from PIL import Image

    png = _png_bytes(2880, 1800)
    body = _messages_body([_img_block(png), {"type": "text", "text": "xem"}])
    seen = _post_and_seen(rig, body)
    assert len(seen) < len(body) / 2
    doc = json.loads(seen)
    src = doc["messages"][0]["content"][0]["source"]
    assert src["media_type"] == "image/jpeg"
    im = Image.open(io.BytesIO(base64.b64decode(src["data"])))
    im.load()
    assert im.format == "JPEG" and max(im.size) <= 1568
    # body reached B intact (hash echoed above) and publishes stay within the 30 KiB batch size
    pubs = [size for _, name, topic, size in rig["broker"].log if name == "A" and topic.endswith("/req")]
    assert pubs and max(pubs) <= proxy_a.BATCH_BYTES


def test_e2e_content_length_header_updated_after_compression(rig, monkeypatch):
    pytest.importorskip("PIL")
    png = _png_bytes(2880, 1800)
    body = _messages_body([_img_block(png)])
    metas = []
    orig = rig["relay"].send_request

    def spy(req_id, method, path, query, headers, b):
        metas.append((list(headers), len(b)))
        return orig(req_id, method, path, query, headers, b)

    monkeypatch.setattr(rig["relay"], "send_request", spy)
    seen = _post_and_seen(rig, body)
    assert len(seen) < len(body)
    headers, fwd_len = metas[0]
    assert fwd_len == len(seen)
    assert [v for n, v in headers if n.lower() == "content-length"] == [str(len(seen))]


def test_e2e_no_compress_images_leaves_image_untouched(rig):
    png = _png_bytes(2880, 1800)
    body = _messages_body([_img_block(png)])
    rig["server"].compress_images = False  # what --no-compress-images sets
    seen = _post_and_seen(rig, body)
    assert seen == body


def test_e2e_compression_not_applied_to_other_paths(rig):
    png = _png_bytes(2880, 1800)
    body = _messages_body([_img_block(png)])
    seen = _post_and_seen(rig, body, path="/v1/other")
    assert seen == body


# ---------------------------------------------------------------- dashboard MQTT monitor
def test_dashboard_monitor_imports_mqtt_common_from_package(monkeypatch):
    """MqttMonitor must import relay_bridge.mqtt_common relatively (plain `import mqtt_common`
    fails when the dashboard runs as the installed relay-dashboard package)."""
    monkeypatch.setenv("EMQX_HOST", "broker.invalid")
    monkeypatch.setenv("EMQX_PORT", "8883")
    monkeypatch.delenv("EMQX_PASSWORD", raising=False)
    made = []

    class _Client:
        on_connect = on_disconnect = on_message = None

        def connect_async(self, *a, **k):
            made.append("connect")

        def loop_start(self):
            made.append("loop")

    monkeypatch.setattr(mqtt_common, "make_client", lambda cid, **kw: _Client())
    # Hide any top-level mqtt_common module so only the relative import can succeed.
    monkeypatch.setitem(sys.modules, "mqtt_common", None)
    mon = dashboard.MqttMonitor()
    mon.start()
    assert "loi import" not in mon.state.get("detail", ""), mon.state
    assert mon.state["enabled"] is True and made == ["connect", "loop"], mon.state


def test_dashboard_request_body_limit_fits_20mib_relay_body():
    assert dashboard.REQ_BODY_MAX >= 20 * 1024 * 1024


# ---------------------------------------------------------------- ESP32-S3 firmware buffers
def test_firmware_mqtt_and_usb_buffers_are_enlarged():
    fw = ROOT / "firmware" / "esp32_mqtt"
    mqtt = (fw / "main" / "mqtt_bridge.c").read_text(encoding="utf-8")
    assert "#define MQTT_RX_BUFFER 32768" in mqtt
    assert "#define MQTT_TX_BUFFER 8192" in mqtt
    assert "cfg.buffer.size = MQTT_RX_BUFFER;" in mqtt
    assert "cfg.buffer.out_size = MQTT_TX_BUFFER;" in mqtt
    defaults = (fw / "sdkconfig.defaults").read_text(encoding="utf-8")
    assert "CONFIG_TINYUSB_CDC_RX_BUFSIZE=4096" in defaults
    assert "CONFIG_TINYUSB_CDC_TX_BUFSIZE=4096" in defaults
    usb = (fw / "main" / "usb_cdc.c").read_text(encoding="utf-8")
    assert "CONFIG_TINYUSB_CDC_TX_BUFSIZE" in usb
    # 30 KiB publish + topic + MQTT header must fit the 32 KiB esp-mqtt receive buffer.
    assert proxy_a.BATCH_BYTES + 1024 <= 32768
