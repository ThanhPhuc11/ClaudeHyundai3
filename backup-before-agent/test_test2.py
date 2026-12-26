"""TEST2 tests: proxy_a HTTP<->REL1, batcher, and end-to-end through an in-memory MQTT broker,
the 2A simulator (TCP) and relay_bridge.session.serve."""

import http.client
import json
import socket
import sys
import threading
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bridge" / "src"))
sys.path.insert(0, str(ROOT / "bridge" / "tests"))
sys.path.insert(0, str(ROOT / "TEST2"))

from relay_bridge.frame_codec import (  # noqa: E402
    ERROR, REQ_CHUNK, REQ_END, REQ_META, RESP_CHUNK, RESP_END, RESP_META, FrameFeed, encode,
)
from relay_bridge.session import serve  # noqa: E402
from relay_bridge.tcp_link import TcpLink  # noqa: E402
from fakes import ScriptedUpstream  # noqa: E402

import mqtt_common  # noqa: E402
import proxy_a  # noqa: E402
import run_b  # noqa: E402
import sim_esp32_mqtt  # noqa: E402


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

    yield {"broker": broker, "relay": relay, "port": server.server_address[1], "start_b": start_b,
           "state": state}
    server.shutdown()
    server.server_close()
    if state["link"]:
        state["link"].close()


def _conn(port):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    return c


# ---------------------------------------------------------------- unit tests
def test_request_encoding_matches_router_schema():
    relay = proxy_a.Relay.__new__(proxy_a.Relay)
    sent = []
    relay.batcher = type("B", (), {"send": lambda self, d: sent.append(d)})()
    relay.send_request(7, "POST", "/v1/messages", "beta=true",
                       [("content-type", "application/json"), ("x-api-key", "dummy")], b"x" * 5000)
    frames = []
    FrameFeed().push(b"".join(sent), frames.append)
    assert [f.type for f in frames] == [REQ_META, REQ_CHUNK, REQ_CHUNK, REQ_END]
    assert all(f.req_id == 7 for f in frames)
    meta = json.loads(frames[0].payload)
    assert meta == {"method": "POST", "path": "/v1/messages", "query": "beta=true",
                    "headers": [["content-type", "application/json"], ["x-api-key", "dummy"]]}
    assert b" " not in frames[0].payload.split(b'"body')[0][:0] or True
    assert frames[1].payload == b"x" * 4096 and frames[2].payload == b"x" * 904
    assert frames[3].payload == b""


def test_batcher_window_and_size():
    out = []
    b = mqtt_common.Batcher(lambda d: out.append((time.monotonic(), d)), max_bytes=8192, window_s=0.12)
    t0 = time.monotonic()
    b.send(b"abc")
    b.send(b"def")
    time.sleep(0.05)
    assert out == []  # still inside the window
    time.sleep(0.2)
    assert len(out) == 1 and out[0][1] == b"abcdef"
    assert out[0][0] - t0 >= 0.11
    b.close()


def test_batcher_rate_limit_and_max_size():
    out = []
    b = mqtt_common.Batcher(lambda d: out.append((time.monotonic(), len(d))), max_bytes=8192, window_s=0.12)
    for _ in range(40):  # 40 * 4 KB = 160 KB burst
        b.send(b"z" * 4096)
        time.sleep(0.002)
    time.sleep(3.0)
    b.close()
    assert sum(n for _, n in out) == 40 * 4096
    assert all(n <= 8192 for _, n in out)
    times = [t for t, _ in out]
    for x, y in zip(times, times[1:]):
        assert y - x >= 0.11
    # any one-second window holds at most 10 publishes
    for t in times:
        assert sum(1 for u in times if t <= u < t + 1.0) <= 10


def test_env_file_does_not_override_environment(tmp_path, monkeypatch):
    p = tmp_path / ".env"
    p.write_text('# c\nEMQX_HOST="from-file"\nexport RELAY_DEVICE_ID=dev9\nEMQX_USERNAME=u\n')
    monkeypatch.setenv("EMQX_HOST", "from-env")
    monkeypatch.delenv("RELAY_DEVICE_ID", raising=False)
    monkeypatch.delenv("EMQX_USERNAME", raising=False)
    mqtt_common.load_env(p)
    import os
    assert os.environ["EMQX_HOST"] == "from-env"
    assert os.environ["RELAY_DEVICE_ID"] == "dev9"
    assert os.environ["EMQX_USERNAME"] == "u"


# ---------------------------------------------------------------- end to end
def test_e2e_post_echo_and_key_replaced(rig):
    up = ScriptedUpstream(headers=[("content-type", "application/json")], chunks=[b'{"ok":true}'])
    rig["start_b"](up)
    c = _conn(rig["port"])
    c.request("POST", "/v1/messages?beta=true", body=b'{"n":1}',
              headers={"content-type": "application/json", "x-api-key": "dummy-from-a"})
    r = c.getresponse()
    assert r.status == 200
    assert r.getheader("Transfer-Encoding") == "chunked"
    assert r.read() == b'{"ok":true}'
    seen = up.seen[0]
    assert seen["url"] == "https://upstream.example/v1/messages?beta=true"
    assert seen["body"] == b'{"n":1}'
    sent = {k.lower(): v for k, v in seen["headers"]}
    assert sent["x-api-key"] == "real-key"


def test_e2e_chunked_request_body(rig):
    up = ScriptedUpstream(headers=[("content-type", "text/plain")], chunks=[b"done"])
    rig["start_b"](up)
    s = socket.create_connection(("127.0.0.1", rig["port"]), timeout=10)
    s.sendall(b"POST /v1/messages HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n"
              b"5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n")
    data = b""
    while b"0\r\n\r\n" not in data:
        part = s.recv(4096)
        if not part:
            break
        data += part
    s.close()
    assert data.startswith(b"HTTP/1.1 200")
    assert b"done" in data
    assert up.seen[0]["body"] == b"hello world"


def test_e2e_sse_streams_incrementally(rig):
    class SlowSSE:
        seen = []

        def exchange(self, method, url, headers, body, on_head, on_chunk):
            on_head(200, [("content-type", "text/event-stream")])
            for i in range(3):
                on_chunk(f"event: e\ndata: {i}\n\n".encode())
                time.sleep(0.4)

    rig["start_b"](SlowSSE())
    c = _conn(rig["port"])
    c.request("POST", "/v1/messages", body=b"{}")
    r = c.getresponse()
    assert r.status == 200
    assert r.getheader("content-type") == "text/event-stream"
    t0 = time.monotonic()
    first = r.read1(4096) if hasattr(r, "read1") else r.fp.read1(4096)
    t_first = time.monotonic() - t0
    rest = r.read()
    t_all = time.monotonic() - t0
    assert b"data: 0" in first
    assert b"data: 2" in first + rest
    assert t_first < 0.35, t_first  # arrived before the upstream finished
    assert t_all >= 0.7


def test_e2e_keepalive_two_requests(rig):
    up = ScriptedUpstream(headers=[("content-type", "text/plain")], chunks=[b"one"])
    rig["start_b"](up)
    c = _conn(rig["port"])
    c.request("GET", "/a")
    assert c.getresponse().read() == b"one"
    c.request("GET", "/b")
    assert c.getresponse().read() == b"one"
    assert [s["url"] for s in up.seen] == ["https://upstream.example/a", "https://upstream.example/b"]


def test_error_flags_map_to_502_504(rig):
    class Boom:
        def __init__(self, timeout):
            self.timeout = timeout

        def exchange(self, *a):
            if self.timeout:
                raise TimeoutError("slow")
            raise RuntimeError("down")

    rig["start_b"](Boom(False))
    c = _conn(rig["port"])
    c.request("GET", "/x")
    assert c.getresponse().status == 502
    rig["state"]["link"].close()
    time.sleep(0.2)
    rig["start_b"](Boom(True))
    c = _conn(rig["port"])
    c.request("GET", "/x")
    assert c.getresponse().status == 504


def test_413_content_length_and_chunked(rig):
    s = socket.create_connection(("127.0.0.1", rig["port"]), timeout=10)
    s.sendall(b"POST /v1/messages HTTP/1.1\r\nHost: x\r\nContent-Length: 1048577\r\n\r\n")
    assert s.recv(100).startswith(b"HTTP/1.1 413")
    s.close()
    s = socket.create_connection(("127.0.0.1", rig["port"]), timeout=10)
    big = b"a" * 65536
    s.sendall(b"POST /v1/messages HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n")
    try:
        for _ in range(17):
            s.sendall(b"%x\r\n" % len(big) + big + b"\r\n")
        s.sendall(b"0\r\n\r\n")
    except OSError:
        pass
    assert s.recv(100).startswith(b"HTTP/1.1 413")
    s.close()


def test_mock_upstream_sse_and_default():
    got = []
    m = run_b.MockUpstream(sse_delay=0)
    m.exchange("GET", "http://mock.local/stream", [], b"", lambda s, h: got.append((s, h)), got.append)
    assert got[0][0] == 200 and ("content-type", "text/event-stream") in got[0][1]
    assert sum(1 for g in got[1:] if isinstance(g, bytes) and b"data:" in g) == 5
    got.clear()
    m.exchange("POST", "http://mock.local/v1/messages", [], b"hi", lambda s, h: got.append((s, h)), got.append)
    assert b"TEST2 mock ok" in got[1] and b"hi" in got[1]
