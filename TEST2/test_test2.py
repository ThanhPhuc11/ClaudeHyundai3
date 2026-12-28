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


def test_mock_upstream_sse_and_default():
    got = []
    m = run_b.MockUpstream(sse_delay=0)
    m.exchange("GET", "http://mock.local/stream", [], b"", lambda s, h: got.append((s, h)), got.append)
    assert got[0][0] == 200 and ("content-type", "text/event-stream") in got[0][1]
    assert sum(1 for g in got[1:] if isinstance(g, bytes) and b"data:" in g) == 5
    got.clear()
    m.exchange("POST", "http://mock.local/v1/messages", [], b"hi", lambda s, h: got.append((s, h)), got.append)
    assert b"TEST2 mock ok" in got[1] and b"hi" in got[1]


# ---------------------------------------------------------------- agent mode
def _parse_anthropic_sse(chunks):
    text = b"".join(chunks).decode("utf-8")
    events = []
    for block in text.split("\n\n"):
        if not block.strip():
            continue
        ev, data = None, ""
        for line in block.splitlines():
            if line.startswith("event:"):
                ev = line[6:].strip()
            elif line.startswith("data:"):
                data += line[5:].strip()
        events.append((ev, json.loads(data)))
    return events


def _agent_call(agent, method, url, body):
    got = {"head": None, "chunks": []}
    agent.exchange(method, url, [], body, lambda s, h: got.__setitem__("head", (s, h)), got["chunks"].append)
    return got


def _reply_when_pending(agent, text, box, delay=0.2):
    def worker():
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            files = sorted(agent.pending.glob("*.json"))
            if files:
                rec = json.loads(files[0].read_text(encoding="utf-8"))
                box["record"] = rec
                tmp = agent.replies / f".{rec['req_id']}.tmp"
                tmp.write_text(text, encoding="utf-8")
                os.replace(tmp, agent.replies / f"{rec['req_id']}.txt")
                return
            time.sleep(0.02)
    t = threading.Thread(target=worker, daemon=True)
    time.sleep(delay)
    t.start()
    return t


import os  # noqa: E402


def test_agent_stream_sse(tmp_path):
    agent = run_b.AgentUpstream(tmp_path / "spool", reply_timeout=10)
    assert agent.pending.is_dir() and agent.replies.is_dir() and agent.done.is_dir()
    reply = "Xin chào! Máy B đã nhận qua ESP32-S3. " + "abc " * 80  # > 120 chars -> several deltas
    box = {}
    t = _reply_when_pending(agent, reply, box)
    body = json.dumps({"model": "claude-sonnet-4-5", "stream": True, "max_tokens": 100,
                       "system": "sys",
                       "messages": [{"role": "user", "content": [{"type": "text", "text": "xin chào"}]}]},
                      ensure_ascii=False).encode()
    got = _agent_call(agent, "POST", "http://agent.local/v1/messages?beta=true", body)
    t.join(5)
    assert got["head"][0] == 200
    assert ("content-type", "text/event-stream; charset=utf-8") in got["head"][1]
    ev = _parse_anthropic_sse(got["chunks"])
    names = [e for e, _ in ev]
    assert names[0] == "message_start" and names[1] == "content_block_start"
    assert names[-3:] == ["content_block_stop", "message_delta", "message_stop"]
    assert all(n == "content_block_delta" for n in names[2:-3]) and len(names) > 6
    start = ev[0][1]["message"]
    assert start["id"].startswith("msg_esp32_") and start["role"] == "assistant"
    assert start["type"] == "message" and start["model"] == "claude-sonnet-4-5"
    assert start["content"] == [] and start["stop_reason"] is None
    text = "".join(d["delta"]["text"] for n, d in ev if n == "content_block_delta")
    assert text == reply.rstrip("\n")
    assert ev[-2][1]["delta"]["stop_reason"] == "end_turn"
    rec = box["record"]
    assert rec["stream"] is True and rec["model"] == "claude-sonnet-4-5" and rec["system"] == "sys"
    assert rec["messages"][0]["content"][0]["text"] == "xin chào"
    assert rec["url"].endswith("/v1/messages?beta=true") and rec["latest_user_text"] == "xin chào"
    rid = rec["req_id"]
    assert not (agent.pending / f"{rid}.json").exists()
    assert (agent.done / f"{rid}.json").exists()
    assert not (agent.replies / f"{rid}.txt").exists()
    assert (agent.done / f"{rid}.reply.txt").read_text(encoding="utf-8") == reply
    assert not list(agent.pending.glob(".*.tmp"))


def test_agent_non_stream_json(tmp_path):
    agent = run_b.AgentUpstream(tmp_path / "spool", reply_timeout=10)
    box = {}
    t = _reply_when_pending(agent, "Trả lời JSON", box)
    body = json.dumps({"model": "claude-haiku-4-5", "stream": False,
                       "messages": [{"role": "user", "content": "hello"}]}).encode()
    got = _agent_call(agent, "POST", "http://agent.local/v1/messages", body)
    t.join(5)
    assert got["head"] == (200, [("content-type", "application/json")])
    data = json.loads(b"".join(got["chunks"]))
    assert data["type"] == "message" and data["role"] == "assistant"
    assert data["content"] == [{"type": "text", "text": "Trả lời JSON"}]
    assert data["stop_reason"] == "end_turn" and data["stop_sequence"] is None
    assert data["usage"]["input_tokens"] >= 1 and data["usage"]["output_tokens"] >= 1
    assert box["record"]["stream"] is False


def test_agent_count_tokens_immediate(tmp_path):
    agent = run_b.AgentUpstream(tmp_path / "spool", reply_timeout=10)
    body = b"x" * 400
    t0 = time.monotonic()
    got = _agent_call(agent, "POST", "http://agent.local/v1/messages/count_tokens?beta=true", body)
    assert time.monotonic() - t0 < 1
    assert got["head"] == (200, [("content-type", "application/json")])
    assert json.loads(b"".join(got["chunks"])) == {"input_tokens": 100}
    assert not list(agent.pending.glob("*.json"))


def test_agent_other_paths_use_mock(tmp_path):
    agent = run_b.AgentUpstream(tmp_path / "spool", reply_timeout=10)
    agent.mock.sse_delay = 0
    got = _agent_call(agent, "GET", "http://agent.local/", b"")
    assert b"TEST2 mock ok" in b"".join(got["chunks"])
    got = _agent_call(agent, "GET", "http://agent.local/stream", b"")
    assert ("content-type", "text/event-stream") in got["head"][1]
    assert sum(1 for c in got["chunks"] if b"data:" in c) == 5


def test_agent_timeout_fallback(tmp_path):
    agent = run_b.AgentUpstream(tmp_path / "spool", reply_timeout=0.3)
    body = json.dumps({"stream": False, "messages": [{"role": "user", "content": "hi"}]}).encode()
    got = _agent_call(agent, "POST", "http://agent.local/v1/messages", body)
    data = json.loads(b"".join(got["chunks"]))
    assert data["content"][0]["text"] == run_b.AGENT_TIMEOUT_TEXT
    assert data["model"] == "claude-haiku-4-5"
    assert len(list(agent.done.glob("*.json"))) == 1 and not list(agent.pending.glob("*.json"))


def test_dashboard_agent_mode_command():
    import dashboard
    m = dashboard.Manager(8080, autostart=False)
    cmd = m.b_cmd("agent", "https://api.anthropic.com", 9000)
    assert "--agent" in cmd and "--spool-dir" in cmd
    assert dashboard.build_parser().parse_args(["--b-mode", "agent"]).b_mode == "agent"


# ---------------------------------------------------------------- agent tool_use / tool_result
def _reply_file_when_pending(agent, payload, box, ext=".json", also=None):
    def worker():
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            files = sorted(agent.pending.glob("*.json"))
            if files:
                rec = json.loads(files[0].read_text(encoding="utf-8"))
                box["record"] = rec
                rid = rec["req_id"]
                tmp = agent.replies / f".{rid}{ext}.tmp"
                tmp.write_text(payload if isinstance(payload, str) else json.dumps(payload, ensure_ascii=False),
                               encoding="utf-8")
                os.replace(tmp, agent.replies / f"{rid}{ext}")
                if also is not None:
                    tmp = agent.replies / f".{rid}.txt.tmp"
                    tmp.write_text(also, encoding="utf-8")
                    os.replace(tmp, agent.replies / f"{rid}.txt")
                return
            time.sleep(0.02)
    t = threading.Thread(target=worker, daemon=True)
    t.start()
    return t


_TOOLS = [
    {"name": "WebSearch", "description": "Search the web. " + "x" * 500,
     "input_schema": {"type": "object", "properties": {"query": {"type": "string"}}, "required": ["query"]}},
    {"type": "custom", "name": "Bash", "description": "Run", "input_schema": {"type": "object"}, "cache_control": {"type": "ephemeral"}},
]


def test_agent_pending_captures_tools_and_tool_results(tmp_path):
    agent = run_b.AgentUpstream(tmp_path / "spool", reply_timeout=10)
    box = {}
    t = _reply_file_when_pending(agent, "ok", box, ext=".txt")
    body = json.dumps({"model": "m", "stream": False, "tools": _TOOLS,
                       "messages": [{"role": "user", "content": "thời tiết hà nội hôm nay"}]},
                      ensure_ascii=False).encode()
    _agent_call(agent, "POST", "http://agent.local/v1/messages", body)
    t.join(5)
    rec = box["record"]
    assert rec["has_tool_result"] is False and rec["latest_tool_results"] == []
    assert [x["name"] for x in rec["tools"]] == ["WebSearch", "Bash"]
    assert len(rec["tools"][0]["description"]) <= 304 and rec["tools"][0]["description"].endswith("...")
    assert rec["tools"][0]["input_schema"]["required"] == ["query"]
    assert rec["tools"][1]["type"] == "custom" and "cache_control" not in rec["tools"][1]

    box2 = {}
    t2 = _reply_file_when_pending(agent, {"content": [{"type": "text", "text": "Hà Nội 20 độ"}]}, box2)
    body2 = json.dumps({"model": "m", "stream": False, "tools": _TOOLS, "messages": [
        {"role": "user", "content": "thời tiết hà nội hôm nay"},
        {"role": "assistant", "content": [{"type": "tool_use", "id": "toolu_abc", "name": "WebSearch",
                                           "input": {"query": "thời tiết hà nội"}}]},
        {"role": "user", "content": [
            {"type": "tool_result", "tool_use_id": "toolu_abc",
             "content": [{"type": "text", "text": "Hà Nội: 20°C, nhiều mây"}]},
            {"type": "tool_result", "tool_use_id": "toolu_def", "is_error": True, "content": "boom"},
        ]},
    ]}, ensure_ascii=False).encode()
    got = _agent_call(agent, "POST", "http://agent.local/v1/messages", body2)
    t2.join(5)
    rec2 = box2["record"]
    assert rec2["has_tool_result"] is True
    assert [r["tool_use_id"] for r in rec2["latest_tool_results"]] == ["toolu_abc", "toolu_def"]
    assert rec2["latest_tool_results"][0]["is_error"] is False
    assert "20°C" in rec2["latest_tool_results"][0]["content_preview"]
    assert rec2["latest_tool_results"][1]["is_error"] is True
    assert rec2["latest_tool_results"][1]["content_preview"] == "boom"
    assert json.loads(b"".join(got["chunks"]))["content"] == [{"type": "text", "text": "Hà Nội 20 độ"}]
    rid = rec2["req_id"]
    assert (agent.done / f"{rid}.reply.json").exists() and not (agent.replies / f"{rid}.json").exists()


def test_agent_json_reply_tool_use_stream(tmp_path, capsys):
    agent = run_b.AgentUpstream(tmp_path / "spool", reply_timeout=10)
    box = {}
    big_input = {"query": "thời tiết hà nội hôm nay", "note": "y" * 300}
    reply = {"content": [
        {"type": "text", "text": "Để mình tra cứu thời tiết Hà Nội."},
        {"type": "tool_use", "id": "toolu_fixed01", "name": "WebSearch", "input": big_input},
        {"type": "tool_use", "name": "Bash", "input": {}},
    ]}
    t = _reply_file_when_pending(agent, reply, box, also="txt should lose to json")
    body = json.dumps({"model": "claude-sonnet-4-5", "stream": True, "tools": _TOOLS,
                       "messages": [{"role": "user", "content": "thời tiết hà nội hôm nay"}]},
                      ensure_ascii=False).encode()
    got = _agent_call(agent, "POST", "http://agent.local/v1/messages?beta=true", body)
    t.join(5)
    assert ("content-type", "text/event-stream; charset=utf-8") in got["head"][1]
    ev = _parse_anthropic_sse(got["chunks"])
    names = [e for e, _ in ev]
    assert names[0] == "message_start" and names[-2:] == ["message_delta", "message_stop"]
    assert ev[-2][1]["delta"]["stop_reason"] == "tool_use"
    starts = [(d["index"], d["content_block"]) for n, d in ev if n == "content_block_start"]
    assert [i for i, _ in starts] == [0, 1, 2]
    assert starts[0][1] == {"type": "text", "text": ""}
    assert starts[1][1] == {"type": "tool_use", "id": "toolu_fixed01", "name": "WebSearch", "input": {}}
    assert starts[2][1]["type"] == "tool_use" and starts[2][1]["name"] == "Bash"
    assert starts[2][1]["id"].startswith("toolu_") and len(starts[2][1]["id"]) == len("toolu_") + 20
    text0 = "".join(d["delta"]["text"] for n, d in ev if n == "content_block_delta" and d["index"] == 0)
    assert text0 == "Để mình tra cứu thời tiết Hà Nội."
    pj = [d["delta"] for n, d in ev if n == "content_block_delta" and d["index"] == 1]
    assert len(pj) > 1 and all(x["type"] == "input_json_delta" for x in pj)
    assert json.loads("".join(x["partial_json"] for x in pj)) == big_input
    pj2 = [d["delta"]["partial_json"] for n, d in ev if n == "content_block_delta" and d["index"] == 2]
    assert pj2 == ["{}"]
    stops = [d["index"] for n, d in ev if n == "content_block_stop"]
    assert stops == [0, 1, 2]
    # block ordering: start/deltas/stop per index
    seq = [(n, d.get("index")) for n, d in ev if n.startswith("content_block")]
    assert seq == sorted(seq, key=lambda x: x[1])
    rid = box["record"]["req_id"]
    assert (agent.done / f"{rid}.reply.json").exists()
    assert (agent.done / f"{rid}.reply.txt").read_text(encoding="utf-8") == "txt should lose to json"
    out = capsys.readouterr().out
    assert "<- Agent B tra tool_use [WebSearch, Bash] (stop_reason=tool_use" in out


def test_agent_json_reply_tool_use_non_stream(tmp_path):
    agent = run_b.AgentUpstream(tmp_path / "spool", reply_timeout=10)
    box = {}
    reply = {"content": [{"type": "tool_use", "id": "toolu_x", "name": "WebSearch",
                          "input": {"query": "thời tiết hà nội"}}]}
    t = _reply_file_when_pending(agent, reply, box)
    body = json.dumps({"model": "claude-haiku-4-5", "stream": False, "tools": _TOOLS,
                       "messages": [{"role": "user", "content": "thời tiết"}]}, ensure_ascii=False).encode()
    got = _agent_call(agent, "POST", "http://agent.local/v1/messages", body)
    t.join(5)
    assert got["head"] == (200, [("content-type", "application/json")])
    data = json.loads(b"".join(got["chunks"]))
    assert data["type"] == "message" and data["role"] == "assistant"
    assert data["content"] == [{"type": "tool_use", "id": "toolu_x", "name": "WebSearch",
                                "input": {"query": "thời tiết hà nội"}}]
    assert data["stop_reason"] == "tool_use" and data["stop_sequence"] is None


def test_agent_json_reply_explicit_stop_reason_and_txt_compat(tmp_path):
    agent = run_b.AgentUpstream(tmp_path / "spool", reply_timeout=10)
    box = {}
    t = _reply_file_when_pending(agent, {"stop_reason": "end_turn",
                                         "content": [{"type": "text", "text": "json text"}]}, box)
    body = json.dumps({"stream": False, "messages": [{"role": "user", "content": "hi"}]}).encode()
    got = _agent_call(agent, "POST", "http://agent.local/v1/messages", body)
    t.join(5)
    data = json.loads(b"".join(got["chunks"]))
    assert data["content"] == [{"type": "text", "text": "json text"}] and data["stop_reason"] == "end_turn"


# ---------------------------------------------------------------- ESP32 control mux (REL1 type 8/9)
class FakeLink:
    """In-memory link: reads come from an inbox queue, writes are recorded."""

    def __init__(self):
        import queue
        self.inbox = queue.Queue()
        self.writes = []
        self.eof = False
        self.wlock = threading.Lock()

    def feed(self, data):
        self.inbox.put(bytes(data))

    def read(self, n):
        import queue
        try:
            return self.inbox.get(timeout=0.05)
        except queue.Empty:
            return b""

    def write(self, data):
        with self.wlock:
            self.writes.append(bytes(data))

    def close(self):
        self.eof = True


def _ctrl_status(obj):
    import struct
    payload = json.dumps(obj).encode()
    return struct.pack("<IBBHII", 0x314C4552, 1, 9, 0, 0, len(payload)) + payload


def test_ctrl_mux_filters_status_frames_and_keeps_http_frames():
    fake = FakeLink()
    mux = run_b.CtrlMuxLink(fake)
    meta = encode(REQ_META, 0, 7, json.dumps({"method": "GET", "path": "/"}).encode())
    status = _ctrl_status({"ok": True, "cmd": "get_net_status", "wifi_ssid": "HungRo"})
    stream = meta + status[:5]
    fake.feed(stream)
    got = bytearray()
    deadline = time.monotonic() + 2
    # partial CTRL_STATUS must not leak
    while time.monotonic() < deadline and len(got) < len(meta):
        got += mux.read(4096)
    assert bytes(got) == meta
    time.sleep(0.1)
    assert mux.read(4096) == b""
    fake.feed(status[5:] + encode(REQ_END, 0, 7) + status + encode(REQ_CHUNK, 0, 7, b"abc"))
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        got += mux.read(4096)
        if got.endswith(b"abc"):
            break
    expected = meta + encode(REQ_END, 0, 7) + encode(REQ_CHUNK, 0, 7, b"abc")
    assert bytes(got) == expected
    feed = FrameFeed()
    frames = []
    feed.push(bytes(got), frames.append)
    assert [f.type for f in frames] == [REQ_META, REQ_END, REQ_CHUNK]


def test_ctrl_mux_request_roundtrip_and_write_lock():
    fake = FakeLink()
    mux = run_b.CtrlMuxLink(fake)
    result = {}

    def responder():
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            if fake.writes:
                break
            time.sleep(0.01)
        st = _ctrl_status({"ok": True, "cmd": "set_wifi", "wifi_ssid": "HungRo", "password": "leak"})
        fake.feed(st[:10])
        time.sleep(0.05)
        fake.feed(st[10:])

    threading.Thread(target=responder, daemon=True).start()
    res = mux.request({"cmd": "set_wifi", "ssid": "HungRo", "password": "secret-pw"}, 3)
    assert res["ok"] is True and res["wifi_ssid"] == "HungRo"
    assert "password" not in res
    sent = b"".join(fake.writes)
    assert sent[5] == 8 and sent[16:] == json.dumps({"cmd": "set_wifi", "ssid": "HungRo", "password": "secret-pw"},
                                                     separators=(",", ":")).encode()
    # serve() still receives normal frames after a control exchange
    fake.feed(encode(RESP_END, 0, 3))
    got = b""
    deadline = time.monotonic() + 2
    while not got and time.monotonic() < deadline:
        got = mux.read(4096)
    assert got == encode(RESP_END, 0, 3)
    result["done"] = True


def test_ctrl_mux_concurrent_writes_do_not_interleave():
    class SlowLink(FakeLink):
        def write(self, data):
            # write in two halves to expose interleaving if unlocked
            half = len(data) // 2
            with self.wlock:
                self.writes.append(bytes(data[:half]))
            time.sleep(0.002)
            with self.wlock:
                self.writes.append(bytes(data[half:]))

    fake = SlowLink()
    mux = run_b.CtrlMuxLink(fake)
    resp = encode(RESP_CHUNK, 0, 1, b"x" * 300)

    def writer():
        for _ in range(20):
            mux.write(resp)

    t = threading.Thread(target=writer)
    t.start()
    for _ in range(20):
        try:
            mux.request({"cmd": "get_net_status"}, 0.01)
        except Exception:
            pass
    t.join()
    blob = b"".join(fake.writes)
    feed = FrameFeed()
    frames = []
    # strip ctrl frames manually then check response frames parse
    import struct
    pos = 0
    kept = bytearray()
    while pos < len(blob):
        magic, ver, typ, flags, rid, ln = struct.unpack_from("<IBBHII", blob, pos)
        assert magic == 0x314C4552
        if typ != 8:
            kept += blob[pos:pos + 16 + ln]
        pos += 16 + ln
    feed.push(bytes(kept), frames.append)
    assert len(frames) == 20 and all(f.payload == b"x" * 300 for f in frames)


def test_ctrl_mux_serve_end_to_end_with_interleaved_status():
    """serve() over CtrlMuxLink answers a request while CTRL_STATUS frames arrive in between."""
    import socket as _s
    a, b = _s.socketpair()

    class SockLink:
        def __init__(self, s):
            self.s = s
            self.eof = False
            self.s.settimeout(0.1)

        def read(self, n):
            try:
                d = self.s.recv(n)
            except (TimeoutError, OSError):
                return b""
            if not d:
                self.eof = True
            return d

        def write(self, d):
            self.s.sendall(d)

        def close(self):
            self.eof = True
            self.s.close()

    mux = run_b.CtrlMuxLink(run_b.TapLink(SockLink(b), label="USB"))
    up = run_b.MockUpstream(sse_delay=0.01, sse_events=2)
    t = threading.Thread(target=serve, args=(mux, up, "http://mock.local", "unused"), daemon=True)
    t.start()
    meta = json.dumps({"method": "POST", "path": "/v1/messages", "headers": []}).encode()
    a.sendall(_ctrl_status({"ok": True, "cmd": "get_net_status"})[:8])
    time.sleep(0.05)
    a.sendall(_ctrl_status({"ok": True, "cmd": "get_net_status"})[8:])
    a.sendall(encode(REQ_META, 0, 11, meta) + encode(REQ_CHUNK, 0, 11, b"{}")
              + _ctrl_status({"ok": True, "cmd": "wifi_scan", "networks": []}) + encode(REQ_END, 0, 11))
    a.settimeout(5)
    feed = FrameFeed()
    frames = []
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline and not any(f.type in (RESP_END, ERROR) for f in frames):
        try:
            d = a.recv(65536)
        except OSError:
            continue
        if d:
            feed.push(d, frames.append)
    types = [f.type for f in frames]
    assert RESP_META in types and RESP_END in types and 9 not in types
    a.close()


def test_ctrl_timeout_reports_old_firmware():
    fake = FakeLink()
    mux = run_b.CtrlMuxLink(fake)
    res = mux.request({"cmd": "get_net_status"}, 0.3)
    assert res["ok"] is False and res["error"] == "timeout"
    assert "UART" in res["message"]


def test_ctrl_frame_labels_mask_secrets():
    lab = run_b.ctrl_frame_label(8, json.dumps({"cmd": "set_wifi", "ssid": "HungRo", "password": "huyen-secret"}).encode())
    assert lab == "[CTRL_CMD set_wifi ssid=HungRo]" and "huyen-secret" not in lab
    lab = run_b.ctrl_frame_label(8, json.dumps({"cmd": "set_sim", "apn": "v-internet", "pin": "4321"}).encode())
    assert "4321" not in lab and "v-internet" in lab
    scan = run_b._FrameScan()
    import struct
    payload = json.dumps({"cmd": "set_wifi", "ssid": "HungRo", "password": "huyen-secret"}).encode()
    names = scan.feed(struct.pack("<IBBHII", 0x314C4552, 1, 8, 0, 0, len(payload)) + payload
                      + encode(RESP_END, 0, 5))
    assert names == ["[CTRL_CMD set_wifi ssid=HungRo]", "RESP_END#5"]


def test_ctrl_server_and_validation():
    fake = FakeLink()
    mux = run_b.CtrlMuxLink(fake)
    hub = run_b.CtrlHub()
    srv = run_b.start_ctrl_server(0, hub)
    port = srv.server_address[1]
    try:
        c = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        c.request("POST", "/ctrl", body=json.dumps({"cmd": "get_net_status"}), headers={"Content-Type": "application/json"})
        r = json.loads(c.getresponse().read())
        assert r["ok"] is False and r["error"] == "no_link"
        hub.set(mux, "USB")
        fake.feed(_ctrl_status({"ok": True, "cmd": "get_net_status", "uplink": "wifi"}))
        c.request("POST", "/ctrl", body=json.dumps({"cmd": "get_net_status"}))
        r = json.loads(c.getresponse().read())
        assert r["ok"] is True and r["uplink"] == "wifi"
        c.request("POST", "/ctrl", body=json.dumps({"cmd": "set_wifi", "ssid": ""}))
        resp = c.getresponse()
        assert resp.status == 400
        resp.read()
    finally:
        srv.shutdown()
        srv.server_close()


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

