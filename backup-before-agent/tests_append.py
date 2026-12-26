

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
