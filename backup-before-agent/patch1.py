#!/usr/bin/env python3
"""Patch TEST2/run_b.py, TEST2/dashboard.py, TEST2/test_test2.py to add --agent mode."""
from pathlib import Path

T = Path.home() / "Desktop/AI/ClaudeHyundai3/TEST2"

def sub(text, old, new, count=1):
    n = text.count(old)
    if n != count:
        raise SystemExit(f"expected {count} occurrence(s), found {n}: {old[:80]!r}")
    return text.replace(old, new)

# ------------------------------------------------------------------ run_b.py
p = T / "run_b.py"
s = p.read_text(encoding="utf-8")
if "class AgentUpstream" in s:
    raise SystemExit("already patched run_b")

s = sub(s, "import argparse\nimport os\n", "import argparse\nimport json\nimport os\n")
s = sub(s, "import sys\nimport time\n", "import sys\nimport time\nimport uuid\n")
s = sub(s, "    RELAY_API_KEY=... .venv/bin/python TEST2/run_b.py --base-url https://api.anthropic.com\n",
        "    RELAY_API_KEY=... .venv/bin/python TEST2/run_b.py --base-url https://api.anthropic.com\n"
        "    .venv/bin/python TEST2/run_b.py --agent               # file-spool responder (TEST2/spool)\n")

AGENT = r'''

DEFAULT_SPOOL = Path(__file__).resolve().parent / "spool"
AGENT_TIMEOUT_TEXT = "[Máy B timeout chờ phản hồi từ agent]"


def _content_text(content):
    """Flatten an Anthropic message content (str or list of blocks) to plain text."""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts = []
        for block in content:
            if isinstance(block, str):
                parts.append(block)
            elif isinstance(block, dict):
                if isinstance(block.get("text"), str):
                    parts.append(block["text"])
                elif block.get("type") == "tool_result":
                    parts.append(_content_text(block.get("content")))
        return "\n".join(p for p in parts if p)
    return ""


def latest_user_text(messages):
    if not isinstance(messages, list):
        return ""
    for msg in reversed(messages):
        if isinstance(msg, dict) and msg.get("role") == "user":
            return _content_text(msg.get("content"))
    return ""


def _preview(text, limit=120):
    text = " ".join((text or "").split())
    return text if len(text) <= limit else text[:limit] + "..."


def _sse(event, data):
    return f"event: {event}\ndata: {json.dumps(data, ensure_ascii=False, separators=(',', ':'))}\n\n".encode("utf-8")


class AgentUpstream:
    """File-spool responder for Claude Code.

    POST /v1/messages  -> write spool/pending/<req_id>.json, wait for spool/replies/<req_id>.txt,
                          answer with a spec-compliant Anthropic Messages response (SSE or JSON).
    POST /v1/messages/count_tokens -> answered immediately.
    Anything else -> MockUpstream (dashboard quick tests keep working).
    """

    def __init__(self, spool_dir=None, reply_timeout=180.0, poll_interval=0.1, chunk_chars=120):
        self.spool = Path(spool_dir) if spool_dir else DEFAULT_SPOOL
        self.pending = self.spool / "pending"
        self.replies = self.spool / "replies"
        self.done = self.spool / "done"
        for d in (self.pending, self.replies, self.done):
            d.mkdir(parents=True, exist_ok=True)
        self.reply_timeout = reply_timeout
        self.poll_interval = poll_interval
        self.chunk_chars = chunk_chars
        self.mock = MockUpstream()
        print(f"[agent-b] spool: {self.spool} (pending/, replies/, done/)", flush=True)

    # -- helpers --
    @staticmethod
    def _json_head(on_head):
        on_head(200, [("content-type", "application/json")])

    def _write_pending(self, req_id, record):
        target = self.pending / f"{req_id}.json"
        tmp = self.pending / f".{req_id}.json.tmp"
        tmp.write_text(json.dumps(record, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, target)
        return target

    def _read_reply(self, path):
        """Read the reply once its size is stable (writer finished), or None."""
        try:
            size1 = path.stat().st_size
        except OSError:
            return None
        time.sleep(0.02)
        try:
            size2 = path.stat().st_size
            if size1 != size2:
                return None
            return path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            return None

    def _wait_reply(self, req_id):
        path = self.replies / f"{req_id}.txt"
        deadline = time.monotonic() + self.reply_timeout
        while True:
            if path.exists():
                text = self._read_reply(path)
                if text is not None:
                    return text, False
            if time.monotonic() >= deadline:
                return AGENT_TIMEOUT_TEXT, True
            time.sleep(self.poll_interval)

    def _archive(self, req_id):
        src = self.pending / f"{req_id}.json"
        try:
            if src.exists():
                os.replace(src, self.done / f"{req_id}.json")
        except OSError as exc:
            print(f"[agent-b] khong luu tru duoc pending {req_id}: {exc}", flush=True)
        rep = self.replies / f"{req_id}.txt"
        try:
            if rep.exists():
                os.replace(rep, self.done / f"{req_id}.reply.txt")
        except OSError:
            try:
                rep.unlink()
            except OSError:
                pass

    # -- exchange --
    def exchange(self, method, url, headers, body, on_head, on_chunk):
        from urllib.parse import urlsplit

        path = urlsplit(url).path.rstrip("/") or "/"
        if method.upper() == "POST" and path == "/v1/messages/count_tokens":
            out = json.dumps({"input_tokens": max(1, len(body) // 4)}).encode()
            print(f"[agent-b] count_tokens ({len(body)} bytes) -> tra loi ngay", flush=True)
            self._json_head(on_head)
            on_chunk(out)
            return
        if method.upper() == "POST" and path == "/v1/messages":
            return self._messages(url, body, on_head, on_chunk)
        return self.mock.exchange(method, url, headers, body, on_head, on_chunk)

    def _messages(self, url, body, on_head, on_chunk):
        try:
            req = json.loads(body.decode("utf-8")) if body else {}
            if not isinstance(req, dict):
                req = {}
        except (ValueError, UnicodeDecodeError):
            req = {}
        req_model = req.get("model") if isinstance(req.get("model"), str) else None
        stream = bool(req.get("stream", False))
        messages = req.get("messages") if isinstance(req.get("messages"), list) else []
        req_id = f"{int(time.time() * 1000)}-{uuid.uuid4().hex[:6]}"
        preview = _preview(latest_user_text(messages))
        self._write_pending(req_id, {
            "req_id": req_id,
            "timestamp": time.time(),
            "model": req_model,
            "stream": stream,
            "system": req.get("system"),
            "messages": messages,
            "max_tokens": req.get("max_tokens"),
            "url": url,
            "latest_user_text": latest_user_text(messages),
        })
        print(f"[agent-b] waiting reply for {req_id} model={req_model} stream={stream} prompt={preview}",
              flush=True)
        reply_text, timed_out = self._wait_reply(req_id)
        self._archive(req_id)
        if timed_out:
            print(f"[agent-b] timeout {req_id} sau {self.reply_timeout:.0f}s, dung cau tra loi du phong", flush=True)
        reply_text = reply_text.rstrip("\n") if reply_text.strip() else reply_text
        if not reply_text:
            reply_text = "(phan hoi rong)"
        print(f"[agent-b] replying {req_id} ({len(reply_text)} chars)", flush=True)

        msg_id = f"msg_esp32_{uuid.uuid4().hex[:16]}"
        model = req_model or "claude-haiku-4-5"
        input_tokens = max(1, len(body) // 4)
        output_tokens = max(1, len(reply_text) // 4)
        if stream:
            on_head(200, [("content-type", "text/event-stream; charset=utf-8"), ("cache-control", "no-cache")])
            on_chunk(_sse("message_start", {"type": "message_start", "message": {
                "id": msg_id, "type": "message", "role": "assistant", "model": model, "content": [],
                "stop_reason": None, "stop_sequence": None,
                "usage": {"input_tokens": input_tokens, "output_tokens": 1}}}))
            on_chunk(_sse("content_block_start", {"type": "content_block_start", "index": 0,
                                                  "content_block": {"type": "text", "text": ""}}))
            n = max(1, self.chunk_chars)
            for off in range(0, len(reply_text), n):
                on_chunk(_sse("content_block_delta", {"type": "content_block_delta", "index": 0,
                                                      "delta": {"type": "text_delta",
                                                                "text": reply_text[off:off + n]}}))
            on_chunk(_sse("content_block_stop", {"type": "content_block_stop", "index": 0}))
            on_chunk(_sse("message_delta", {"type": "message_delta",
                                            "delta": {"stop_reason": "end_turn", "stop_sequence": None},
                                            "usage": {"output_tokens": output_tokens}}))
            on_chunk(_sse("message_stop", {"type": "message_stop"}))
            return
        self._json_head(on_head)
        on_chunk(json.dumps({
            "id": msg_id, "type": "message", "role": "assistant", "model": model,
            "content": [{"type": "text", "text": reply_text}],
            "stop_reason": "end_turn", "stop_sequence": None,
            "usage": {"input_tokens": input_tokens, "output_tokens": output_tokens},
        }, ensure_ascii=False).encode("utf-8"))
'''
s = sub(s, "\n\ndef main(argv=None):", AGENT + "\n\ndef main(argv=None):")
s = sub(s, '    mode.add_argument("--base-url", help="real upstream origin, e.g. https://api.anthropic.com (needs RELAY_API_KEY)")\n',
        '    mode.add_argument("--base-url", help="real upstream origin, e.g. https://api.anthropic.com (needs RELAY_API_KEY)")\n'
        '    mode.add_argument("--agent", action="store_true", help="file-spool responder: wait for replies/<req_id>.txt")\n'
        '    parser.add_argument("--spool-dir", default=str(DEFAULT_SPOOL), help="spool directory for --agent (default TEST2/spool)")\n'
        '    parser.add_argument("--reply-timeout", type=float, default=180.0, help="--agent: seconds to wait for a reply file")\n')
s = sub(s, '''    if args.base_url:''', '''    if args.agent:
        upstream = AgentUpstream(args.spool_dir, reply_timeout=args.reply_timeout)
        base_url = "http://agent.local"
        api_key = "unused"
        print("TEST2 B: che do agent (cho phan hoi tu file spool, tra loi dung chuan Anthropic Messages API)", flush=True)
    elif args.base_url:''')
p.write_text(s, encoding="utf-8")
print("run_b patched")

# --------------------------------------------------------------- dashboard.py
p = T / "dashboard.py"
s = p.read_text(encoding="utf-8")
if '"agent"' in s and "--b-mode" in s and 'choices=("mock", "agent"' in s:
    raise SystemExit("already patched dashboard")
s = sub(s, "    run_b.py --mock | --base-url URL | --tcp-port N (may B -> ESP32-S3 native USB)\n",
        "    run_b.py --mock | --agent | --base-url URL | --tcp-port N (may B -> ESP32-S3 native USB)\n")
s = sub(s, '''        elif mode == "base_url":
            cmd += ["--base-url", base_url]
''', '''        elif mode == "base_url":
            cmd += ["--base-url", base_url]
        elif mode == "agent":
            cmd += ["--agent", "--spool-dir", str(HERE / "spool")]
''')
s = sub(s, 'if mode not in ("mock", "base_url", "tcp"):', 'if mode not in ("mock", "agent", "base_url", "tcp"):')
s = sub(s, '''        <option value="mock">--mock (trả lời giả, an toàn)</option>
''', '''        <option value="mock">--mock (trả lời giả, an toàn)</option>
        <option value="agent">--agent (agent đọc spool &amp; trả lời chuẩn Anthropic)</option>
''')
s = sub(s, "const modeName = {mock:'mock', base_url:'base-url', tcp:'tcp'}[b.mode] || b.mode;",
        "const modeName = {mock:'mock', agent:'agent', base_url:'base-url', tcp:'tcp'}[b.mode] || b.mode;")
s = sub(s, 'p.add_argument("--b-mode", choices=("mock", "base_url", "tcp"), default="mock")',
        'p.add_argument("--b-mode", choices=("mock", "agent", "base_url", "real", "tcp"), default="mock")')
s = sub(s, "    manager.b_mode = args.b_mode\n", '    manager.b_mode = "base_url" if args.b_mode == "real" else args.b_mode\n')
p.write_text(s, encoding="utf-8")
print("dashboard patched")
