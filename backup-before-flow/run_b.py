#!/usr/bin/env python3
"""TEST2 machine B on macOS: read REL1 frames from the ESP32 native USB (or the
step-2A simulator over TCP) and answer them.

    .venv/bin/python TEST2/run_b.py --mock                 # safe: fixed/echo reply, no API key
    .venv/bin/python TEST2/run_b.py --mock --tcp-port 9000 # step 2A, B side over TCP
    RELAY_API_KEY=... .venv/bin/python TEST2/run_b.py --base-url https://api.anthropic.com
    .venv/bin/python TEST2/run_b.py --agent               # file-spool responder (TEST2/spool)

Does not modify relay_bridge. Reuses SerialLink, TcpLink, SyncLink, serve, HttpxUpstream.
"""

import argparse
import json
import os
import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bridge" / "src"))

from relay_bridge.session import serve  # noqa: E402
from relay_bridge.sync_link import SyncLink  # noqa: E402
from relay_bridge.tcp_link import TcpLink  # noqa: E402

NATIVE_VID = 0x303A  # ESP32-S3 native USB running TinyUSB (PID 0x4001)
UART_VID = 0x1A86    # CH343 UART port used only for flashing


def native_ports():
    from serial.tools import list_ports

    found = []
    for p in list_ports.comports():
        if p.vid == NATIVE_VID:
            found.append(p.device)
    return sorted(found)


def wait_native_port():
    print("Cho cong USB native cua ESP32-S3 (VID 0x303A) ...", flush=True)
    warned = False
    while True:
        found = native_ports()
        if found:
            if len(found) > 1:
                print(f"Nhieu cong 0x303A: {found}. Dung {found[0]} (hoac chi dinh --port).", flush=True)
            return found[0]
        if not warned:
            from serial.tools import list_ports
            uart = [p.device for p in list_ports.comports() if p.vid == UART_VID]
            if uart:
                print(f"Thay cong UART {uart} (chi de nap). Hay cam cap vao cong USB native.", flush=True)
            warned = True
        time.sleep(0.5)


def open_serial(port):
    from relay_bridge.serial_link import SerialLink

    last = None
    for _ in range(20):
        try:
            return SerialLink(port)
        except Exception as exc:
            last = exc
            time.sleep(0.5)
    raise last


class MockUpstream:
    """Fixed/echo reply. /stream (or any path ending in /stream) returns SSE events."""

    def __init__(self, sse_delay=0.3, sse_events=5):
        self.sse_delay = sse_delay
        self.sse_events = sse_events

    def exchange(self, method, url, headers, body, on_head, on_chunk):
        from urllib.parse import urlsplit

        path = urlsplit(url).path
        print(f"[mock] {method} {url} ({len(body)} bytes)", flush=True)
        if path.rstrip("/").endswith("/stream"):
            on_head(200, [("content-type", "text/event-stream"), ("cache-control", "no-cache")])
            for i in range(self.sse_events):
                on_chunk(f"event: tick\ndata: TEST2 mock stream {i + 1}/{self.sse_events}\n\n".encode())
                time.sleep(self.sse_delay)
            return
        text = (
            "TEST2 mock ok\n"
            f"method: {method}\n"
            f"url: {url}\n"
            f"body ({len(body)} bytes): {body.decode('utf-8', 'replace')}\n"
        ).encode()
        on_head(200, [("content-type", "text/plain; charset=utf-8")])
        on_chunk(text)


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


def main(argv=None):
    parser = argparse.ArgumentParser(description="TEST2 machine B runner")
    parser.add_argument("--port", help="serial port of the ESP32 native USB (default: auto VID 0x303A)")
    parser.add_argument("--tcp-port", type=int, help="connect to TEST2/sim_esp32_mqtt.py on this TCP port instead of USB")
    parser.add_argument("--tcp-host", default="127.0.0.1")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--mock", action="store_true", help="local fixed/echo reply (default)")
    mode.add_argument("--base-url", help="real upstream origin, e.g. https://api.anthropic.com (needs RELAY_API_KEY)")
    mode.add_argument("--agent", action="store_true", help="file-spool responder: wait for replies/<req_id>.txt")
    parser.add_argument("--spool-dir", default=str(DEFAULT_SPOOL), help="spool directory for --agent (default TEST2/spool)")
    parser.add_argument("--reply-timeout", type=float, default=180.0, help="--agent: seconds to wait for a reply file")
    parser.add_argument("--timeout", type=float, default=600.0)
    args = parser.parse_args(argv)

    if args.agent:
        upstream = AgentUpstream(args.spool_dir, reply_timeout=args.reply_timeout)
        base_url = "http://agent.local"
        api_key = "unused"
        print("TEST2 B: che do agent (cho phan hoi tu file spool, tra loi dung chuan Anthropic Messages API)", flush=True)
    elif args.base_url:
        from relay_bridge.upstream import HttpxUpstream

        api_key = os.environ.get("RELAY_API_KEY")
        if not api_key:
            sys.exit("RELAY_API_KEY is not set")
        upstream = HttpxUpstream(args.timeout)
        base_url = args.base_url
        print(f"TEST2 B: upstream that {base_url}", flush=True)
    else:
        upstream = MockUpstream()
        base_url = "http://mock.local"
        api_key = "unused"
        print("TEST2 B: che do mock (khong goi API that, khong can RELAY_API_KEY)", flush=True)

    while True:
        if args.tcp_port:
            print(f"Noi toi simulator 2A tai {args.tcp_host}:{args.tcp_port} ...", flush=True)
            while True:
                try:
                    inner = TcpLink.connect(args.tcp_host, args.tcp_port, timeout=1.0)
                    break
                except OSError:
                    time.sleep(0.5)
        else:
            port = args.port or wait_native_port()
            try:
                inner = open_serial(port)
            except Exception as exc:
                print(f"Khong mo duoc {port}: {exc}", flush=True)
                if args.port:
                    time.sleep(1)
                continue
            print(f"Mo {port}. Dang cho request tu may A qua EMQX/ESP32.", flush=True)
        link = SyncLink(inner)
        try:
            serve(link, upstream, base_url, api_key)
            print("Link dong (ESP32/simulator ngat). Cho ket noi lai ...", flush=True)
        except Exception as exc:
            print(f"Link loi: {exc}. Cho ket noi lai ...", flush=True)
        finally:
            try:
                link.close()
            except Exception:
                pass
        time.sleep(1.0)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
