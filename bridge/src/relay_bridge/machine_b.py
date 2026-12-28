#!/usr/bin/env python3
"""Machine B (macOS / Windows / Linux): read REL1 frames from the ESP32 native USB (or the
step-2A simulator over TCP) and answer them.

    .venv/bin/python TEST2/run_b.py --mock                 # safe: fixed/echo reply, no API key
    .venv/bin/python TEST2/run_b.py --mock --tcp-port 9000 # step 2A, B side over TCP
    RELAY_API_KEY=... .venv/bin/python TEST2/run_b.py --base-url https://api.anthropic.com
    .venv/bin/python TEST2/run_b.py --agent               # file-spool responder (TEST2/spool)

Does not modify relay_bridge. Reuses SerialLink, TcpLink, SyncLink, serve, HttpxUpstream.
"""

import argparse
import struct
import json
import os
import re
import sys
import threading
import time
import uuid
from pathlib import Path

from relay_bridge.session import serve  # noqa: E402
from relay_bridge.sync_link import SyncLink  # noqa: E402
from relay_bridge.tcp_link import TcpLink  # noqa: E402

NATIVE_VID = 0x303A  # ESP32-S3 native USB running TinyUSB (PID 0x4001)
UART_VID = 0x1A86    # CH343 UART port used only for flashing


# ---------------------------------------------------------------- flow logging
_FLOW_NAMES = {1: "REQ_META", 2: "REQ_CHUNK", 3: "REQ_END", 4: "RESP_META", 5: "RESP_CHUNK",
               6: "RESP_END", 7: "ERROR"}
_print_lock = threading.Lock()


def flow_print(channel, text):
    with _print_lock:
        print(f"[flow:{channel}] {text}", flush=True)


class _FrameScan:
    """Incremental REL1 header scanner that tolerates partial frames and resyncs on garbage."""

    def __init__(self):
        self.buf = bytearray()

    def feed(self, data):
        import struct

        self.buf += data
        names = []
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
            if type_id in (8, 9):
                names.append(ctrl_frame_label(type_id, bytes(self.buf[16:16 + length])))
            else:
                names.append(f"{_FLOW_NAMES.get(type_id, type_id)}#{req_id}")
            del self.buf[: 16 + length]
        return names


class TapLink:
    """Wraps SerialLink/TcpLink and logs real USB traffic, coalesced per burst (~60 ms)."""

    WINDOW = 0.06

    def __init__(self, inner, label="USB"):
        self.inner = inner
        self.label = label
        self._lock = threading.Lock()
        self._acc = {"rx": self._new(), "tx": self._new()}
        self._scan = {"rx": _FrameScan(), "tx": _FrameScan()}

    @staticmethod
    def _new():
        return {"bytes": 0, "calls": 0, "frames": [], "timer": None}

    def _add(self, side, data):
        if not data:
            return
        with self._lock:
            acc = self._acc[side]
            acc["bytes"] += len(data)
            acc["calls"] += 1
            try:
                acc["frames"] += self._scan[side].feed(bytes(data))
            except Exception:
                pass
            if acc["timer"] is None:
                t = threading.Timer(self.WINDOW, self._flush, args=(side,))
                t.daemon = True
                acc["timer"] = t
                t.start()

    def _flush(self, side):
        with self._lock:
            acc = self._acc[side]
            self._acc[side] = self._new()
            n, calls, frames = acc["bytes"], acc["calls"], acc["frames"]
        if not n:
            return
        shown = frames[:10]
        extra = f", +{len(frames) - 10}" if len(frames) > 10 else ""
        flist = f" [{', '.join(shown)}{extra}]" if frames else ""
        multi = f" ({calls} lan doc)" if side == "rx" and calls > 1 else (f" ({calls} lan ghi)" if calls > 1 else "")
        if side == "rx":
            flow_print("esp32_b", f"ESP32 -> B ({self.label}): {n} bytes{flist}{multi}")
        else:
            flow_print("esp32_b", f"B -> ESP32 ({self.label}): {n} bytes{flist}{multi}")

    def read(self, n: int) -> bytes:
        data = self.inner.read(n)
        self._add("rx", data)
        return data

    def write(self, data: bytes) -> None:
        self.inner.write(data)
        self._add("tx", data)

    @property
    def eof(self) -> bool:
        return self.inner.eof

    def close(self) -> None:
        for side in ("rx", "tx"):
            try:
                self._flush(side)
            except Exception:
                pass
        self.inner.close()


class UpstreamTap:
    """Wraps the real HttpxUpstream and logs B <-> API events."""

    def __init__(self, inner, base_url):
        self.inner = inner
        self.base_url = base_url

    def exchange(self, method, url, headers, body, on_head, on_chunk):
        from urllib.parse import urlsplit

        t0 = time.monotonic()
        path = urlsplit(url).path
        model = ""
        try:
            req = json.loads(body.decode("utf-8")) if body else {}
            if isinstance(req, dict) and isinstance(req.get("model"), str):
                model = f" model={req['model']}"
        except Exception:
            pass
        flow_print("b_upstream", f"-> API that {method} {path}{model} ({len(body)} bytes) {self.base_url}")
        st = {"status": None, "bytes": 0}

        def head(status, pairs):
            st["status"] = status
            on_head(status, pairs)

        def chunk(data):
            st["bytes"] += len(data)
            on_chunk(data)

        try:
            self.inner.exchange(method, url, headers, body, head, chunk)
        except Exception as exc:
            flow_print("b_upstream", f"<- API loi {type(exc).__name__} ({int((time.monotonic() - t0) * 1000)} ms)")
            raise
        ms = int((time.monotonic() - t0) * 1000)
        flow_print("b_upstream", f"<- API tra ve {st['status']} ({st['bytes']} bytes, {ms} ms)")


def normalize_serial_port(port):
    """Windows needs the \\\\.\\ prefix to open COM10 and above; harmless elsewhere."""
    if not port or os.name != "nt":
        return port
    text = str(port)
    if text.startswith("\\\\.\\"):
        return text
    m = re.fullmatch(r"(?i)COM(\d+)", text.strip())
    if m and int(m.group(1)) >= 10:
        return "\\\\.\\" + text.strip()
    return text


def native_ports():
    from serial.tools import list_ports

    found = []
    for p in list_ports.comports():
        if p.vid == NATIVE_VID:
            found.append(normalize_serial_port(p.device))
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

    port = normalize_serial_port(port)
    last = None
    for _ in range(20):
        try:
            return SerialLink(port)
        except Exception as exc:
            last = exc
            time.sleep(0.5)
    raise last


MOCK_ECHO_MAX = 4096


def _mock_echo(body):
    """Echo the request body, clipped so a multi-MB image is not sent back over the slow B -> A path."""
    if len(body) <= MOCK_ECHO_MAX:
        return body.decode("utf-8", "replace")
    return body[:MOCK_ECHO_MAX].decode("utf-8", "replace") + f"... (cat bot, tong {len(body)} bytes)"


class MockUpstream:
    """Fixed/echo reply. /stream (or any path ending in /stream) returns SSE events."""

    def __init__(self, sse_delay=0.3, sse_events=5):
        self.sse_delay = sse_delay
        self.sse_events = sse_events

    def exchange(self, method, url, headers, body, on_head, on_chunk):
        from urllib.parse import urlsplit

        path = urlsplit(url).path
        print(f"[mock] {method} {url} ({len(body)} bytes)", flush=True)
        flow_print("b_upstream", f"-> Mock B nhan {method} {path} ({len(body)} bytes)")
        t0 = time.monotonic()
        counter = {"bytes": 0, "status": None}

        def on_head(status, pairs, _orig=on_head):
            counter["status"] = status
            _orig(status, pairs)

        def on_chunk(data, _orig=on_chunk):
            counter["bytes"] += len(data)
            _orig(data)
        if path.rstrip("/").endswith("/stream"):
            on_head(200, [("content-type", "text/event-stream"), ("cache-control", "no-cache")])
            for i in range(self.sse_events):
                on_chunk(f"event: tick\ndata: TEST2 mock stream {i + 1}/{self.sse_events}\n\n".encode())
                time.sleep(self.sse_delay)
            flow_print("b_upstream", f"<- Mock B tra SSE {counter['status']} ({counter['bytes']} bytes, "
                       f"{int((time.monotonic() - t0) * 1000)} ms)")
            return
        text = (
            "TEST2 mock ok\n"
            f"method: {method}\n"
            f"url: {url}\n"
            f"body ({len(body)} bytes): {_mock_echo(body)}\n"
        ).encode()
        on_head(200, [("content-type", "text/plain; charset=utf-8")])
        on_chunk(text)
        flow_print("b_upstream", f"<- Mock B tra {counter['status']} ({counter['bytes']} bytes, "
                   f"{int((time.monotonic() - t0) * 1000)} ms)")


# bridge/src/relay_bridge/machine_b.py -> project root is 3 levels up.
PROJECT_ROOT = Path(__file__).resolve().parents[3]
DEFAULT_SPOOL = PROJECT_ROOT / "TEST2" / "spool"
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
                elif block.get("type") == "image":
                    parts.append(_image_note(block))
        return "\n".join(p for p in parts if p)
    return ""


def _image_note(block):
    """Short placeholder for an image block; never includes the base64 data."""
    src = block.get("source") if isinstance(block, dict) else None
    if not isinstance(src, dict):
        return "[image]"
    media = src.get("media_type") or src.get("type") or "?"
    data = src.get("data")
    if isinstance(data, str):
        raw = len(data) * 3 // 4
        size = f"{raw / 1024:.0f} KB" if raw < 1024 * 1024 else f"{raw / (1024 * 1024):.2f} MB"
        return f"[image {media}, ~{size}]"
    if src.get("type") == "url":
        return f"[image url {str(src.get('url'))[:120]}]"
    return f"[image {media}]"


def count_images(messages):
    """Number of image blocks (including images inside tool_result content) in all messages."""
    n = 0
    if not isinstance(messages, list):
        return 0
    for msg in messages:
        content = msg.get("content") if isinstance(msg, dict) else None
        if not isinstance(content, list):
            continue
        for b in content:
            if not isinstance(b, dict):
                continue
            if b.get("type") == "image":
                n += 1
            elif b.get("type") == "tool_result" and isinstance(b.get("content"), list):
                n += sum(1 for x in b["content"] if isinstance(x, dict) and x.get("type") == "image")
    return n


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


def _compact_tools(tools):
    """Keep name/description (~300 chars)/input_schema (+type) of each tool Claude Code sent."""
    out = []
    if not isinstance(tools, list):
        return out
    for t in tools:
        if not isinstance(t, dict):
            item = {"name": str(t)}
            out.append(item)
            continue
        item = {}
        if "type" in t:
            item["type"] = t["type"]
        if "name" in t:
            item["name"] = t["name"]
        desc = t.get("description")
        if isinstance(desc, str):
            item["description"] = desc if len(desc) <= 300 else desc[:300] + "..."
        elif desc is not None:
            item["description"] = desc
        if "input_schema" in t:
            item["input_schema"] = t["input_schema"]
        out.append(item)
    return out


def _tool_result_preview(content, limit=300):
    if isinstance(content, str):
        text = content
    elif isinstance(content, list):
        parts = []
        for b in content:
            if isinstance(b, str):
                parts.append(b)
            elif isinstance(b, dict):
                if isinstance(b.get("text"), str):
                    parts.append(b["text"])
                elif b.get("type") == "image":
                    parts.append(_image_note(b))
                else:
                    parts.append(json.dumps(b, ensure_ascii=False))
        text = "\n".join(parts)
    elif content is None:
        text = ""
    else:
        text = json.dumps(content, ensure_ascii=False)
    text = " ".join(text.split())
    return text if len(text) <= limit else text[:limit] + "..."


def latest_tool_results(messages):
    """tool_result blocks inside the LAST user message -> (has_tool_result, compact list)."""
    if not isinstance(messages, list):
        return False, []
    for msg in reversed(messages):
        if not (isinstance(msg, dict) and msg.get("role") == "user"):
            continue
        content = msg.get("content")
        results = []
        if isinstance(content, list):
            for b in content:
                if isinstance(b, dict) and b.get("type") == "tool_result":
                    results.append({
                        "tool_use_id": b.get("tool_use_id"),
                        "is_error": bool(b.get("is_error", False)),
                        "content_preview": _tool_result_preview(b.get("content")),
                    })
        return bool(results), results
    return False, []


def normalize_agent_reply(raw, kind):
    """Turn a reply spool file into {"content": [...blocks...], "stop_reason": str}.

    kind == "txt": plain text -> one text block, end_turn (backward compatible).
    kind == "json": {"content": [text|tool_use blocks], "stop_reason": ...}.
    """
    if kind == "json":
        try:
            obj = json.loads(raw)
        except ValueError:
            obj = None
        if isinstance(obj, dict):
            content = obj.get("content")
            blocks = []
            if isinstance(content, str):
                blocks.append({"type": "text", "text": content})
            elif isinstance(content, list):
                for b in content:
                    if isinstance(b, str):
                        blocks.append({"type": "text", "text": b})
                    elif isinstance(b, dict) and b.get("type") == "tool_use":
                        tid = b.get("id")
                        if not isinstance(tid, str) or not tid:
                            tid = f"toolu_{uuid.uuid4().hex[:20]}"
                        inp = b.get("input")
                        if isinstance(inp, str):
                            try:
                                inp = json.loads(inp)
                            except ValueError:
                                inp = None
                        if not isinstance(inp, dict):
                            inp = {}
                        blocks.append({"type": "tool_use", "id": tid,
                                       "name": str(b.get("name") or ""), "input": inp})
                    elif isinstance(b, dict) and isinstance(b.get("text"), str):
                        blocks.append({"type": "text", "text": b["text"]})
            if not blocks and isinstance(obj.get("text"), str):
                blocks.append({"type": "text", "text": obj["text"]})
            if not blocks:
                blocks.append({"type": "text", "text": "(phan hoi rong)"})
            has_tool = any(b["type"] == "tool_use" for b in blocks)
            stop = obj.get("stop_reason")
            if not isinstance(stop, str) or not stop:
                stop = "tool_use" if has_tool else "end_turn"
            return {"content": blocks, "stop_reason": stop}
        # invalid JSON -> fall back to treating it as plain text
    text = raw.rstrip("\n") if raw.strip() else raw
    if not text:
        text = "(phan hoi rong)"
    return {"content": [{"type": "text", "text": text}], "stop_reason": "end_turn"}


class AgentUpstream:
    """File-spool responder for Claude Code.

    POST /v1/messages  -> write spool/pending/<req_id>.json, wait for spool/replies/<req_id>.json|.txt,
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
        """Wait for replies/<req_id>.json or <req_id>.txt (prefer .json). Returns (raw, kind, timed_out)."""
        jpath = self.replies / f"{req_id}.json"
        tpath = self.replies / f"{req_id}.txt"
        deadline = time.monotonic() + self.reply_timeout
        while True:
            if jpath.exists():
                text = self._read_reply(jpath)
                if text is not None:
                    return text, "json", False
            elif tpath.exists():
                text = self._read_reply(tpath)
                if text is not None:
                    return text, "txt", False
            if time.monotonic() >= deadline:
                return AGENT_TIMEOUT_TEXT, "txt", True
            time.sleep(self.poll_interval)

    def _archive(self, req_id):
        src = self.pending / f"{req_id}.json"
        try:
            if src.exists():
                os.replace(src, self.done / f"{req_id}.json")
        except OSError as exc:
            print(f"[agent-b] khong luu tru duoc pending {req_id}: {exc}", flush=True)
        for ext in (".json", ".txt"):
            rep = self.replies / f"{req_id}{ext}"
            try:
                if rep.exists():
                    os.replace(rep, self.done / f"{req_id}.reply{ext}")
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
            flow_print("b_upstream", f"-> Agent B nhan POST /v1/messages/count_tokens ({len(body)} bytes) -> tra loi ngay")
            self._json_head(on_head)
            on_chunk(out)
            return
        if method.upper() == "POST" and path == "/v1/messages":
            return self._messages(url, body, on_head, on_chunk)
        flow_print("b_upstream", f"-> Agent B nhan {method} {path} ({len(body)} bytes) -> chuyen sang mock")
        return self.mock.exchange(method, url, headers, body, on_head, on_chunk)

    def _emit(self, stream, content, stop_reason, msg_id, model, input_tokens, output_tokens, on_head, on_chunk):
        if stream:
            on_head(200, [("content-type", "text/event-stream; charset=utf-8"), ("cache-control", "no-cache")])
            on_chunk(_sse("message_start", {"type": "message_start", "message": {
                "id": msg_id, "type": "message", "role": "assistant", "model": model, "content": [],
                "stop_reason": None, "stop_sequence": None,
                "usage": {"input_tokens": input_tokens, "output_tokens": 1}}}))
            n = max(1, self.chunk_chars)
            for idx, blk in enumerate(content):
                if blk["type"] == "tool_use":
                    on_chunk(_sse("content_block_start", {"type": "content_block_start", "index": idx,
                                                          "content_block": {"type": "tool_use", "id": blk["id"],
                                                                            "name": blk["name"], "input": {}}}))
                    payload = json.dumps(blk["input"], ensure_ascii=False)
                    for off in range(0, len(payload), n):
                        on_chunk(_sse("content_block_delta", {"type": "content_block_delta", "index": idx,
                                                              "delta": {"type": "input_json_delta",
                                                                        "partial_json": payload[off:off + n]}}))
                else:
                    on_chunk(_sse("content_block_start", {"type": "content_block_start", "index": idx,
                                                          "content_block": {"type": "text", "text": ""}}))
                    text = blk["text"]
                    for off in range(0, len(text), n):
                        on_chunk(_sse("content_block_delta", {"type": "content_block_delta", "index": idx,
                                                              "delta": {"type": "text_delta",
                                                                        "text": text[off:off + n]}}))
                on_chunk(_sse("content_block_stop", {"type": "content_block_stop", "index": idx}))
            on_chunk(_sse("message_delta", {"type": "message_delta",
                                            "delta": {"stop_reason": stop_reason, "stop_sequence": None},
                                            "usage": {"output_tokens": output_tokens}}))
            on_chunk(_sse("message_stop", {"type": "message_stop"}))
            return
        self._json_head(on_head)
        on_chunk(json.dumps({
            "id": msg_id, "type": "message", "role": "assistant", "model": model,
            "content": content, "stop_reason": stop_reason, "stop_sequence": None,
            "usage": {"input_tokens": input_tokens, "output_tokens": output_tokens},
        }, ensure_ascii=False).encode("utf-8"))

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
        tools = _compact_tools(req.get("tools") or [])
        has_tool_result, tool_results = latest_tool_results(messages)
        user_text = latest_user_text(messages)
        req_id = f"{int(time.time() * 1000)}-{uuid.uuid4().hex[:6]}"
        preview = _preview(user_text)
        self._write_pending(req_id, {
            "req_id": req_id,
            "timestamp": time.time(),
            "model": req_model,
            "stream": stream,
            "system": req.get("system"),
            "messages": messages,
            "max_tokens": req.get("max_tokens"),
            "url": url,
            "latest_user_text": user_text,
            "tools": tools,
            "tool_choice": req.get("tool_choice"),
            "has_tool_result": has_tool_result,
            "latest_tool_results": tool_results,
            "image_count": count_images(messages),
        })
        print(f"[agent-b] waiting reply for {req_id} model={req_model} stream={stream} tools={len(tools)} "
              f"tool_result={has_tool_result} images={count_images(messages)} body={len(body)} bytes prompt={preview}", flush=True)
        t0 = time.monotonic()
        if has_tool_result:
            flow_print("b_upstream", f"-> Agent B nhan tool_result ({len(tool_results)} ket qua) cho {req_id} "
                       f"model={req_model} stream={stream} tools={len(tools)}: \""
                       + " | ".join(f"{r['tool_use_id']}{' [loi]' if r['is_error'] else ''}: "
                                    f"{_preview(r['content_preview'], 80)}" for r in tool_results[:3]) + "\"")
        else:
            flow_print("b_upstream", f"-> Agent B nhan POST /v1/messages model={req_model} stream={stream} "
                       f"({len(body)} bytes) tools={len(tools)} prompt=\"{preview}\"")
        flow_print("b_upstream", f"   Agent B dang cho phan hoi tu agent cho {req_id} (spool/pending)")
        raw, kind, timed_out = self._wait_reply(req_id)
        self._archive(req_id)
        if timed_out:
            print(f"[agent-b] timeout {req_id} sau {self.reply_timeout:.0f}s, dung cau tra loi du phong", flush=True)
        reply = normalize_agent_reply(raw, kind)
        content, stop_reason = reply["content"], reply["stop_reason"]
        tool_names = [b["name"] for b in content if b["type"] == "tool_use"]
        reply_text = "\n".join(b["text"] for b in content if b["type"] == "text")
        out_chars = sum(len(b["text"]) if b["type"] == "text" else len(json.dumps(b["input"], ensure_ascii=False))
                        for b in content)
        ms = int((time.monotonic() - t0) * 1000)
        print(f"[agent-b] replying {req_id} kind={kind} blocks={len(content)} stop_reason={stop_reason} "
              f"({out_chars} chars)", flush=True)
        if tool_names:
            flow_print("b_upstream", f"<- Agent B tra tool_use [{', '.join(tool_names)}] "
                       f"(stop_reason={stop_reason}, {'SSE' if stream else 'JSON'}, {ms} ms)"
                       f"{' [timeout]' if timed_out else ''}"
                       + (f" + text: \"{_preview(reply_text, 100)}\"" if reply_text else ""))
        else:
            flow_print("b_upstream", f"<- Agent B gui tra loi {req_id} ({len(reply_text)} ky tu, "
                       f"{'SSE' if stream else 'JSON'}, {ms} ms)"
                       f"{' [timeout]' if timed_out else ''}: \"{_preview(reply_text, 100)}\"")

        msg_id = f"msg_esp32_{uuid.uuid4().hex[:16]}"
        model = req_model or "claude-haiku-4-5"
        input_tokens = max(1, len(body) // 4)
        output_tokens = max(1, out_chars // 4)
        self._emit(stream, content, stop_reason, msg_id, model, input_tokens, output_tokens, on_head, on_chunk)


# ---------------------------------------------------------------- ESP32 control channel (REL1 type 8/9)
CTRL_CMD = 8
CTRL_STATUS = 9
CTRL_HEADER = struct.Struct("<IBBHII")
CTRL_MAGIC = 0x314C4552
CTRL_MAX_PAYLOAD = 65536
CTRL_COMMANDS = ("get_net_status", "wifi_scan", "set_wifi", "set_sim")
OLD_FW_MESSAGE = ("ESP32 khong tra loi lenh dieu khien (CTRL_STATUS). Co the ESP32-S3 dang chay firmware cu: "
                  "can nap firmware firmware/esp32_mqtt/build/relay_mqtt.bin moi mot lan qua cong UART de bat "
                  "dieu khien Wi-Fi/SIM qua USB native.")


def encode_ctrl(type_id, payload: bytes) -> bytes:
    return CTRL_HEADER.pack(CTRL_MAGIC, 1, type_id, 0, 0, len(payload)) + payload


def ctrl_frame_label(type_id, payload: bytes):
    """Log label for control frames. Never includes Wi-Fi password or SIM PIN."""
    kind = "CTRL_CMD" if type_id == CTRL_CMD else "CTRL_STATUS"
    try:
        obj = json.loads(payload.decode("utf-8")) if payload else {}
    except Exception:
        obj = {}
    if not isinstance(obj, dict):
        obj = {}
    cmd = obj.get("cmd", "?")
    if type_id == CTRL_CMD:
        if cmd == "set_wifi":
            return f"[{kind} set_wifi ssid={obj.get('ssid', '')}]"
        if cmd == "set_sim":
            return f"[{kind} set_sim apn={obj.get('apn', '')}]"
        return f"[{kind} {cmd}]"
    extra = ""
    if isinstance(obj.get("networks"), list):
        extra = f" networks={len(obj['networks'])}"
    return f"[{kind} {cmd} ok={obj.get('ok')}{extra}]"


def strip_secrets(obj):
    """Remove password/pin fields from a status dict before returning it."""
    if isinstance(obj, dict):
        return {k: strip_secrets(v) for k, v in obj.items()
                if k.lower() not in ("password", "pass", "wifi_pass", "pin", "sim_pin", "wifi_password")}
    if isinstance(obj, list):
        return [strip_secrets(v) for v in obj]
    return obj


class CtrlMuxLink:
    """Thread-safe mux between relay_bridge.session.serve and the ESP32 control channel.

    Read path: complete REL1 frames with type 9 (CTRL_STATUS) are delivered to the waiting
    control request and never reach serve(); every other byte/frame passes through untouched.
    Write path: a write lock keeps CTRL_CMD frames from interleaving with response frames.
    """

    def __init__(self, inner):
        self.inner = inner
        self._wlock = threading.Lock()
        self._rx = bytearray()
        self._out = bytearray()
        self._pass_left = 0  # payload bytes of a pass-through frame still to arrive
        self._cv = threading.Condition()
        self._reply = None
        self._waiting = False
        self._req_lock = threading.Lock()
        self._closed = False
        self._reader = None
        self._start_lock = threading.Lock()

    def _ensure_reader(self):
        # A dedicated reader thread demuxes the link, so CTRL_STATUS frames are delivered even
        # while serve() is busy inside an upstream exchange (e.g. agent waiting for a reply).
        if self._reader is None:
            with self._start_lock:
                if self._reader is None:
                    t = threading.Thread(target=self._reader_loop, daemon=True, name="ctrl-mux-reader")
                    self._reader = t
                    t.start()

    def _reader_loop(self):
        while True:
            try:
                data = self.inner.read(4096)
            except Exception:
                data = b""
                with self._cv:
                    self._closed = True
                    self._cv.notify_all()
                return
            if not data:
                if getattr(self.inner, "eof", False) or self._closed:
                    with self._cv:
                        self._closed = True
                        self._cv.notify_all()
                    return
                continue
            with self._cv:
                self._rx += data
                self._demux()
                self._cv.notify_all()

    # ---- ByteStream interface used by serve()
    def read(self, n: int) -> bytes:
        self._ensure_reader()
        with self._cv:
            if not self._out and not self._closed:
                self._cv.wait(1.0)
            return self._take(n)

    def _take(self, n):
        out = bytes(self._out[:n])
        del self._out[:n]
        return out

    def write(self, data: bytes) -> None:
        with self._wlock:
            self.inner.write(data)

    @property
    def eof(self) -> bool:
        # Also report EOF when the USB reader died (e.g. SerialException after the
        # cable was unplugged), so serve() returns and the outer loop reopens the port.
        return self._closed or bool(getattr(self.inner, "eof", False))

    def close(self) -> None:
        with self._cv:
            self._closed = True
            self._cv.notify_all()
        try:
            self.inner.close()
        except Exception:
            pass

    def _demux(self):
        buf = self._rx
        while buf:
            if self._pass_left:
                take = min(len(buf), self._pass_left)
                self._out += buf[:take]
                del buf[:take]
                self._pass_left -= take
                continue
            if len(buf) < 4:
                if b"REL1".startswith(bytes(buf)):
                    return
                self._out += buf
                buf.clear()
                return
            if len(buf) < 16:
                if bytes(buf[:4]) == b"REL1":
                    return  # hold partial header until the type is known
                self._out.append(buf[0])
                del buf[0]
                continue
            magic, version, type_id, flags, req_id, length = CTRL_HEADER.unpack_from(buf)
            if magic != CTRL_MAGIC or version != 1 or length > CTRL_MAX_PAYLOAD:
                self._out.append(buf[0])
                del buf[0]
                continue
            total = 16 + length
            if type_id == CTRL_STATUS:
                if len(buf) < total:
                    return  # never leak a partial CTRL_STATUS frame to serve()
                payload = bytes(buf[16:total])
                del buf[:total]
                self._deliver(payload)
                continue
            avail = min(len(buf), total)
            self._out += buf[:avail]
            del buf[:avail]
            self._pass_left = total - avail

    def _deliver(self, payload):
        try:
            obj = json.loads(payload.decode("utf-8"))
        except Exception:
            obj = {"ok": False, "message": "CTRL_STATUS khong phai JSON hop le"}
        with self._cv:
            if self._waiting:
                self._reply = obj
                self._cv.notify_all()

    # ---- control API
    def request(self, cmd_obj, timeout):
        payload = json.dumps(cmd_obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        frame = encode_ctrl(CTRL_CMD, payload)
        with self._req_lock:
            with self._cv:
                self._reply = None
                self._waiting = True
            self._ensure_reader()
            try:
                with self._wlock:
                    self.inner.write(frame)
                deadline = time.monotonic() + timeout
                with self._cv:
                    while self._reply is None and not self._closed and not self.inner.eof:
                        left = deadline - time.monotonic()
                        if left <= 0:
                            break
                        self._cv.wait(min(left, 0.5))
                    reply = self._reply
                    closed = self._closed or self.inner.eof
            finally:
                with self._cv:
                    self._waiting = False
        if reply is None:
            if closed:
                return {"ok": False, "error": "link_closed",
                        "message": "Ket noi USB toi ESP32 bi dong trong khi cho phan hoi."}
            return {"ok": False, "error": "timeout", "message": OLD_FW_MESSAGE}
        return strip_secrets(reply)


class CtrlHub:
    """Holds the currently open CtrlMuxLink (changes on USB reconnect)."""

    def __init__(self):
        self.lock = threading.Lock()
        self.mux = None
        self.link_kind = None

    def set(self, mux, kind):
        with self.lock:
            self.mux = mux
            self.link_kind = kind

    def clear(self, mux):
        with self.lock:
            if self.mux is mux:
                self.mux = None

    def request(self, cmd_obj):
        with self.lock:
            mux, kind = self.mux, self.link_kind
        if mux is None:
            return {"ok": False, "error": "no_link",
                    "message": "May B chua mo cong USB native cua ESP32-S3 (hoac chua ket noi simulator)."}
        timeout = 15.0 if cmd_obj.get("cmd") in ("wifi_scan", "set_wifi") else 10.0
        try:
            res = mux.request(cmd_obj, timeout)
        except Exception as exc:
            return {"ok": False, "error": "link_error", "message": f"Loi ghi USB: {type(exc).__name__}"}
        if isinstance(res, dict):
            res.setdefault("link", kind)
        return res


CTRL_HUB = CtrlHub()


def validate_ctrl_command(obj):
    """Return (clean_cmd, error_message)."""
    if not isinstance(obj, dict):
        return None, "body phai la JSON object"
    cmd = obj.get("cmd")
    if cmd not in CTRL_COMMANDS:
        return None, f"cmd khong hop le: {cmd!r}"
    clean = {"cmd": cmd}
    if cmd == "set_wifi":
        ssid = obj.get("ssid")
        password = obj.get("password", "")
        if not isinstance(ssid, str) or not ssid.strip():
            return None, "ssid bat buoc"
        if len(ssid.encode("utf-8")) > 32:
            return None, "ssid toi da 32 byte"
        if password is None:
            password = ""
        if not isinstance(password, str):
            return None, "password phai la chuoi"
        if len(password.encode("utf-8")) > 64:
            return None, "password toi da 64 byte"
        clean["ssid"] = ssid
        clean["password"] = password
    elif cmd == "set_sim":
        apn = obj.get("apn")
        pin = obj.get("pin", "")
        if not isinstance(apn, str) or not apn.strip():
            return None, "apn bat buoc"
        if len(apn.encode("utf-8")) >= 64:
            return None, "apn qua dai"
        if pin is None:
            pin = ""
        if not isinstance(pin, str):
            return None, "pin phai la chuoi"
        if len(pin) > 16:
            return None, "pin qua dai"
        clean["apn"] = apn.strip()
        clean["pin"] = pin
    return clean, None


def start_ctrl_server(port, hub=None):
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    hub = hub or CTRL_HUB

    class CtrlHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            pass  # never log request bodies (may contain Wi-Fi password / SIM PIN)

        def _send(self, status, obj):
            body = json.dumps(strip_secrets(obj), ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path == "/health":
                return self._send(200, {"ok": True, "link_open": hub.mux is not None})
            return self._send(404, {"ok": False, "message": "not found"})

        def do_POST(self):
            if self.path != "/ctrl":
                return self._send(404, {"ok": False, "message": "not found"})
            try:
                n = int(self.headers.get("Content-Length") or 0)
                obj = json.loads(self.rfile.read(n).decode("utf-8") or "{}") if n < 65536 else None
            except Exception:
                return self._send(400, {"ok": False, "message": "JSON khong hop le"})
            clean, err = validate_ctrl_command(obj)
            if err:
                return self._send(400, {"ok": False, "message": err})
            label = ctrl_frame_label(CTRL_CMD, json.dumps(clean).encode())
            res = hub.request(clean)
            print(f"[ctrl-b] {label} -> ok={res.get('ok') if isinstance(res, dict) else '?'}"
                  + (f" error={res.get('error')}" if isinstance(res, dict) and res.get("error") else ""), flush=True)
            return self._send(200, res)

    server = ThreadingHTTPServer(("127.0.0.1", port), CtrlHandler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True, name="ctrl-server").start()
    print(f"[ctrl-b] control server http://127.0.0.1:{server.server_address[1]}/ctrl", flush=True)
    return server


def main(argv=None):
    parser = argparse.ArgumentParser(description="Machine B runner: ESP32-S3 native USB <-> upstream")
    parser.add_argument("--port", help="serial port of the ESP32 native USB, e.g. /dev/cu.usbmodem1234561 or COM12 (default: auto VID 0x303A)")
    parser.add_argument("--tcp-port", type=int, help="connect to TEST2/sim_esp32_mqtt.py on this TCP port instead of USB")
    parser.add_argument("--tcp-host", default="127.0.0.1")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--mock", action="store_true", help="local fixed/echo reply (default)")
    mode.add_argument("--base-url", help="real upstream origin, e.g. https://api.anthropic.com (needs RELAY_API_KEY)")
    mode.add_argument("--agent", action="store_true", help="file-spool responder: wait for replies/<req_id>.txt")
    parser.add_argument("--spool-dir", default=str(DEFAULT_SPOOL), help="spool directory for --agent (default TEST2/spool)")
    parser.add_argument("--reply-timeout", type=float, default=180.0, help="--agent: seconds to wait for a reply file")
    parser.add_argument("--timeout", type=float, default=600.0)
    parser.add_argument("--ctrl-port", type=int, default=0,
                        help="localhost HTTP port for ESP32 Wi-Fi/SIM control (POST /ctrl); 0 = disabled")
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
        upstream = UpstreamTap(HttpxUpstream(args.timeout), args.base_url)
        base_url = args.base_url
        print(f"TEST2 B: upstream that {base_url}", flush=True)
    else:
        upstream = MockUpstream()
        base_url = "http://mock.local"
        api_key = "unused"
        print("TEST2 B: che do mock (khong goi API that, khong can RELAY_API_KEY)", flush=True)

    if args.ctrl_port:
        try:
            start_ctrl_server(args.ctrl_port)
        except OSError as exc:
            print(f"[ctrl-b] khong mo duoc cong dieu khien {args.ctrl_port}: {exc}", flush=True)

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
            port = normalize_serial_port(args.port) if args.port else wait_native_port()
            try:
                inner = open_serial(port)
            except Exception as exc:
                print(f"Khong mo duoc {port}: {exc}", flush=True)
                if args.port:
                    time.sleep(1)
                continue
            print(f"Mo {port}. Dang cho request tu may A qua EMQX/ESP32.", flush=True)
        mux = CtrlMuxLink(TapLink(inner, label="TCP" if args.tcp_port else "USB"))
        CTRL_HUB.set(mux, "TCP" if args.tcp_port else "USB")
        link = SyncLink(mux)
        try:
            serve(link, upstream, base_url, api_key)
            print("Link dong (ESP32/simulator ngat). Cho ket noi lai ...", flush=True)
        except Exception as exc:
            print(f"Link loi: {type(exc).__name__}: {exc}. Dong cong va cho ket noi lai ...", flush=True)
        finally:
            CTRL_HUB.clear(mux)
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
