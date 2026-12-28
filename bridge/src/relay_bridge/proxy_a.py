#!/usr/bin/env python3
"""Machine A: local HTTP/1.1 proxy that carries REL1 frames over EMQX (MQTT/TLS).

    curl / Claude Code --> http://127.0.0.1:8080 (this proxy)
        --> MQTT relay/<dev>/req --> EMQX --> ESP32 --> USB --> machine B (relay-bridge)
        <-- MQTT relay/<dev>/res <-- EMQX <-- ESP32 <-- USB <-- machine B

Frame layout and metadata JSON are exactly what firmware/src/router.c sends and
relay_bridge.session expects:
    REQ_META  {"method":..,"path":..,"query":..,"headers":[[name,value],..]}
    REQ_CHUNK body bytes (<= 4096 each), REQ_END
    RESP_META {"status":..,"headers":[[name,value],..]}, RESP_CHUNK, RESP_END
    ERROR     flags bit0 = timeout (-> 504), otherwise 502
"""

import argparse
import json
import socket
import socketserver
import sys
import threading
import time
import uuid
from urllib.parse import urlsplit


from relay_bridge.frame_codec import (  # noqa: E402
    CHUNK_MAX,
    ERROR,
    REQ_CHUNK,
    REQ_END,
    REQ_META,
    RESP_CHUNK,
    RESP_END,
    RESP_META,
    FrameFeed,
    encode,
)
from relay_bridge.mqtt_common import (  # noqa: E402
    Batcher,
    add_mqtt_args,
    load_env,
    make_client,
    reason_failed,
    topics,
)

_FLOW_NAMES = {REQ_META: "REQ_META", REQ_CHUNK: "REQ_CHUNK", REQ_END: "REQ_END",
               RESP_META: "RESP_META", RESP_CHUNK: "RESP_CHUNK", RESP_END: "RESP_END", ERROR: "ERROR"}


def flow_frames(data: bytes):
    """Best-effort list of complete REL1 frames inside one MQTT payload (never raises)."""
    import struct

    out = []
    pos = 0
    try:
        while pos + 16 <= len(data) and len(out) < 12:
            magic, version, type_id, flags, req_id, length = struct.unpack_from("<IBBHII", data, pos)
            if magic != 0x314C4552 or version != 1:
                break
            out.append(f"{_FLOW_NAMES.get(type_id, type_id)}#{req_id}")
            pos += 16 + length
    except Exception:
        pass
    return out


def flow_log(text):
    print(f"[flow:a_emqx] {text}", flush=True)


# Bytes per MQTT publish toward EMQX (at most ~8 publishes/s). The ESP32-S3 firmware now
# uses esp-mqtt buffer.size = 32768; 30 KiB leaves ~2 KiB headroom for the MQTT topic +
# fixed header so each publish fits in one unfragmented receive buffer.
BATCH_BYTES = 30 * 1024
BODY_MAX = 20 * 1024 * 1024  # 20 MiB: several base64 Retina screenshots + system prompt/tools
HEAD_MAX = 64 * 1024

_REASONS = {
    200: "OK", 201: "Created", 202: "Accepted", 204: "No Content", 206: "Partial Content",
    301: "Moved Permanently", 302: "Found", 304: "Not Modified", 307: "Temporary Redirect",
    308: "Permanent Redirect", 400: "Bad Request", 401: "Unauthorized", 403: "Forbidden",
    404: "Not Found", 405: "Method Not Allowed", 408: "Request Timeout", 409: "Conflict",
    413: "Payload Too Large", 429: "Too Many Requests", 500: "Internal Server Error",
    502: "Bad Gateway", 503: "Service Unavailable", 504: "Gateway Timeout", 529: "Overloaded",
}
_RESP_HOP = {"connection", "keep-alive", "transfer-encoding", "te", "trailer", "upgrade",
             "proxy-connection", "content-length"}
_NO_BODY_STATUS = lambda s: s in (204, 304) or 100 <= s < 200


# ---------------------------------------------------------------- image compression
# Claude downsizes images to a long edge of ~1568 px anyway, so shrinking large
# base64 images here (and re-encoding as JPEG) cuts the bytes pushed through
# EMQX -> ESP32 -> USB a lot without losing anything the model would see.
IMAGE_MAX_DIM = 1568
IMAGE_QUALITY = 85
IMAGE_MIN_BYTES = 100 * 1024


def _is_messages_path(path: str) -> bool:
    p = path.rstrip("/")
    return p.endswith("/v1/messages") or p.endswith("/messages")


def _flatten_to_rgb(img):
    from PIL import Image

    has_alpha = img.mode in ("RGBA", "LA", "PA") or (img.mode == "P" and "transparency" in img.info)
    if has_alpha:
        rgba = img.convert("RGBA")
        bg = Image.new("RGB", rgba.size, (255, 255, 255))
        bg.paste(rgba, mask=rgba.getchannel("A"))
        return bg
    if img.mode != "RGB":
        return img.convert("RGB")
    return img


def _compress_one(block, max_dim, quality, min_bytes, notes):
    """Rewrite one image block in place if a smaller JPEG can be made. Returns True if changed."""
    import base64
    import io

    from PIL import Image

    if not isinstance(block, dict) or block.get("type") != "image":
        return False
    src = block.get("source")
    if not isinstance(src, dict) or src.get("type") != "base64" or not isinstance(src.get("data"), str):
        return False
    try:
        raw = base64.b64decode(src["data"], validate=False)
    except Exception:
        return False
    if not raw:
        return False
    try:
        img = Image.open(io.BytesIO(raw))
        w, h = img.size
        fmt = (img.format or "?").upper()
        if len(raw) < min_bytes and max(w, h) <= max_dim:
            return False
        img.load()
    except Exception:
        return False
    try:
        out = img
        if max(w, h) > max_dim:
            scale = max_dim / float(max(w, h))
            nw, nh = max(1, round(w * scale)), max(1, round(h * scale))
            out = img.resize((nw, nh), Image.Resampling.LANCZOS)
        out = _flatten_to_rgb(out)
        buf = io.BytesIO()
        out.save(buf, format="JPEG", quality=quality, optimize=True)
        jpg = buf.getvalue()
    except Exception:
        return False
    if len(jpg) >= len(raw):
        return False
    src["data"] = base64.b64encode(jpg).decode("ascii")
    src["media_type"] = "image/jpeg"
    notes.append(f"{w}x{h} {fmt} {len(raw) // 1024} KB -> {out.size[0]}x{out.size[1]} JPEG {len(jpg) // 1024} KB")
    return True


def _iter_image_blocks(doc):
    msgs = doc.get("messages") if isinstance(doc, dict) else None
    if not isinstance(msgs, list):
        return
    for msg in msgs:
        content = msg.get("content") if isinstance(msg, dict) else None
        if not isinstance(content, list):
            continue
        for block in content:
            yield block
            if isinstance(block, dict) and block.get("type") == "tool_result" and isinstance(block.get("content"), list):
                for inner in block["content"]:
                    yield inner


def compress_anthropic_images(body: bytes, max_dim: int = IMAGE_MAX_DIM, quality: int = IMAGE_QUALITY,
                              min_bytes: int = IMAGE_MIN_BYTES, notes=None) -> bytes:
    """Shrink large base64 images in a /v1/messages JSON body. Never raises; returns body unchanged on any problem."""
    try:
        import PIL  # noqa: F401
    except Exception:
        return body
    try:
        if not body or b'"image"' not in body:
            return body
        doc = json.loads(body.decode("utf-8"))
        if not isinstance(doc, dict):
            return body
        found = [] if notes is None else notes
        changed = False
        for block in _iter_image_blocks(doc):
            try:
                if _compress_one(block, max_dim, quality, min_bytes, found):
                    changed = True
            except Exception:
                continue
        if not changed:
            return body
        return json.dumps(doc, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    except Exception:
        return body


class HttpError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status
        self.message = message


class ClientGone(Exception):
    pass


class Conn:
    """Buffered reader over one client socket."""

    def __init__(self, sock):
        self.sock = sock
        self.buf = bytearray()

    def _fill(self):
        data = self.sock.recv(65536)
        if not data:
            raise EOFError
        self.buf += data

    def read_line(self, limit=HEAD_MAX):
        while True:
            at = self.buf.find(b"\r\n")
            if at >= 0:
                line = bytes(self.buf[:at])
                del self.buf[: at + 2]
                return line
            if len(self.buf) > limit:
                raise HttpError(431, "header too large")
            self._fill()

    def read_exact(self, n):
        while len(self.buf) < n:
            self._fill()
        data = bytes(self.buf[:n])
        del self.buf[:n]
        return data

    def read_head(self):
        while True:
            at = self.buf.find(b"\r\n\r\n")
            if at >= 0:
                head = bytes(self.buf[:at])
                del self.buf[: at + 4]
                return head
            if len(self.buf) > HEAD_MAX:
                raise HttpError(431, "header too large")
            self._fill()


def parse_head(head: bytes):
    lines = head.split(b"\r\n")
    parts = lines[0].decode("latin-1").split(" ")
    if len(parts) != 3 or not parts[2].startswith("HTTP/1."):
        raise HttpError(400, "bad request line")
    method, target, version = parts
    headers = []
    for line in lines[1:]:
        if not line:
            continue
        if line[:1] in (b" ", b"\t"):
            raise HttpError(400, "folded header")
        name, sep, value = line.partition(b":")
        if not sep or not name.strip():
            raise HttpError(400, "bad header")
        headers.append((name.decode("latin-1").strip(), value.decode("latin-1").strip()))
    return method, target, version, headers


def split_target(target: str):
    if target.startswith("http://") or target.startswith("https://"):
        u = urlsplit(target)
        path = u.path or "/"
        query = u.query
    else:
        path, _, query = target.partition("?")
    if path == "*":
        return path, query
    if not path.startswith("/") or path.startswith("//"):
        raise HttpError(400, "bad target")
    return path, query


def read_body(conn: Conn, method, headers, version):
    te = [v.lower() for n, v in headers if n.lower() == "transfer-encoding"]
    cls = [v for n, v in headers if n.lower() == "content-length"]
    expect = [v.lower() for n, v in headers if n.lower() == "expect"]
    chunked = bool(te) and "chunked" in te[-1]
    if expect and "100-continue" in expect[-1]:
        conn.sock.sendall(b"HTTP/1.1 100 Continue\r\n\r\n")
    body = bytearray()
    if chunked:
        while True:
            line = conn.read_line()
            size_text = line.split(b";", 1)[0].strip()
            try:
                size = int(size_text, 16)
            except ValueError:
                raise HttpError(400, "bad chunk size")
            if size < 0:
                raise HttpError(400, "bad chunk size")
            if size == 0:
                while conn.read_line():  # trailers
                    pass
                break
            if len(body) + size > BODY_MAX:
                raise HttpError(413, "body too large")
            body += conn.read_exact(size)
            if conn.read_exact(2) != b"\r\n":
                raise HttpError(400, "bad chunk end")
    elif cls:
        try:
            length = int(cls[0])
        except ValueError:
            raise HttpError(400, "bad content-length")
        if length < 0:
            raise HttpError(400, "bad content-length")
        if length > BODY_MAX:
            raise HttpError(413, "body too large")
        body += conn.read_exact(length)
    return bytes(body)


class Pending:
    def __init__(self):
        self.cv = threading.Condition()
        self.events = []
        self.done = False


class CtrlFrameFilter:
    """Drops REL1 control frames (type 8 CTRL_CMD / type 9 CTRL_STATUS) from the res stream.

    Only relevant while the ESP32 still runs firmware that forwards B's control commands to EMQX;
    without this, proxy_a would treat type 8 as a bad frame and fail in-flight requests.
    Holds back a partial header/frame until it can tell whether it is a control frame.
    """

    def __init__(self):
        self.buf = bytearray()
        self.pass_left = 0
        self.drop_left = 0
        self.dropped = 0

    def feed(self, data: bytes) -> bytes:
        import struct

        buf = self.buf
        buf += data
        out = bytearray()
        while buf:
            if self.pass_left:
                take = min(len(buf), self.pass_left)
                out += buf[:take]
                del buf[:take]
                self.pass_left -= take
                continue
            if self.drop_left:
                take = min(len(buf), self.drop_left)
                del buf[:take]
                self.drop_left -= take
                continue
            if len(buf) < 16:
                if len(buf) < 4 and b"REL1".startswith(bytes(buf)):
                    break
                if len(buf) >= 4 and bytes(buf[:4]) == b"REL1":
                    break
                out.append(buf[0])
                del buf[0]
                continue
            magic, version, type_id, flags, req_id, length = struct.unpack_from("<IBBHII", buf)
            if magic != 0x314C4552 or version != 1 or length > 65536:
                out.append(buf[0])
                del buf[0]
                continue
            total = 16 + length
            if type_id in (8, 9):
                if len(buf) < total:
                    self.drop_left = total - len(buf)
                    buf.clear()
                else:
                    del buf[:total]
                self.dropped += 1
                continue
            avail = min(len(buf), total)
            out += buf[:avail]
            del buf[:avail]
            self.pass_left = total - avail
        return bytes(out)


class Relay:
    """MQTT side: publishes batched REL1 bytes to req, routes res frames by req_id."""

    def __init__(self, client, device_id, batch_bytes=BATCH_BYTES, batch_window=0.120):
        self.client = client
        self.req_topic, self.res_topic = topics(device_id)
        self.connected = threading.Event()
        self.subscribed = threading.Event()
        self.feed = FrameFeed()
        self.ctrl_filter = CtrlFrameFilter()
        self.feed_lock = threading.Lock()
        self.pending = {}
        self.pending_lock = threading.Lock()
        self._next_id = 0
        self._id_lock = threading.Lock()
        self.batcher = Batcher(self._publish, max_bytes=batch_bytes, window_s=batch_window,
                               min_interval_s=batch_window, name="proxy-a-batcher")
        client.on_connect = self._on_connect
        client.on_disconnect = self._on_disconnect
        client.on_message = self._on_message
        client.on_subscribe = self._on_subscribe

    # --- MQTT callbacks (paho v1 and v2 signatures both fit *args) ---
    def _on_connect(self, client, userdata, flags, reason_code, *args):
        if reason_failed(reason_code):
            print(f"[proxy-a] MQTT connect refused: {reason_code}", flush=True)
            return
        self.connected.set()
        client.subscribe(self.res_topic, qos=1)
        print(f"[proxy-a] MQTT connected, subscribing {self.res_topic}", flush=True)

    def _on_subscribe(self, client, userdata, mid, *args):
        self.subscribed.set()
        print("[proxy-a] subscribed", flush=True)

    def _on_disconnect(self, client, userdata, *args):
        self.connected.clear()
        self.subscribed.clear()
        print("[proxy-a] MQTT disconnected", flush=True)
        self.fail_all(b"mqtt disconnected")

    def _publish(self, data: bytes):
        frames = flow_frames(data)
        flow_log(f"-> EMQX req: {len(data)} bytes" + (f" [{', '.join(frames)}]" if frames else ""))
        info = self.client.publish(self.req_topic, data, qos=1)
        if getattr(info, "rc", 0) != 0:
            print(f"[proxy-a] publish rc={info.rc}", flush=True)

    def _on_message(self, client, userdata, msg):
        payload = bytes(msg.payload)
        summary = flow_frames(payload)
        flow_log(f"<- EMQX res: {len(payload)} bytes" + (f" [{', '.join(summary)}]" if summary else ""))
        frames = []
        with self.feed_lock:
            try:
                self.feed.push(self.ctrl_filter.feed(bytes(msg.payload)), frames.append)
            except ValueError as exc:
                print(f"[proxy-a] bad frame stream from res topic: {exc}; resetting decoder", flush=True)
                self.feed = FrameFeed()
                self.ctrl_filter = CtrlFrameFilter()
                self.fail_all(b"bad frame stream")
                return
        for frame in frames:
            with self.pending_lock:
                p = self.pending.get(frame.req_id)
            if p is None:
                continue
            with p.cv:
                p.events.append(frame)
                if frame.type in (RESP_END, ERROR):
                    p.done = True
                p.cv.notify_all()

    def fail_all(self, reason: bytes):
        with self.pending_lock:
            items = list(self.pending.values())
        for p in items:
            with p.cv:
                if not p.done:
                    p.events.append(_Err(reason))
                    p.done = True
                    p.cv.notify_all()

    def new_id(self):
        with self._id_lock:
            self._next_id = (self._next_id % 0xFFFFFFFE) + 1
            return self._next_id

    def start_request(self, req_id):
        p = Pending()
        with self.pending_lock:
            self.pending[req_id] = p
        return p

    def finish_request(self, req_id):
        with self.pending_lock:
            self.pending.pop(req_id, None)

    def send_request(self, req_id, method, path, query, headers, body):
        meta = json.dumps(
            {"method": method, "path": path, "query": query,
             "headers": [[n, v] for n, v in headers]},
            separators=(",", ":"), ensure_ascii=False,
        ).encode("utf-8")
        out = bytearray(encode(REQ_META, 0, req_id, meta))
        for off in range(0, len(body), CHUNK_MAX):
            out += encode(REQ_CHUNK, 0, req_id, body[off: off + CHUNK_MAX])
        out += encode(REQ_END, 0, req_id)
        self.batcher.send(bytes(out))

    def abort_request(self, req_id):
        self.batcher.send(encode(ERROR, 0, req_id, b"client closed"))


class _Err:
    """Local error injected when the MQTT link drops."""
    type = ERROR
    flags = 0

    def __init__(self, payload):
        self.payload = payload
        self.req_id = 0


def _status_line(status):
    return f"HTTP/1.1 {status} {_REASONS.get(status, 'Status')}\r\n".encode("latin-1")


def send_simple(sock, status, message, close=True):
    body = (message + "\n").encode()
    head = _status_line(status)
    head += b"Content-Type: text/plain; charset=utf-8\r\n"
    head += f"Content-Length: {len(body)}\r\n".encode()
    head += b"Connection: close\r\n\r\n" if close else b"\r\n"
    try:
        sock.sendall(head + body)
    except OSError:
        pass


class ProxyHandler(socketserver.BaseRequestHandler):
    def handle(self):
        relay: Relay = self.server.relay
        sock = self.request
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        conn = Conn(sock)
        while True:
            try:
                head = conn.read_head()
            except EOFError:
                return
            except HttpError as exc:
                send_simple(sock, exc.status, exc.message)
                return
            except OSError:
                return
            try:
                method, target, version, headers = parse_head(head)
                path, query = split_target(target)
                body = read_body(conn, method, headers, version)
                if method.upper() == "POST" and body and _is_messages_path(path) \
                        and getattr(self.server, "compress_images", True):
                    notes = []
                    new_body = compress_anthropic_images(
                        body, self.server.image_max_dim, self.server.image_quality, notes=notes)
                    if new_body is not body:
                        headers = [(n, str(len(new_body)) if n.lower() == "content-length" else v)
                                   for n, v in headers]
                        msg = (f"nen anh: body {len(body) // 1024} KB -> {len(new_body) // 1024} KB ("
                               + "; ".join(notes) + ")")
                        print(f"[proxy-a] {msg}", flush=True)
                        flow_log(msg)
                        body = new_body
            except HttpError as exc:
                send_simple(sock, exc.status, exc.message)
                return
            except EOFError:
                return
            except OSError:
                return
            close = version == "HTTP/1.0" or any(
                n.lower() == "connection" and "close" in v.lower() for n, v in headers)
            keep = self.serve_one(relay, sock, method, path, query, headers, body, close)
            if not keep:
                return

    def serve_one(self, relay, sock, method, path, query, headers, body, close):
        # One concise line per request so external curl / Claude Code calls show up in logs.
        t0 = time.monotonic()
        outcome = ["-"]
        target0 = path + ("?" + query if query else "")
        flow_log(f"-> HTTP {method} {target0} tu A ({len(body)} bytes body)")
        try:
            return self._serve_one(relay, sock, method, path, query, headers, body, close, outcome)
        finally:
            target = path + ("?" + query if query else "")
            ms = int((time.monotonic() - t0) * 1000)
            print(f"[proxy-a] {method} {target} -> {outcome[0]} ({ms} ms)", flush=True)
            flow_log(f"<- HTTP {outcome[0]} ({ms} ms) {method} {target}")

    def _serve_one(self, relay, sock, method, path, query, headers, body, close, outcome):
        if not relay.connected.is_set():
            outcome[0] = "502"
            send_simple(sock, 502, "relay: MQTT broker not connected")
            return False
        req_id = relay.new_id()
        p = relay.start_request(req_id)
        started = False
        no_body = method.upper() == "HEAD"
        deadline = time.monotonic() + self.server.response_timeout
        try:
            relay.send_request(req_id, method, path, query, headers, body)
            while True:
                with p.cv:
                    while not p.events:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            break
                        p.cv.wait(min(remaining, 1.0))
                    events = p.events[:]
                    del p.events[:]
                if not events:
                    if time.monotonic() >= deadline:
                        if not started:
                            outcome[0] = "504"
                            send_simple(sock, 504, "relay: timeout waiting for machine B")
                        return False
                    continue
                for frame in events:
                    if frame.type == RESP_META:
                        if started:
                            continue
                        try:
                            meta = json.loads(frame.payload.decode("utf-8"))
                            status = int(meta["status"])
                            outcome[0] = str(status)
                            resp_headers = meta.get("headers") or []
                        except Exception:
                            outcome[0] = "502"
                            send_simple(sock, 502, "relay: bad response metadata")
                            return False
                        out = bytearray(_status_line(status))
                        for pair in resp_headers:
                            name, value = str(pair[0]), str(pair[1])
                            if name.lower() in _RESP_HOP:
                                continue
                            out += f"{name}: {value}\r\n".encode("latin-1", "replace")
                        if _NO_BODY_STATUS(status):
                            no_body = True
                            out += b"\r\n"
                        else:
                            out += b"Transfer-Encoding: chunked\r\n"
                            out += b"Connection: close\r\n\r\n" if close else b"\r\n"
                        sock.sendall(bytes(out))
                        started = True
                        if _NO_BODY_STATUS(status):
                            no_body = True
                    elif frame.type == RESP_CHUNK:
                        if not started:
                            outcome[0] = "502"
                            send_simple(sock, 502, "relay: chunk before response metadata")
                            return False
                        if frame.payload and not no_body:
                            sock.sendall(b"%x\r\n" % len(frame.payload) + frame.payload + b"\r\n")
                    elif frame.type == RESP_END:
                        if not started:
                            outcome[0] = "502"
                            send_simple(sock, 502, "relay: end before response metadata")
                            return False
                        if not no_body:
                            sock.sendall(b"0\r\n\r\n")
                        return not close
                    elif frame.type == ERROR:
                        status = 504 if (frame.flags & 1) else 502
                        if not started:
                            outcome[0] = str(status)
                            send_simple(sock, status, "relay: " + frame.payload.decode("utf-8", "replace"))
                        return False
        except OSError:
            outcome[0] = f"{outcome[0]} (client ngat)" if outcome[0] != "-" else "client ngat"
            relay.abort_request(req_id)
            return False
        finally:
            relay.finish_request(req_id)


class ProxyServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, addr, relay, response_timeout=600.0, compress_images=True,
                 image_max_dim=IMAGE_MAX_DIM, image_quality=IMAGE_QUALITY):
        super().__init__(addr, ProxyHandler)
        self.relay = relay
        self.response_timeout = response_timeout
        self.compress_images = compress_images
        self.image_max_dim = image_max_dim
        self.image_quality = image_quality


def build_parser():
    parser = argparse.ArgumentParser(description="Machine A local HTTP proxy over EMQX")
    parser.add_argument("--listen", default="127.0.0.1:8080")
    add_mqtt_args(parser)
    parser.add_argument("--batch-ms", type=float, default=120.0)
    parser.add_argument("--batch-bytes", type=int, default=BATCH_BYTES)
    parser.add_argument("--response-timeout", type=float, default=600.0)
    parser.add_argument("--client-id", default=None)
    parser.add_argument("--no-compress-images", action="store_true",
                        help="forward base64 images unchanged (default: shrink large images to JPEG)")
    parser.add_argument("--image-max-dim", type=int, default=IMAGE_MAX_DIM)
    parser.add_argument("--image-quality", type=int, default=IMAGE_QUALITY)
    return parser


def main(argv=None):
    load_env()
    args = build_parser().parse_args(argv)
    if not args.broker:
        sys.exit("missing --broker (or EMQX_HOST in .env / TEST2/.env)")
    host, _, port_text = args.listen.rpartition(":")
    client_id = args.client_id or f"relay-a-{args.device_id}-{uuid.uuid4().hex[:6]}"
    client = make_client(client_id, tls=args.tls, username=args.username, password=args.password)
    relay = Relay(client, args.device_id, batch_bytes=args.batch_bytes, batch_window=args.batch_ms / 1000.0)
    client.connect(args.broker, args.port, keepalive=60)
    client.loop_start()
    server = ProxyServer((host or "127.0.0.1", int(port_text)), relay, args.response_timeout,
                         compress_images=not args.no_compress_images,
                         image_max_dim=args.image_max_dim, image_quality=args.image_quality)
    print(f"[proxy-a] listening on http://{host}:{port_text}  broker={args.broker}:{args.port} "
          f"tls={args.tls} req={relay.req_topic} res={relay.res_topic} "
          f"compress_images={server.compress_images}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        relay.batcher.close()
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()
