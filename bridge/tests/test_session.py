import json

from relay_bridge.frame_codec import REQ_CHUNK, REQ_END, REQ_META, FrameFeed, encode
from relay_bridge.session import serve

from fakes import MemoryLink, ScriptedUpstream


def _meta(req_id, path):
    payload = json.dumps(
        {
            "method": "POST",
            "path": path,
            "query": "",
            "headers": [
                ["content-type", "application/json"],
                ["x-api-key", "dummy-from-a"],
            ],
        },
        separators=(",", ":"),
    ).encode()
    return encode(REQ_META, 0, req_id, payload)


def test_replaces_key_and_streams_three_chunks():
    link = MemoryLink()
    link.inbox += _meta(1, "/v1/messages")
    link.inbox += encode(REQ_CHUNK, 0, 1, b'{"n":1}')
    link.inbox += encode(REQ_END, 0, 1, b"")
    link.close()
    upstream = ScriptedUpstream(chunks=[b"data: a\n\n", b"data: b\n\n", b"data: c\n\n"])
    serve(link, upstream, "https://upstream.example", "real-key")

    assert upstream.seen[0]["url"] == "https://upstream.example/v1/messages"
    assert upstream.seen[0]["body"] == b'{"n":1}'
    sent = {name.lower(): value for name, value in upstream.seen[0]["headers"]}
    assert sent["x-api-key"] == "real-key"
    assert "dummy-from-a" not in sent.values()

    got = []
    feed = FrameFeed()
    feed.push(bytes(link.outbox), got.append)
    texts = [frame.payload for frame in got if frame.type == 5]
    assert texts == [b"data: a\n\n", b"data: b\n\n", b"data: c\n\n"]
    assert got[-1].type == 6
    assert got[0].type == 4


def test_upstream_error_status_is_forwarded():
    link = MemoryLink()
    link.inbox += _meta(1, "/v1/messages")
    link.inbox += encode(REQ_END, 0, 1, b"")
    link.close()
    upstream = ScriptedUpstream(
        status=403,
        headers=[("content-type", "text/plain")],
        chunks=[b"blocked"],
    )
    serve(link, upstream, "https://upstream.example", "real-key")
    got = []
    FrameFeed().push(bytes(link.outbox), got.append)
    meta = json.loads(got[0].payload)
    assert meta["status"] == 403
    assert [frame.payload for frame in got if frame.type == 5] == [b"blocked"]
    assert got[-1].type == 6


# ---------------------------------------------------------------- multi-threaded serve()

import threading
import time

from relay_bridge.frame_codec import ERROR, RESP_CHUNK, RESP_END, RESP_META


class LiveLink:
    """Thread-safe link that can be fed while serve() is running (unlike the finite MemoryLink)."""

    def __init__(self):
        self._in = bytearray()
        self._out = bytearray()
        self._cv = threading.Condition()
        self._closed = False

    def feed(self, data: bytes):
        with self._cv:
            self._in += data
            self._cv.notify_all()

    def close(self):
        with self._cv:
            self._closed = True
            self._cv.notify_all()

    @property
    def eof(self):
        with self._cv:
            return self._closed and not self._in

    def read(self, n: int) -> bytes:
        with self._cv:
            if not self._in and not self._closed:
                self._cv.wait(0.05)
            take = bytes(self._in[:n])
            del self._in[:n]
            return take

    def write(self, data: bytes) -> None:
        with self._cv:
            self._out += data

    def frames(self):
        with self._cv:
            raw = bytes(self._out)
        got = []
        FrameFeed().push(raw, got.append)  # raises on any interleaved/corrupt frame
        return got


def _request(req_id, path, body=b""):
    out = _meta(req_id, path)
    if body:
        out += encode(REQ_CHUNK, 0, req_id, body)
    return out + encode(REQ_END, 0, req_id, b"")


def _wait_until(pred, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(0.01)
    return False


def _start_serve(link, upstream):
    done = threading.Event()
    errors = []

    def run():
        try:
            serve(link, upstream, "https://upstream.example", "real-key")
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)
        finally:
            done.set()

    t = threading.Thread(target=run, daemon=True)
    t.start()
    return t, done, errors


def _ended(frames, req_id):
    return any(f.type == RESP_END and f.req_id == req_id for f in frames)


class PathUpstream:
    """Dispatches by URL path to per-request behaviour."""

    def __init__(self, handlers):
        self.handlers = handlers

    def exchange(self, method, url, headers, body, on_head, on_chunk):
        path = "/" + url.split("/", 3)[3] if url.count("/") >= 3 else "/"
        self.handlers[path](method, url, headers, body, on_head, on_chunk)


def test_no_head_of_line_blocking():
    release_1 = threading.Event()
    started_1 = threading.Event()

    def slow(method, url, headers, body, on_head, on_chunk):
        started_1.set()
        assert release_1.wait(10)
        on_head(200, [("content-type", "text/plain")])
        on_chunk(b"slow-1")

    def fast(method, url, headers, body, on_head, on_chunk):
        on_head(200, [("content-type", "text/plain")])
        on_chunk(b"fast-2")

    link = LiveLink()
    t, done, errors = _start_serve(link, PathUpstream({"/slow": slow, "/fast": fast}))
    try:
        link.feed(_request(1, "/slow"))
        assert started_1.wait(5)
        link.feed(_request(2, "/fast", b"{}"))
        assert _wait_until(lambda: _ended(link.frames(), 2)), "request 2 blocked behind request 1"
        frames = link.frames()
        assert not _ended(frames, 1)
        assert [f.type for f in frames if f.req_id == 2] == [RESP_META, RESP_CHUNK, RESP_END]
        assert [f.payload for f in frames if f.req_id == 2 and f.type == RESP_CHUNK] == [b"fast-2"]
        release_1.set()
        assert _wait_until(lambda: _ended(link.frames(), 1))
    finally:
        release_1.set()
        link.close()
    assert done.wait(5)
    t.join(5)
    assert not errors
    frames = link.frames()
    assert [f.payload for f in frames if f.req_id == 1 and f.type == RESP_CHUNK] == [b"slow-1"]


def test_concurrent_interleaved_streaming_no_corruption():
    n_chunks = 40
    big = b"x" * 3000
    barrier = threading.Barrier(2)

    def make(tag):
        def handler(method, url, headers, body, on_head, on_chunk):
            on_head(200, [("content-type", "application/octet-stream")])
            for i in range(n_chunks):
                barrier.wait(10)  # force the two streams to alternate writes
                on_chunk(tag + f"{i:03d}".encode() + big)
        return handler

    link = LiveLink()
    t, done, errors = _start_serve(link, PathUpstream({"/one": make(b"A"), "/two": make(b"B")}))
    try:
        link.feed(_request(11, "/one") + _request(12, "/two"))
        assert _wait_until(lambda: _ended(link.frames(), 11) and _ended(link.frames(), 12), 15)
    finally:
        link.close()
    assert done.wait(5)
    t.join(5)
    assert not errors
    frames = link.frames()  # FrameFeed raises if frames were interleaved mid-frame
    for req_id, tag in ((11, b"A"), (12, b"B")):
        mine = [f for f in frames if f.req_id == req_id]
        assert mine[0].type == RESP_META and mine[-1].type == RESP_END
        body = b"".join(f.payload for f in mine if f.type == RESP_CHUNK)
        assert body == b"".join(tag + f"{i:03d}".encode() + big for i in range(n_chunks))
    assert {f.req_id for f in frames} == {11, 12}


def test_cancel_via_incoming_error_stops_only_that_request():
    first_chunk = threading.Event()
    proceed = threading.Event()
    aborted = threading.Event()

    def streaming(method, url, headers, body, on_head, on_chunk):
        on_head(200, [("content-type", "text/event-stream")])
        on_chunk(b"data: 1\n\n")
        first_chunk.set()
        assert proceed.wait(10)
        try:
            for i in range(5):
                on_chunk(f"data: {i + 2}\n\n".encode())
        except Exception:
            aborted.set()
            raise
        on_chunk(b"data: never-canceled\n\n")

    def other(method, url, headers, body, on_head, on_chunk):
        on_head(200, [("content-type", "text/plain")])
        on_chunk(b"other-ok")

    link = LiveLink()
    t, done, errors = _start_serve(link, PathUpstream({"/stream": streaming, "/other": other}))
    try:
        link.feed(_request(1, "/stream"))
        assert first_chunk.wait(5)
        link.feed(encode(ERROR, 0, 1, b"client closed"))
        time.sleep(0.1)
        proceed.set()
        assert aborted.wait(5), "canceled stream kept emitting"
        link.feed(_request(2, "/other"))
        assert _wait_until(lambda: _ended(link.frames(), 2))
        time.sleep(0.1)
    finally:
        proceed.set()
        link.close()
    assert done.wait(5)
    t.join(5)
    assert not errors
    frames = link.frames()
    one = [f for f in frames if f.req_id == 1]
    assert [f.type for f in one] == [RESP_META, RESP_CHUNK]
    assert one[1].payload == b"data: 1\n\n"
    two = [f for f in frames if f.req_id == 2]
    assert [f.type for f in two] == [RESP_META, RESP_CHUNK, RESP_END]
    assert two[1].payload == b"other-ok"


def test_error_while_receiving_drops_partial_request():
    seen = []

    def handler(method, url, headers, body, on_head, on_chunk):
        seen.append(body)
        on_head(200, [])
        on_chunk(b"ok")

    link = LiveLink()
    t, done, errors = _start_serve(link, PathUpstream({"/p": handler, "/q": handler}))
    try:
        link.feed(_meta(5, "/p") + encode(REQ_CHUNK, 0, 5, b"partial"))
        link.feed(encode(ERROR, 0, 5, b"cancel"))
        time.sleep(0.1)
        # req_id 5 reused later starts from a clean slot
        link.feed(_request(5, "/q", b"fresh"))
        assert _wait_until(lambda: _ended(link.frames(), 5))
    finally:
        link.close()
    assert done.wait(5)
    assert not errors
    assert seen == [b"fresh"]
