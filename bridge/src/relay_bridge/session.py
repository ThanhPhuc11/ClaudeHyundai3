"""Turn link frames into upstream exchanges and write the responses back.

Requests are dispatched concurrently: the reader loop only parses REL1 frames and
buffers each request per req_id; on REQ_END the finished request is handed to a
worker thread, so a slow upstream for one req_id never blocks the others.
"""

import json
import threading
from concurrent.futures import ThreadPoolExecutor

from relay_bridge.frame_codec import (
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
from relay_bridge.key_policy import apply as apply_key
from relay_bridge.url_map import build as build_url

BODY_MAX = 20 * 1024 * 1024  # 20 MiB, same cap as proxy_a
DEFAULT_MAX_WORKERS = 8
_HOP = {
    "connection",
    "keep-alive",
    "transfer-encoding",
    "te",
    "trailer",
    "upgrade",
    "proxy-connection",
    "content-length",
}


class _Slot:
    def __init__(self):
        self.method = "GET"
        self.path = "/"
        self.query = ""
        self.headers = []
        self.body = bytearray()


class _RequestCanceled(Exception):
    """Raised inside a worker when the client sent ERROR for this req_id."""


class _FrameWriter:
    """Serializes whole-frame writes so concurrent req_ids never interleave mid-frame."""

    def __init__(self, link):
        self._link = link
        self._lock = threading.Lock()

    def write_frame(self, type_id, flags, req_id, payload: bytes):
        data = encode(type_id, flags, req_id, payload)
        with self._lock:
            self._link.write(data)


def _response_headers(headers):
    kept = []
    for name, value in headers:
        if name.lower() in _HOP:
            continue
        kept.append([name, value])
    return kept


def _split_chunks(data: bytes):
    for off in range(0, len(data), CHUNK_MAX):
        yield data[off : off + CHUNK_MAX]


def _run_upstream(writer, upstream, base_url, api_key, req_id, slot, cancel):
    def check_canceled():
        if cancel.is_set():
            raise _RequestCanceled()

    try:
        check_canceled()
        if len(slot.body) > BODY_MAX:
            writer.write_frame(ERROR, 0, req_id, b"body too large")
            return
        url = build_url(base_url, slot.path, slot.query)
        headers = apply_key(slot.headers, api_key)

        def on_head(status, resp_headers):
            check_canceled()
            payload = json.dumps(
                {"status": status, "headers": _response_headers(resp_headers)},
                separators=(",", ":"),
            ).encode()
            writer.write_frame(RESP_META, 0, req_id, payload)

        def on_chunk(chunk: bytes):
            check_canceled()
            for part in _split_chunks(chunk):
                check_canceled()
                writer.write_frame(RESP_CHUNK, 0, req_id, part)

        upstream.exchange(slot.method, url, headers, bytes(slot.body), on_head, on_chunk)
        check_canceled()
        writer.write_frame(RESP_END, 0, req_id, b"")
    except _RequestCanceled:
        return
    except TimeoutError:
        if not cancel.is_set():
            writer.write_frame(ERROR, 1, req_id, b"timeout")
    except Exception as exc:
        if cancel.is_set():
            return
        name = type(exc).__name__
        flags = 1 if "Timeout" in name else 0
        writer.write_frame(ERROR, flags, req_id, b"upstream failed")


def serve(link, upstream, base_url: str, api_key: str, max_workers: int = DEFAULT_MAX_WORKERS) -> None:
    feed = FrameFeed()
    writer = _FrameWriter(link)
    inflight = {}  # req_id -> _Slot still receiving REQ_META/REQ_CHUNK
    cancels = {}  # req_id -> threading.Event for requests handed to a worker
    cancels_lock = threading.Lock()
    executor = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="relay-req")

    def worker(req_id, slot, cancel):
        try:
            _run_upstream(writer, upstream, base_url, api_key, req_id, slot, cancel)
        finally:
            with cancels_lock:
                if cancels.get(req_id) is cancel:
                    del cancels[req_id]

    def on_frame(frame):
        if frame.type == REQ_META:
            slot = inflight.setdefault(frame.req_id, _Slot())
            meta = json.loads(frame.payload.decode())
            slot.method = meta["method"]
            slot.path = meta["path"]
            slot.query = meta.get("query") or ""
            slot.headers = [(pair[0], pair[1]) for pair in meta.get("headers", [])]
            slot.body.clear()
        elif frame.type == REQ_CHUNK:
            slot = inflight.setdefault(frame.req_id, _Slot())
            slot.body += frame.payload
        elif frame.type == REQ_END:
            slot = inflight.pop(frame.req_id, None)
            if slot is None:
                slot = _Slot()
            cancel = threading.Event()
            with cancels_lock:
                cancels[frame.req_id] = cancel
            executor.submit(worker, frame.req_id, slot, cancel)
        elif frame.type == ERROR:
            inflight.pop(frame.req_id, None)
            with cancels_lock:
                cancel = cancels.get(frame.req_id)
            if cancel is not None:
                cancel.set()

    try:
        while True:
            data = link.read(4096)
            if not data:
                if link.eof:
                    return
                continue
            feed.push(data, on_frame)
    finally:
        # Let already-submitted requests finish writing their responses before returning.
        executor.shutdown(wait=True)
