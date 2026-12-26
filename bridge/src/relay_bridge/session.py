"""Turn link frames into one upstream exchange and write the response back."""

import json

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

BODY_MAX = 1024 * 1024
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


def _write_frame(link, type_id, flags, req_id, payload: bytes):
    link.write(encode(type_id, flags, req_id, payload))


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


def _run_upstream(link, upstream, base_url, api_key, req_id, slot):
    if len(slot.body) > BODY_MAX:
        _write_frame(link, ERROR, 0, req_id, b"body too large")
        return
    try:
        url = build_url(base_url, slot.path, slot.query)
        headers = apply_key(slot.headers, api_key)

        def on_head(status, resp_headers):
            payload = json.dumps(
                {"status": status, "headers": _response_headers(resp_headers)},
                separators=(",", ":"),
            ).encode()
            _write_frame(link, RESP_META, 0, req_id, payload)

        def on_chunk(chunk: bytes):
            for part in _split_chunks(chunk):
                _write_frame(link, RESP_CHUNK, 0, req_id, part)

        upstream.exchange(slot.method, url, headers, bytes(slot.body), on_head, on_chunk)
        _write_frame(link, RESP_END, 0, req_id, b"")
    except TimeoutError:
        _write_frame(link, ERROR, 1, req_id, b"timeout")
    except Exception as exc:
        name = type(exc).__name__
        flags = 1 if "Timeout" in name else 0
        _write_frame(link, ERROR, flags, req_id, b"upstream failed")


def serve(link, upstream, base_url: str, api_key: str) -> None:
    feed = FrameFeed()
    slots = {}

    def on_frame(frame):
        slot = slots.setdefault(frame.req_id, _Slot())
        if frame.type == REQ_META:
            meta = json.loads(frame.payload.decode())
            slot.method = meta["method"]
            slot.path = meta["path"]
            slot.query = meta.get("query") or ""
            slot.headers = [(pair[0], pair[1]) for pair in meta.get("headers", [])]
            slot.body.clear()
        elif frame.type == REQ_CHUNK:
            slot.body += frame.payload
        elif frame.type == REQ_END:
            _run_upstream(link, upstream, base_url, api_key, frame.req_id, slot)
            slots.pop(frame.req_id, None)
        elif frame.type == ERROR:
            slots.pop(frame.req_id, None)

    while True:
        data = link.read(4096)
        if not data:
            if link.eof:
                return
            continue
        feed.push(data, on_frame)
