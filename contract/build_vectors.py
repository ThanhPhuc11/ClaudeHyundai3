"""Build contract/vectors.json from the frame layout only.

Uses struct.pack, not either codec. Both codecs must match this file.
"""

import json
import struct
from pathlib import Path

MAGIC = 0x314C4552
HEADER = struct.Struct("<IBBHII")


def frame(typ: int, flags: int, req_id: int, payload: bytes) -> bytes:
    return HEADER.pack(MAGIC, 1, typ, flags, req_id, len(payload)) + payload


def hx(data: bytes) -> str:
    return data.hex()


def split3(data: bytes) -> list[str]:
    a = max(1, len(data) // 3)
    b = max(a + 1, (2 * len(data)) // 3)
    return [hx(data[:a]), hx(data[a:b]), hx(data[b:])]


req_end = frame(3, 0, 1, b"")
chunk = frame(2, 0, 7, b"hi")
meta = frame(1, 0, 4, b'{"method":"POST","path":"/v1/messages"}')
err = frame(7, 1, 9, b"timeout")
too_long = HEADER.pack(MAGIC, 1, 2, 0, 1, 20000)
bad = b"\x00" * 16
two = chunk + req_end

doc = {
    "encode": [
        {
            "name": "req_end",
            "type": 3,
            "flags": 0,
            "req_id": 1,
            "payload_hex": "",
            "bytes_hex": hx(req_end),
        },
        {
            "name": "req_chunk",
            "type": 2,
            "flags": 0,
            "req_id": 7,
            "payload_hex": "6869",
            "bytes_hex": hx(chunk),
        },
        {
            "name": "req_meta",
            "type": 1,
            "flags": 0,
            "req_id": 4,
            "payload_hex": hx(b'{"method":"POST","path":"/v1/messages"}'),
            "bytes_hex": hx(meta),
        },
        {
            "name": "error_timeout",
            "type": 7,
            "flags": 1,
            "req_id": 9,
            "payload_hex": hx(b"timeout"),
            "bytes_hex": hx(err),
        },
    ],
    "feed": [
        {
            "name": "split_three",
            "chunks_hex": split3(chunk),
            "ok": True,
            "frames": [{"type": 2, "flags": 0, "req_id": 7, "payload_hex": "6869"}],
        },
        {
            "name": "bad_magic",
            "chunks_hex": [hx(bad)],
            "ok": False,
            "frames": [],
        },
        {
            "name": "too_long",
            "chunks_hex": [hx(too_long)],
            "ok": False,
            "frames": [],
        },
        {
            "name": "two_ids",
            "chunks_hex": [hx(two[:10]), hx(two[10:])],
            "ok": True,
            "frames": [
                {"type": 2, "flags": 0, "req_id": 7, "payload_hex": "6869"},
                {"type": 3, "flags": 0, "req_id": 1, "payload_hex": ""},
            ],
        },
    ],
}

out = Path(__file__).with_name("vectors.json")
out.write_text(json.dumps(doc, indent=2) + "\n", encoding="utf-8")
print(out)
