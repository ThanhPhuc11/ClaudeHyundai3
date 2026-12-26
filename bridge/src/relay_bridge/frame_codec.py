"""USB frame codec. Layout matches contract/build_vectors.py."""

import struct

MAGIC = 0x314C4552
HEADER = struct.Struct("<IBBHII")
HEADER_SIZE = 16
CHUNK_MAX = 4096
META_MAX = 16384

REQ_META = 1
REQ_CHUNK = 2
REQ_END = 3
RESP_META = 4
RESP_CHUNK = 5
RESP_END = 6
ERROR = 7


class Frame:
    def __init__(self, type: int, flags: int, req_id: int, payload: bytes):
        self.type = type
        self.flags = flags
        self.req_id = req_id
        self.payload = payload


def payload_ok(type_id: int, length: int) -> bool:
    if type_id in (REQ_CHUNK, RESP_CHUNK):
        return length <= CHUNK_MAX
    if type_id in (REQ_END, RESP_END):
        return length == 0
    if type_id in (REQ_META, RESP_META, ERROR):
        return length <= META_MAX
    return False


def encode(type_id: int, flags: int, req_id: int, payload: bytes = b"") -> bytes:
    if not payload_ok(type_id, len(payload)):
        raise ValueError("bad payload")
    return HEADER.pack(MAGIC, 1, type_id, flags, req_id, len(payload)) + payload


class FrameFeed:
    def __init__(self):
        self.buf = bytearray()
        self.failed = False

    def push(self, data: bytes, on_frame) -> None:
        if self.failed:
            raise ValueError("failed")
        self.buf += data
        while True:
            if len(self.buf) < HEADER_SIZE:
                return
            magic, version, type_id, flags, req_id, length = HEADER.unpack_from(self.buf)
            if magic != MAGIC or version != 1 or not payload_ok(type_id, length):
                self.failed = True
                self.buf.clear()
                raise ValueError("bad frame")
            total = HEADER_SIZE + length
            if len(self.buf) < total:
                return
            payload = bytes(self.buf[HEADER_SIZE:total])
            del self.buf[:total]
            on_frame(Frame(type_id, flags, req_id, payload))
