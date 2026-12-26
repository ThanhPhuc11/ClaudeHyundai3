import json

from relay_bridge.frame_codec import REQ_END, REQ_META, FrameFeed, encode
from relay_bridge.session import serve
from relay_bridge.sync_link import SyncLink

from fakes import MemoryLink, ScriptedUpstream


def _request(req_id, path):
    payload = json.dumps(
        {"method": "GET", "path": path, "query": "", "headers": []},
        separators=(",", ":"),
    ).encode()
    return encode(REQ_META, 0, req_id, payload) + encode(REQ_END, 0, req_id, b"")


class _OneByte:
    def __init__(self, data: bytes):
        self.data = data
        self.i = 0
        self.outbox = bytearray()
        self._closed = False

    def read(self, n: int) -> bytes:
        if self.i >= len(self.data):
            return b""
        take = self.data[self.i : self.i + 1]
        self.i += 1
        return take

    def write(self, data: bytes) -> None:
        self.outbox += data

    @property
    def eof(self) -> bool:
        return self._closed or self.i >= len(self.data)

    def close(self) -> None:
        self._closed = True


def test_boot_log_before_magic_is_ignored():
    noise = b"ESP-ROM:esp32s3 rst:0x8 (TG1WDT_SYS_RST) Calling app_main()\n"
    link = MemoryLink()
    link.inbox += noise + _request(1, "/v1/messages")
    link.close()
    upstream = ScriptedUpstream(chunks=[b"ok"])
    serve(SyncLink(link), upstream, "https://upstream.example", "real-key")
    assert upstream.seen[0]["url"] == "https://upstream.example/v1/messages"
    got = []
    FrameFeed().push(bytes(link.outbox), got.append)
    assert got[0].type == 4
    assert json.loads(got[0].payload)["status"] == 200


def test_magic_split_across_reads_still_syncs():
    noise = b"I (368) main_task: Calling app_main()"
    raw = _OneByte(noise + _request(2, "/"))
    upstream = ScriptedUpstream(chunks=[b"z"])
    serve(SyncLink(raw), upstream, "https://upstream.example", "k")
    assert upstream.seen[0]["url"] == "https://upstream.example/"
    assert upstream.seen[0]["method"] == "GET"
