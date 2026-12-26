"""In-memory link and upstream. The Windows app does not import this module."""


class MemoryLink:
    def __init__(self):
        self.inbox = bytearray()
        self.outbox = bytearray()
        self._closed = False

    def close(self):
        self._closed = True

    @property
    def eof(self):
        return self._closed and not self.inbox

    def read(self, n: int) -> bytes:
        if not self.inbox:
            return b""
        take = bytes(self.inbox[:n])
        del self.inbox[:n]
        return take

    def write(self, data: bytes) -> None:
        self.outbox += data


class ScriptedUpstream:
    def __init__(self, status=200, headers=None, chunks=None):
        self.status = status
        self.headers = headers if headers is not None else [("content-type", "text/event-stream")]
        self.chunks = chunks if chunks is not None else []
        self.seen = []

    def exchange(self, method, url, headers, body, on_head, on_chunk):
        self.seen.append(
            {"method": method, "url": url, "headers": list(headers), "body": body}
        )
        on_head(self.status, list(self.headers))
        for chunk in self.chunks:
            on_chunk(chunk)
