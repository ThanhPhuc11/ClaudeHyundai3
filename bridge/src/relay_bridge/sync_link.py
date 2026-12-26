"""Drop bytes until the first frame magic. The codec itself stays strict."""

MAGIC = bytes.fromhex("52454c31")


class SyncLink:
    def __init__(self, inner):
        self.inner = inner
        self.pending = bytearray()
        self.synced = False

    def read(self, n: int) -> bytes:
        data = self.inner.read(n)
        if self.synced:
            return data
        self.pending += data
        at = self.pending.find(MAGIC)
        if at < 0:
            if len(self.pending) > 3:
                del self.pending[:-3]
            return b""
        self.synced = True
        out = bytes(self.pending[at:])
        self.pending.clear()
        return out

    def write(self, data: bytes) -> None:
        self.inner.write(data)

    @property
    def eof(self) -> bool:
        return self.inner.eof

    def close(self) -> None:
        self.inner.close()
