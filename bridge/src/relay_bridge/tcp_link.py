"""Stand-in for the USB byte stream when the device is the PC simulator."""

import socket


class TcpLink:
    def __init__(self, sock: socket.socket):
        self.sock = sock
        self._eof = False

    @classmethod
    def connect(cls, host: str, port: int, timeout: float = 5.0):
        sock = socket.create_connection((host, port), timeout=timeout)
        sock.settimeout(timeout)
        return cls(sock)

    def read(self, n: int) -> bytes:
        try:
            data = self.sock.recv(n)
        except socket.timeout:
            return b""
        if not data:
            self._eof = True
            return b""
        return data

    def write(self, data: bytes) -> None:
        self.sock.sendall(data)

    @property
    def eof(self) -> bool:
        return self._eof

    def close(self) -> None:
        self._eof = True
        self.sock.close()
