"""USB CDC shows up as a COM port. Baud is ignored by the native USB device."""

import serial


class SerialLink:
    def __init__(self, port: str):
        self.ser = serial.Serial(port, baudrate=115200, timeout=1)
        self._eof = False

    def read(self, n: int) -> bytes:
        data = self.ser.read(n)
        return data

    def write(self, data: bytes) -> None:
        self.ser.write(data)

    @property
    def eof(self) -> bool:
        return self._eof

    def close(self) -> None:
        self._eof = True
        self.ser.close()
