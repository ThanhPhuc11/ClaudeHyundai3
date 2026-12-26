"""Phone on the ESP32 WiFi, Mac Mini plays machine B, no internet.

Does not modify the relay modules. Plug the ESP32 native USB port into this Mac,
then run:

    .venv/bin/python TEST1/run.py

macOS only: ESPTOOL, ports(), wait_port(), wait_ready(), flash().
Windows must replace those. SerialLink, SyncLink, serve, and FixedReply stay.
"""

import glob
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BUILD = ROOT / "firmware" / "esp32" / "build"
# macOS: Python của ESP-IDF trên máy này. Trên Windows đổi thành
# python.exe trong %USERPROFILE%\.espressif\python_env\idf5.4_*\Scripts\
# sau khi chạy export.ps1. Vẫn gọi: python -m esptool ...
ESPTOOL = Path(
    "/Users/phucmt/.espressif/python_env/idf5.4_py3.14_env/bin/python"
)
sys.path.insert(0, str(ROOT / "bridge" / "src"))

from relay_bridge.serial_link import SerialLink  # noqa: E402
from relay_bridge.session import serve  # noqa: E402
from relay_bridge.sync_link import SyncLink  # noqa: E402

BODY = (
    "TEST1 ok\n"
    "Dien thoai da toi ESP32. Mac Mini tra loi, khong qua internet.\n"
).encode()


class FixedReply:
    def exchange(self, method, url, headers, body, on_head, on_chunk):
        print(f"phone -> {method} {url} ({len(body)} bytes)", flush=True)
        on_head(200, [("content-type", "text/plain; charset=utf-8")])
        on_chunk(BODY)


def ports():
    # macOS: cổng USB hiện là /dev/cu.usbmodem*.
    # Windows không có đường dẫn này. Liệt kê bằng serial.tools.list_ports
    # và lấy device dạng "COM5". COM10 trở lên phải mở bằng "\\\\.\\COM10".
    # Hai cổng trên mạch, đừng lấy nhầm:
    #   USB native (chạy TEST1, nhận frame): VID 0x303A, PID 0x4001, serial 123456
    #   UART nạp firmware (CH343): VID 0x1A86, product "USB Single Serial"
    return sorted(glob.glob("/dev/cu.usbmodem*"))


def wait_port(exclude=()):
    # macOS. Windows: chờ COM của USB native (VID 0x303A), không chờ UART.
    print("Cam cong USB ghi ESP32 vao Mac Mini. Dang doi /dev/cu.usbmodem ...", flush=True)
    while True:
        found = [p for p in ports() if p not in exclude]
        if found:
            return found[-1]
        time.sleep(0.5)


def flash(port):
    # macOS: esptool tự reset được khi cáp đang cắm cổng UART (CH343).
    # Không nạp qua cổng USB native đang chạy TinyUSB.
    # Windows: cùng lệnh esptool, nhưng -p là COM của UART (VID 0x1A86),
    # không phải COM của USB native. Giữ --flash_size detect. Board là 16MB.
    # idf.py có thể in dòng flash 2MB. Đừng dùng dòng đó.
    print(f"Nap firmware san co vao {port}", flush=True)
    cmd = [
        str(ESPTOOL),
        "-m",
        "esptool",
        "--chip",
        "esp32s3",
        "-p",
        port,
        "-b",
        "460800",
        "--before",
        "default_reset",
        "--after",
        "hard_reset",
        "write_flash",
        "--flash_mode",
        "dio",
        "--flash_freq",
        "80m",
        "--flash_size",
        "detect",
        "0x0",
        "bootloader/bootloader.bin",
        "0x8000",
        "partition_table/partition-table.bin",
        "0x10000",
        "relay.bin",
    ]
    subprocess.run(cmd, cwd=BUILD, check=True)


def wait_ready(previous):
    # macOS: sau khi nạp, /dev/cu.usbmodem* biến mất rồi hiện tên mới.
    # Windows: số COM của cổng UART thường giữ nguyên, không chờ nó biến mất.
    deadline = time.time() + 8
    while time.time() < deadline and previous in ports():
        time.sleep(0.2)
    return wait_port()


def open_link(port):
    last = None
    for _ in range(20):
        try:
            return SerialLink(port)
        except Exception as exc:
            last = exc
            time.sleep(0.5)
    raise last


def main():
    print(
        "\n".join(
            [
                "TEST1",
                "1. Script nay nap firmware roi mo cau noi USB.",
                "2. Dien thoai vao WiFi relay-ap, mat khau relay-bridge.",
                "3. Mo Chrome, vao http://192.168.4.1/",
                "4. Trang phai hien dong chu TEST1 ok.",
                "Dien thoai khong can internet. Mac khong goi API ngoai.",
                "",
            ]
        ),
        flush=True,
    )
    # macOS script này nạp và mở cùng một cổng nó tìm thấy.
    # Trên Windows phải tách hai cổng: flash(COM của UART), rồi
    # open_link(COM của USB native). Cắm nhầm UART thì nạp được nhưng
    # điện thoại không nhận TEST1 ok, vì frame đi cổng USB native.
    before = set(ports())
    port = wait_port()
    if port in before:
        print(f"Thay san {port}", flush=True)
    flash(port)
    port = wait_ready(port)
    print(f"Mo {port}. Cho dien thoai.", flush=True)
    link = SyncLink(open_link(port))
    try:
        serve(link, FixedReply(), "http://local.test", "unused")
    finally:
        link.close()


if __name__ == "__main__":
    main()
