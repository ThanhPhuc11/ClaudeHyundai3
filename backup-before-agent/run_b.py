#!/usr/bin/env python3
"""TEST2 machine B on macOS: read REL1 frames from the ESP32 native USB (or the
step-2A simulator over TCP) and answer them.

    .venv/bin/python TEST2/run_b.py --mock                 # safe: fixed/echo reply, no API key
    .venv/bin/python TEST2/run_b.py --mock --tcp-port 9000 # step 2A, B side over TCP
    RELAY_API_KEY=... .venv/bin/python TEST2/run_b.py --base-url https://api.anthropic.com

Does not modify relay_bridge. Reuses SerialLink, TcpLink, SyncLink, serve, HttpxUpstream.
"""

import argparse
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bridge" / "src"))

from relay_bridge.session import serve  # noqa: E402
from relay_bridge.sync_link import SyncLink  # noqa: E402
from relay_bridge.tcp_link import TcpLink  # noqa: E402

NATIVE_VID = 0x303A  # ESP32-S3 native USB running TinyUSB (PID 0x4001)
UART_VID = 0x1A86    # CH343 UART port used only for flashing


def native_ports():
    from serial.tools import list_ports

    found = []
    for p in list_ports.comports():
        if p.vid == NATIVE_VID:
            found.append(p.device)
    return sorted(found)


def wait_native_port():
    print("Cho cong USB native cua ESP32-S3 (VID 0x303A) ...", flush=True)
    warned = False
    while True:
        found = native_ports()
        if found:
            if len(found) > 1:
                print(f"Nhieu cong 0x303A: {found}. Dung {found[0]} (hoac chi dinh --port).", flush=True)
            return found[0]
        if not warned:
            from serial.tools import list_ports
            uart = [p.device for p in list_ports.comports() if p.vid == UART_VID]
            if uart:
                print(f"Thay cong UART {uart} (chi de nap). Hay cam cap vao cong USB native.", flush=True)
            warned = True
        time.sleep(0.5)


def open_serial(port):
    from relay_bridge.serial_link import SerialLink

    last = None
    for _ in range(20):
        try:
            return SerialLink(port)
        except Exception as exc:
            last = exc
            time.sleep(0.5)
    raise last


class MockUpstream:
    """Fixed/echo reply. /stream (or any path ending in /stream) returns SSE events."""

    def __init__(self, sse_delay=0.3, sse_events=5):
        self.sse_delay = sse_delay
        self.sse_events = sse_events

    def exchange(self, method, url, headers, body, on_head, on_chunk):
        from urllib.parse import urlsplit

        path = urlsplit(url).path
        print(f"[mock] {method} {url} ({len(body)} bytes)", flush=True)
        if path.rstrip("/").endswith("/stream"):
            on_head(200, [("content-type", "text/event-stream"), ("cache-control", "no-cache")])
            for i in range(self.sse_events):
                on_chunk(f"event: tick\ndata: TEST2 mock stream {i + 1}/{self.sse_events}\n\n".encode())
                time.sleep(self.sse_delay)
            return
        text = (
            "TEST2 mock ok\n"
            f"method: {method}\n"
            f"url: {url}\n"
            f"body ({len(body)} bytes): {body.decode('utf-8', 'replace')}\n"
        ).encode()
        on_head(200, [("content-type", "text/plain; charset=utf-8")])
        on_chunk(text)


def main(argv=None):
    parser = argparse.ArgumentParser(description="TEST2 machine B runner")
    parser.add_argument("--port", help="serial port of the ESP32 native USB (default: auto VID 0x303A)")
    parser.add_argument("--tcp-port", type=int, help="connect to TEST2/sim_esp32_mqtt.py on this TCP port instead of USB")
    parser.add_argument("--tcp-host", default="127.0.0.1")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--mock", action="store_true", help="local fixed/echo reply (default)")
    mode.add_argument("--base-url", help="real upstream origin, e.g. https://api.anthropic.com (needs RELAY_API_KEY)")
    parser.add_argument("--timeout", type=float, default=600.0)
    args = parser.parse_args(argv)

    if args.base_url:
        from relay_bridge.upstream import HttpxUpstream

        api_key = os.environ.get("RELAY_API_KEY")
        if not api_key:
            sys.exit("RELAY_API_KEY is not set")
        upstream = HttpxUpstream(args.timeout)
        base_url = args.base_url
        print(f"TEST2 B: upstream that {base_url}", flush=True)
    else:
        upstream = MockUpstream()
        base_url = "http://mock.local"
        api_key = "unused"
        print("TEST2 B: che do mock (khong goi API that, khong can RELAY_API_KEY)", flush=True)

    while True:
        if args.tcp_port:
            print(f"Noi toi simulator 2A tai {args.tcp_host}:{args.tcp_port} ...", flush=True)
            while True:
                try:
                    inner = TcpLink.connect(args.tcp_host, args.tcp_port, timeout=1.0)
                    break
                except OSError:
                    time.sleep(0.5)
        else:
            port = args.port or wait_native_port()
            try:
                inner = open_serial(port)
            except Exception as exc:
                print(f"Khong mo duoc {port}: {exc}", flush=True)
                if args.port:
                    time.sleep(1)
                continue
            print(f"Mo {port}. Dang cho request tu may A qua EMQX/ESP32.", flush=True)
        link = SyncLink(inner)
        try:
            serve(link, upstream, base_url, api_key)
            print("Link dong (ESP32/simulator ngat). Cho ket noi lai ...", flush=True)
        except Exception as exc:
            print(f"Link loi: {exc}. Cho ket noi lai ...", flush=True)
        finally:
            try:
                link.close()
            except Exception:
                pass
        time.sleep(1.0)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
