"""Shared helpers: .env loading, MQTT client setup, and the publish batcher.

The REL1 byte stream is carried as opaque MQTT payloads. A payload may hold
several frames or a fraction of one frame; receivers just feed bytes into
FrameFeed, exactly like the USB byte stream.
"""

import os
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
# bridge/src/relay_bridge/mqtt_common.py -> project root is 3 levels up.
PROJECT_ROOT = HERE.parents[2]  # HERE is the package dir


def env_candidates():
    """<project_root>/.env first, then TEST2/.env as a fallback for older setups."""
    return [PROJECT_ROOT / ".env", PROJECT_ROOT / "TEST2" / ".env"]


def _load_env_file(path):
    if not path.is_file():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[len("export "):]
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        os.environ.setdefault(key, value)


def load_env(path=None):
    """Load KEY=VALUE lines from .env. Real environment variables win.

    With no explicit path, load <project_root>/.env and then TEST2/.env; values
    already set (environment or an earlier file) are never overridden.
    """
    if path:
        _load_env_file(Path(path))
        return
    for candidate in env_candidates():
        _load_env_file(candidate)


def env_default(name, fallback=None):
    value = os.environ.get(name)
    return value if value not in (None, "") else fallback


def add_mqtt_args(parser, default_port_tls=8883):
    parser.add_argument("--broker", default=env_default("EMQX_HOST"), help="EMQX host (env EMQX_HOST)")
    parser.add_argument("--port", type=int, default=int(env_default("EMQX_PORT", default_port_tls)),
                        help="broker port (env EMQX_PORT, default 8883)")
    parser.add_argument("--username", default=env_default("EMQX_USERNAME"), help="env EMQX_USERNAME")
    parser.add_argument("--password", default=env_default("EMQX_PASSWORD"), help="env EMQX_PASSWORD")
    parser.add_argument("--device-id", default=env_default("RELAY_DEVICE_ID", "dev1"),
                        help="topic relay/<device-id>/... (env RELAY_DEVICE_ID, default dev1)")
    tls = parser.add_mutually_exclusive_group()
    tls.add_argument("--tls", dest="tls", action="store_true", default=True,
                     help="use TLS (default, required by EMQX Cloud Serverless)")
    tls.add_argument("--no-tls", dest="tls", action="store_false", help="plain TCP, local broker only")


def topics(device_id):
    return f"relay/{device_id}/req", f"relay/{device_id}/res"


def make_client(client_id, tls=True, username=None, password=None):
    import paho.mqtt.client as mqtt

    try:
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id, protocol=mqtt.MQTTv311)
    except AttributeError:  # paho-mqtt 1.x
        client = mqtt.Client(client_id=client_id, protocol=mqtt.MQTTv311)
    if username:
        client.username_pw_set(username, password)
    if tls:
        client.tls_set()  # system CA store, verifies the broker certificate
    client.reconnect_delay_set(min_delay=1, max_delay=30)
    return client


def reason_failed(reason_code):
    if hasattr(reason_code, "is_failure"):
        return bool(reason_code.is_failure)
    return int(reason_code) != 0


class Batcher:
    """Coalesce outgoing bytes into MQTT publishes.

    Flush when the buffer reaches max_bytes or window_s has passed since the
    first buffered byte. Publishes are also spaced at least min_interval_s
    apart, and each publish carries at most max_bytes, so the publish rate
    stays at or below about 1/min_interval_s (8.3/s for 120 ms), under the
    EMQX Serverless limit of 10 publishes per second per client.
    """

    def __init__(self, publish, max_bytes=8192, window_s=0.120, min_interval_s=0.120, name="batcher"):
        self._publish = publish
        self.max_bytes = max_bytes
        self.window_s = window_s
        self.min_interval_s = min_interval_s
        self._buf = bytearray()
        self._first = None
        self._last_pub = None
        self._cv = threading.Condition()
        self._closed = False
        self.published = []  # (time, size) history, handy for tests
        self._thread = threading.Thread(target=self._run, name=name, daemon=True)
        self._thread.start()

    def send(self, data: bytes) -> None:
        if not data:
            return
        with self._cv:
            if self._first is None:
                self._first = time.monotonic()
            self._buf += data
            self._cv.notify_all()

    def close(self, flush=True, timeout=5.0) -> None:
        deadline = time.monotonic() + timeout
        if flush:
            while time.monotonic() < deadline:
                with self._cv:
                    if not self._buf:
                        break
                time.sleep(0.01)
        with self._cv:
            self._closed = True
            self._cv.notify_all()
        self._thread.join(timeout=1.0)

    def _run(self):
        while True:
            with self._cv:
                while not self._buf and not self._closed:
                    self._cv.wait()
                if not self._buf and self._closed:
                    return
                while True:
                    now = time.monotonic()
                    ready_at = self._first + self.window_s
                    if len(self._buf) >= self.max_bytes:
                        ready_at = self._first  # size trigger: ready now
                    if self._last_pub is not None:
                        ready_at = max(ready_at, self._last_pub + self.min_interval_s)
                    if self._closed or now >= ready_at:
                        break
                    self._cv.wait(ready_at - now)
                chunk = bytes(self._buf[: self.max_bytes])
                del self._buf[: len(chunk)]
                self._first = time.monotonic() if self._buf else None
                self._last_pub = time.monotonic()
            try:
                self._publish(chunk)
                self.published.append((self._last_pub, len(chunk)))
            except Exception as exc:  # keep the thread alive
                print(f"batcher publish failed: {exc}", flush=True)
