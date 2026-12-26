#!/usr/bin/env python3
"""TEST2 step 2A: pretend to be the ESP32, no board needed.

    EMQX relay/<dev>/req --MQTT--> this script --TCP--> relay-bridge / run_b.py (machine B)
    EMQX relay/<dev>/res <--MQTT-- this script <--TCP-- machine B

The TCP side is a server; machine B connects to it with TcpLink, like the host
simulator in tests/e2e. Bytes are forwarded untouched in both directions.
The res direction is batched (~120 ms or 4 KB) like the real firmware.
"""

import argparse
import socket
import sys
import threading
import time
import uuid
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from mqtt_common import Batcher, add_mqtt_args, load_env, make_client, reason_failed, topics  # noqa: E402


class Sim:
    def __init__(self, client, device_id, batch_bytes=4096, batch_window=0.120):
        self.client = client
        self.req_topic, self.res_topic = topics(device_id)
        self.sock = None
        self.sock_lock = threading.Lock()
        self.connected = threading.Event()
        self.pending_to_b = bytearray()
        self.batcher = Batcher(self._publish_res, max_bytes=batch_bytes, window_s=batch_window,
                               min_interval_s=batch_window, name="sim-res-batcher")
        client.on_connect = self._on_connect
        client.on_disconnect = self._on_disconnect
        client.on_message = self._on_message

    def _on_connect(self, client, userdata, flags, reason_code, *args):
        if reason_failed(reason_code):
            print(f"[sim] MQTT connect refused: {reason_code}", flush=True)
            return
        self.connected.set()
        client.subscribe(self.req_topic, qos=1)
        print(f"[sim] MQTT connected, subscribed {self.req_topic}", flush=True)

    def _on_disconnect(self, client, userdata, *args):
        self.connected.clear()
        print("[sim] MQTT disconnected", flush=True)

    def _publish_res(self, data: bytes):
        self.client.publish(self.res_topic, data, qos=1)

    def _on_message(self, client, userdata, msg):
        if msg.topic != self.req_topic:
            return
        data = bytes(msg.payload)
        with self.sock_lock:
            if self.sock is None:
                # B not attached yet: hold a little, drop if it never comes.
                if len(self.pending_to_b) + len(data) <= 1024 * 1024:
                    self.pending_to_b += data
                print("[sim] B not connected, queued request bytes", flush=True)
                return
            try:
                self.sock.sendall(data)
            except OSError as exc:
                print(f"[sim] write to B failed: {exc}", flush=True)

    def attach(self, sock):
        with self.sock_lock:
            self.sock = sock
            if self.pending_to_b:
                try:
                    sock.sendall(bytes(self.pending_to_b))
                except OSError:
                    pass
                self.pending_to_b.clear()

    def detach(self, sock):
        with self.sock_lock:
            if self.sock is sock:
                self.sock = None

    def from_b(self, data: bytes):
        self.batcher.send(data)


def serve_tcp(sim: Sim, host, port, ready=None):
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((host, port))
    srv.listen(1)
    bound = srv.getsockname()[1]
    if ready is not None:
        ready.append(bound)
        ready_evt = ready
    print(f"[sim] TCP for machine B on {host}:{bound}", flush=True)
    while True:
        conn, addr = srv.accept()
        conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        print(f"[sim] B connected from {addr}", flush=True)
        sim.attach(conn)
        try:
            while True:
                data = conn.recv(4096)
                if not data:
                    break
                sim.from_b(data)
        except OSError:
            pass
        finally:
            sim.detach(conn)
            conn.close()
            print("[sim] B disconnected", flush=True)


def main(argv=None):
    load_env()
    parser = argparse.ArgumentParser(description="TEST2 step 2A ESP32 simulator: EMQX <-> TCP")
    add_mqtt_args(parser)
    parser.add_argument("--tcp-host", default="127.0.0.1")
    parser.add_argument("--tcp-port", type=int, default=9000, help="port machine B connects to")
    parser.add_argument("--batch-ms", type=float, default=120.0)
    parser.add_argument("--batch-bytes", type=int, default=4096)
    parser.add_argument("--client-id", default=None)
    args = parser.parse_args(argv)
    if not args.broker:
        sys.exit("missing --broker (or EMQX_HOST in TEST2/.env)")
    client_id = args.client_id or f"relay-sim-{args.device_id}-{uuid.uuid4().hex[:6]}"
    client = make_client(client_id, tls=args.tls, username=args.username, password=args.password)
    sim = Sim(client, args.device_id, args.batch_bytes, args.batch_ms / 1000.0)
    client.connect(args.broker, args.port, keepalive=60)
    client.loop_start()
    try:
        serve_tcp(sim, args.tcp_host, args.tcp_port)
    except KeyboardInterrupt:
        pass
    finally:
        sim.batcher.close()
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()
