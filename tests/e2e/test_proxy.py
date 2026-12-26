import subprocess
import threading
import time
from pathlib import Path

import httpx

from relay_bridge.session import serve
from relay_bridge.tcp_link import TcpLink

from fakes import ScriptedUpstream

ROOT = Path(__file__).resolve().parents[2]
SIM = ROOT / "firmware" / "build-host" / "sim_main"


def test_curl_path_streams_sse():
    assert SIM.is_file(), "build firmware/build-host/sim_main first"
    sim = subprocess.Popen(
        [str(SIM), "--http-port", "0", "--link-port", "0"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        line = sim.stdout.readline()
        assert line.startswith("ready"), line
        parts = dict(item.split("=") for item in line.split()[1:])
        http_port = int(parts["http"])
        link_port = int(parts["link"])
        upstream = ScriptedUpstream(
            chunks=[b"data: a\n\n", b"data: b\n\n", b"data: c\n\n"]
        )
        link = TcpLink.connect("127.0.0.1", link_port)
        thread = threading.Thread(
            target=serve,
            args=(link, upstream, "https://upstream.example", "real-key"),
            daemon=True,
        )
        thread.start()
        time.sleep(0.05)
        response = httpx.post(
            f"http://127.0.0.1:{http_port}/v1/messages?x=1",
            content=b'{"n":1}',
            headers={
                "content-type": "application/json",
                "x-api-key": "dummy-from-a",
            },
            timeout=5.0,
        )
        assert response.status_code == 200
        assert "data: a" in response.text
        assert "data: b" in response.text
        assert "data: c" in response.text
        assert upstream.seen[0]["url"] == "https://upstream.example/v1/messages?x=1"
        sent = {name.lower(): value for name, value in upstream.seen[0]["headers"]}
        assert sent["x-api-key"] == "real-key"
        assert sent.get("content-type") == "application/json"
    finally:
        sim.kill()
        sim.wait(timeout=5)
