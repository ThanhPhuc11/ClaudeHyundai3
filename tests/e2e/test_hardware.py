"""POST once through a live ESP32 access point. Skips unless both env vars are set."""

import os

import httpx
import pytest


@pytest.mark.hardware
def test_access_point_accepts_post():
    ip = os.environ.get("RELAY_AP_IP")
    com = os.environ.get("RELAY_COM")
    if not ip or not com:
        pytest.skip("set RELAY_AP_IP and RELAY_COM")
    response = httpx.post(
        f"http://{ip}/v1/messages",
        content=b"{}",
        headers={"content-type": "application/json", "x-api-key": "dummy"},
        timeout=30.0,
    )
    assert response.status_code < 500
