"""HTTPS client. Streams the response body and does not buffer it."""

import httpx


class HttpxUpstream:
    def __init__(self, timeout_s: float = 600.0):
        self.timeout_s = timeout_s

    def exchange(self, method, url, headers, body: bytes, on_head, on_chunk):
        timeout = httpx.Timeout(self.timeout_s, connect=30.0)
        with httpx.Client(timeout=timeout) as client:
            with client.stream(method, url, headers=dict(headers), content=body) as response:
                pairs = [(k, v) for k, v in response.headers.items()]
                on_head(response.status_code, pairs)
                for chunk in response.iter_bytes():
                    if chunk:
                        on_chunk(chunk)
