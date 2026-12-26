"""Prepare headers for the upstream call. The client key never leaves this machine."""

_HOP = {
    "connection",
    "keep-alive",
    "transfer-encoding",
    "te",
    "trailer",
    "upgrade",
    "proxy-connection",
    "content-length",
    "host",
}
_KEY = {"x-api-key", "authorization"}


def apply(headers, api_key: str):
    kept = []
    for name, value in headers:
        low = name.lower()
        if low in _HOP or low in _KEY:
            continue
        kept.append((name, value))
    kept.append(("x-api-key", api_key))
    return kept
