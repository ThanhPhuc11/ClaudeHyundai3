"""Join the configured origin with the path the client requested."""


def build(base_url: str, path: str, query: str) -> str:
    if not path.startswith("/") or path.startswith("//"):
        raise ValueError("path")
    url = base_url.rstrip("/") + path
    if query:
        url += "?" + query
    return url
