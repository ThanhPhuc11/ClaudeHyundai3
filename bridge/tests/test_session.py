import json

from relay_bridge.frame_codec import REQ_CHUNK, REQ_END, REQ_META, FrameFeed, encode
from relay_bridge.session import serve

from fakes import MemoryLink, ScriptedUpstream


def _meta(req_id, path):
    payload = json.dumps(
        {
            "method": "POST",
            "path": path,
            "query": "",
            "headers": [
                ["content-type", "application/json"],
                ["x-api-key", "dummy-from-a"],
            ],
        },
        separators=(",", ":"),
    ).encode()
    return encode(REQ_META, 0, req_id, payload)


def test_replaces_key_and_streams_three_chunks():
    link = MemoryLink()
    link.inbox += _meta(1, "/v1/messages")
    link.inbox += encode(REQ_CHUNK, 0, 1, b'{"n":1}')
    link.inbox += encode(REQ_END, 0, 1, b"")
    link.close()
    upstream = ScriptedUpstream(chunks=[b"data: a\n\n", b"data: b\n\n", b"data: c\n\n"])
    serve(link, upstream, "https://upstream.example", "real-key")

    assert upstream.seen[0]["url"] == "https://upstream.example/v1/messages"
    assert upstream.seen[0]["body"] == b'{"n":1}'
    sent = {name.lower(): value for name, value in upstream.seen[0]["headers"]}
    assert sent["x-api-key"] == "real-key"
    assert "dummy-from-a" not in sent.values()

    got = []
    feed = FrameFeed()
    feed.push(bytes(link.outbox), got.append)
    texts = [frame.payload for frame in got if frame.type == 5]
    assert texts == [b"data: a\n\n", b"data: b\n\n", b"data: c\n\n"]
    assert got[-1].type == 6
    assert got[0].type == 4


def test_upstream_error_status_is_forwarded():
    link = MemoryLink()
    link.inbox += _meta(1, "/v1/messages")
    link.inbox += encode(REQ_END, 0, 1, b"")
    link.close()
    upstream = ScriptedUpstream(
        status=403,
        headers=[("content-type", "text/plain")],
        chunks=[b"blocked"],
    )
    serve(link, upstream, "https://upstream.example", "real-key")
    got = []
    FrameFeed().push(bytes(link.outbox), got.append)
    meta = json.loads(got[0].payload)
    assert meta["status"] == 403
    assert [frame.payload for frame in got if frame.type == 5] == [b"blocked"]
    assert got[-1].type == 6
