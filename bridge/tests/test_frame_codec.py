import json
from pathlib import Path

from relay_bridge.frame_codec import FrameFeed, encode

ROOT = Path(__file__).resolve().parents[2]
VECTORS = json.loads((ROOT / "contract" / "vectors.json").read_text(encoding="utf-8"))


def test_encode_matches_contract():
    for case in VECTORS["encode"]:
        payload = bytes.fromhex(case["payload_hex"])
        raw = encode(case["type"], case["flags"], case["req_id"], payload)
        assert raw.hex() == case["bytes_hex"]


def test_feed_matches_contract():
    for case in VECTORS["feed"]:
        got = []
        feed = FrameFeed()
        failed = False
        for chunk_hex in case["chunks_hex"]:
            try:
                feed.push(bytes.fromhex(chunk_hex), got.append)
            except ValueError:
                failed = True
                break
        assert failed is (not case["ok"])
        assert len(got) == len(case["frames"])
        for frame, expect in zip(got, case["frames"]):
            assert frame.type == expect["type"]
            assert frame.flags == expect["flags"]
            assert frame.req_id == expect["req_id"]
            assert frame.payload.hex() == expect["payload_hex"]
