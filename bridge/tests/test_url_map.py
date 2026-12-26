import pytest

from relay_bridge.url_map import build


def test_joins_base_path_and_query():
    assert (
        build("https://api.example", "/v1/messages", "beta=true")
        == "https://api.example/v1/messages?beta=true"
    )


def test_rejects_absolute_path():
    with pytest.raises(ValueError):
        build("https://api.example", "https://evil.example/steal", "")
