from relay_bridge.key_policy import apply


def test_client_key_is_replaced():
    headers = apply(
        [
            ("content-type", "application/json"),
            ("x-api-key", "dummy-from-a"),
            ("Authorization", "Bearer dummy"),
            ("Host", "192.168.4.1"),
            ("anthropic-version", "2023-06-01"),
        ],
        "real-key",
    )
    names = [name.lower() for name, _ in headers]
    assert "authorization" not in names
    assert names.count("x-api-key") == 1
    assert dict(headers)["x-api-key"] == "real-key"
    assert ("anthropic-version", "2023-06-01") in headers
    assert ("content-type", "application/json") in headers
    assert all(name.lower() != "host" for name, _ in headers)
