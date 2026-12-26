#!/usr/bin/env python3
"""Backward-compatible shim: TEST2/mqtt_common.py now re-exports relay_bridge.mqtt_common.

The production code lives in bridge/src/relay_bridge/mqtt_common.py.
"""
import sys
from pathlib import Path

_SRC = str(Path(__file__).resolve().parents[1] / "bridge" / "src")
if _SRC not in sys.path:
    sys.path.insert(0, _SRC)

from relay_bridge import mqtt_common as _impl  # noqa: E402

if __name__ == "__main__":
    _impl.main()
else:
    # Become the real module so monkeypatching and attribute access hit the implementation.
    sys.modules[__name__] = _impl
