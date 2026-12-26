"""Composition root for the Windows process. Serial link plus the real HTTPS client."""

import argparse
import os

from relay_bridge.serial_link import SerialLink
from relay_bridge.session import serve
from relay_bridge.sync_link import SyncLink
from relay_bridge.upstream import HttpxUpstream


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description="Relay USB frames to the configured HTTPS API")
    parser.add_argument("--port", required=True, help="COM port, for example COM5")
    parser.add_argument("--base-url", required=True, help="Upstream origin, no path")
    parser.add_argument("--timeout", type=float, default=600.0)
    args = parser.parse_args(argv)
    api_key = os.environ["RELAY_API_KEY"]
    link = SyncLink(SerialLink(args.port))
    try:
        serve(link, HttpxUpstream(args.timeout), args.base_url, api_key)
    finally:
        link.close()


if __name__ == "__main__":
    main()
