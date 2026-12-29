#!/usr/bin/env python3
"""One-command launcher for MQTT over QUIC × Edge AIoT Platform."""

import argparse
import uvicorn


def main() -> None:
    parser = argparse.ArgumentParser(description="MQTT over QUIC vs TCP+TLS Edge AIoT Monitoring Platform")
    parser.add_argument("--host", default="0.0.0.0", help="Web dashboard bind host (default: 0.0.0.0)")
    parser.add_argument("--port", type=int, default=8080, help="Web dashboard port (default: 8080)")
    args = parser.parse_args()

    print("=" * 68)
    print("  MQTT over QUIC × Edge AIoT 弱網傳輸與即時監控分析平台")
    print(f"  Dashboard URL : http://127.0.0.1:{args.port}")
    print("  Broker TCP+TLS: 127.0.0.1:18883  (Proxy: 28883)")
    print("  Broker QUIC   : 127.0.0.1:14567  (Proxy: 24567)")
    print("=" * 68)

    uvicorn.run("src.app:app", host=args.host, port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
