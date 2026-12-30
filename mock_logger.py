#!/usr/bin/env python3
"""mock_logger.py — local WebSocket server capturing the EXACT wire messages the
DCMP SDK sends. Point the SDK at ws://localhost:8765 (cleartext local is allowed
per the SDK's own "ws:// to non-local host" warning) to recover the real
register/task/result JSON schema without touching the production gate.

Logs handshake details (path, subprotocol, headers) + every frame; sends a
minimal ack after each text message to encourage the SDK to continue the flow.
"""
import asyncio
import json
import sys

import websockets

OUT = open("wire.log", "a", buffering=1)


def log(s):
    OUT.write(s + "\n")
    OUT.flush()


async def handler(ws):
    try:
        log(f"=== CONNECT path={ws.path} subprotocol={ws.subprotocol} ===")
        hdrs = dict(ws.request_headers)
        safe = {k: v for k, v in hdrs.items()
                if k.lower() not in ("authorization", "cookie")}
        log(f"headers={safe}")
    except Exception as e:  # noqa: BLE001
        log(f"=== CONNECT (meta err {e}) ===")
    n = 0
    try:
        async for msg in ws:
            n += 1
            if isinstance(msg, (bytes, bytearray)):
                log(f">>> [{n}] BIN({len(msg)}): {bytes(msg[:1000])!r}")
            else:
                log(f">>> [{n}] TEXT: {msg}")
                try:
                    await ws.send(json.dumps(
                        {"type": "register_ack",
                         "device_id": "dev_mock0000000000000000",
                         "session_token": "***"}))
                except Exception:  # noqa: BLE001
                    pass
    except websockets.exceptions.ConnectionClosed:
        log("=== CLOSED ===")
    except Exception as e:  # noqa: BLE001
        log(f"=== ERR {e} ===")


async def main():
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8765
    async with websockets.serve(handler, "127.0.0.1", port):
        print(f"mock listening on ws://127.0.0.1:{port}", flush=True)
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())