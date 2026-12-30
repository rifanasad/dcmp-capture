#!/usr/bin/env python3
"""mock_logger.py — local WebSocket server capturing the EXACT wire messages the
DCMP SDK sends. Point the SDK at ws://localhost:8765 (cleartext local is allowed
per the SDK's own "ws:// to non-local host" warning) to recover the real
post-registration protocol without touching the production gate.

KEY FIX vs the first capture: reply to REGISTER with a GATE-FAITHFUL
REGISTER_ACK — envelope {id, timestamp, type:"REGISTER_ACK"} with a nested
payload {device_id, session_token, config{heartbeat_interval_ms}} — exactly the
shape the live gate sends. The earlier flat lowercase "register_ack" was not
recognised by the SDK, so it closed right after REGISTER. With a faithful ack
the SDK treats the session as registered and CONTINUES, letting us capture the
heartbeats / telemetry / task messages it sends afterwards.
"""
import asyncio
import json
import sys
import time
import uuid as _uuid

import websockets

OUT = open("wire.log", "a", buffering=1)


def log(s):
    OUT.write(s + "\n")
    OUT.flush()


def register_ack():
    """Gate-faithful REGISTER_ACK (matches the live capture byte-for-byte in shape)."""
    return {
        "type": "REGISTER_ACK",
        "id": str(_uuid.uuid4()),
        "timestamp": int(time.time() * 1000),
        "payload": {
            "device_id": "dev_mock0000000000000000",
            "session_token": "***",
            "config": {"heartbeat_interval_ms": 30000},
        },
    }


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
                log(f">>> [{n}] BIN({len(msg)}): {bytes(msg[:2000])!r}")
                continue
            log(f">>> [{n}] TEXT: {msg}")
            mtype = ""
            try:
                mtype = json.loads(msg).get("type", "")
            except Exception:  # noqa: BLE001
                pass
            try:
                if mtype == "REGISTER":
                    await ws.send(json.dumps(register_ack()))
                    log(f"<<< [{n}] REGISTER_ACK sent (faithful envelope)")
                else:
                    # Log any post-registration message (heartbeat/telemetry/task)
                    # but do not ack — we want to see what the SDK sends on its own.
                    log(f"<<< [{n}] (type={mtype!r} — logged, no ack)")
            except Exception as e:  # noqa: BLE001
                log(f"<<< [{n}] send err {e}")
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