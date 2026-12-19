#!/usr/bin/env python3
"""Minimal self-contained echo plugin for HOWLINK PipeAdapter."""

from __future__ import annotations

import json
import sys
import time


def emit(obj: dict) -> None:
    sys.stdout.write(json.dumps(obj, separators=(",", ":")) + "\n")
    sys.stdout.flush()


def main() -> int:
    emit({
        "type": "hello",
        "protocol": 1,
        "display_name": "Echo Pipe Plugin",
        "capabilities": {"kinds": ["text", "file"], "supports_ack": True},
    })
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        msg = json.loads(line)
        mtype = msg.get("type")
        if mtype == "hello":
            emit({"type": "status", "status": "connected", "detail": "ready"})
        elif mtype == "ping":
            emit({"type": "pong", "id": msg.get("id"), "ts": time.time()})
        elif mtype == "tx":
            env_id = msg.get("id", "")
            emit({"type": "receipt", "id": env_id, "status": "acked", "detail": "echoed"})
            rx = {
                "type": "rx",
                "sender": msg.get("recipient") or "ECHO",
                "recipient": "LOCAL",
                "kind": msg.get("kind", "text"),
                "text": f"echo: {msg.get('text', '')}",
                "ts": time.time(),
            }
            if "payload_b64" in msg:
                rx["payload_b64"] = msg["payload_b64"]
                rx["filename"] = msg.get("filename", "echo.bin")
            emit(rx)
        elif mtype == "announce":
            emit({"type": "peer", "address": "ECHO", "display_name": "Echo Pipe Plugin"})
        elif mtype == "shutdown":
            emit({"type": "shutdown", "reason": "bye"})
            return 0
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
