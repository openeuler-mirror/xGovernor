"""Line-delimited JSON transport with private framing for large messages."""
from __future__ import annotations

import io
import json
import sys
import threading
from typing import Any, Mapping

from xgovernor_sdk.protocol import decode, validate_message
from xgovernor_sdk.rpc_transport import MessageTransport

FRAME_BYTES = 1024 * 1024


def receive(reader):
    payload = bytearray()
    while True:
        frame = reader.readline(FRAME_BYTES + 1)
        if not frame and not payload:
            return None
        if not frame.endswith(b"\n") or len(frame) > FRAME_BYTES:
            raise ConnectionError(f"invalid stdio frame after {len(payload) + len(frame)} encoded bytes")
        prefix = frame[:1]
        if prefix == b"+" and len(frame) > 2:
            payload.extend(frame[1:-1])
        elif prefix == b"=" and payload and len(frame) > 2:
            payload.extend(frame[1:-1])
            return bytes(payload)
        elif not payload and prefix not in (b"+", b"="):
            return frame
        else:
            raise ConnectionError(f"invalid stdio fragment after {len(payload)} encoded bytes")


def send(writer, payload: bytes) -> None:
    if len(payload) < FRAME_BYTES:
        writer.write(payload + b"\n")
    else:
        step = FRAME_BYTES - 2
        for offset in range(0, len(payload), step):
            end = offset + step
            prefix = b"+" if end < len(payload) else b"="
            writer.write(prefix + payload[offset:end] + b"\n")
    writer.flush()


class StdioTransport(MessageTransport):
    def __init__(self, reader=None, writer=None):
        self.reader = sys.stdin.buffer if reader is None else reader
        self.writer = sys.stdout.buffer if writer is None else writer
        self.closed = False
        self._lock = threading.Lock()

    def send(self, message: Mapping[str, Any]) -> None:
        wire = validate_message(message)
        payload = json.dumps(wire, ensure_ascii=False, separators=(",", ":"))
        with self._lock:
            if self.closed:
                raise ConnectionError("transport is closed")
            if isinstance(self.writer, io.TextIOBase):
                self.writer.write(payload + "\n")
                self.writer.flush()
            else:
                send(self.writer, payload.encode())

    def recv(self, timeout=None):
        if self.closed:
            return None
        if isinstance(self.reader, io.TextIOBase):
            payload = self.reader.readline()
        else:
            payload = receive(self.reader)
        if not payload:
            self.closed = True
            return None
        return decode(payload)

    def close(self):
        self.closed = True
