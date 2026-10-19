"""Client-side payload serialization shared across SDKs: user values travel as
opaque ``bytes`` on the wire, prefixed by a one-byte DataType tag so SDKs on
both ends can reconstruct ints, strings, JSON and raw buffers.
This is a payload contract between SDKs, not part of the wire format."""

from __future__ import annotations

import json
import struct
from typing import Any

DATA_RAW = 0x00
DATA_STRING = 0x01
DATA_JSON = 0x02
DATA_INT = 0x03


def encode_data(data: Any) -> bytes:
    if isinstance(data, (bytes, bytearray, memoryview)):
        return bytes([DATA_RAW]) + bytes(data)
    if isinstance(data, bool):
        return bytes([DATA_JSON]) + json.dumps(data).encode("utf-8")
    if isinstance(data, int):
        return bytes([DATA_INT]) + struct.pack(">q", data)
    if isinstance(data, str):
        return bytes([DATA_STRING]) + data.encode("utf-8")
    return bytes([DATA_JSON]) + json.dumps(data).encode("utf-8")


def decode_data(buf: bytes | bytearray | memoryview) -> Any:
    if len(buf) == 0:
        return b""
    tag = buf[0]
    payload = bytes(buf[1:])
    if tag == DATA_INT:
        return struct.unpack(">q", payload)[0]
    if tag == DATA_JSON:
        return json.loads(payload.decode("utf-8")) if payload else None
    if tag == DATA_STRING:
        return payload.decode("utf-8")
    return payload
