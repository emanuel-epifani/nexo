"""Codec conformance: every message type must decode the canonical wire bytes
from sdk/codec-fixtures.json into the expected values and re-encode to the
exact same bytes. Catches wire-layout drift that --check cannot see."""

import dataclasses
import json
from pathlib import Path

from nexo.wire import wire_codec

FIXTURES = json.loads(
    (Path(__file__).parents[2] / "codec-fixtures.json").read_text()
)


def _normalize(v):
    if v is None or isinstance(v, (bool, str)):
        return v
    if isinstance(v, int):
        return str(v)
    if isinstance(v, (bytes, bytearray, memoryview)):
        return bytes(v).hex()
    if isinstance(v, (list, tuple)):
        return [_normalize(x) for x in v]
    if isinstance(v, dict):
        return {k: _normalize(x) for k, x in v.items()}
    if dataclasses.is_dataclass(v):
        return {k: _normalize(x) for k, x in dataclasses.asdict(v).items()}
    raise AssertionError(f"unexpected type {type(v)}")


def test_wire_fixtures():
    assert len(FIXTURES) > 50
    for fixture in FIXTURES:
        data = bytes.fromhex(fixture["wire"])
        decoded = wire_codec.decode_value(fixture["type"], data)
        assert _normalize(decoded) == fixture["json"], fixture["name"]
        assert wire_codec.encode_value(fixture["type"], decoded) == data, fixture["name"]
