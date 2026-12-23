from __future__ import annotations

import uuid

import pytest

from nexo import (
    ProtocolError,
)
from tests.unit.stream.helpers import _decode_page, _page_response

def test_decode_fetch_valid_mixed_page():
    r1, r2, r3 = uuid.uuid4().hex, uuid.uuid4().hex, uuid.uuid4().hex
    response = _page_response(
        [(b"a", [1, 2], r1), (b"b", [3], r2), (None, [4], r3)]
    )
    lease_ms, batches = _decode_page(response)
    assert lease_ms == 30000
    assert [[m["seq"] for m in b["messages"]] for b in batches] == [[1, 2], [3], [4]]
    assert batches[2]["key"] is None
    assert batches[2]["messages"][0]["data"] == "x"

def test_decode_fetch_rejects_oversized_response():
    response = _page_response([(b"a", [1], uuid.uuid4().hex)])
    response.batches[0].messages[0].payload = b"\x00" * 64
    with pytest.raises(ProtocolError):
        _decode_page(response, max_bytes=4)

def test_decode_fetch_rejects_invalid_lease_ms():
    with pytest.raises(ProtocolError):
        _decode_page(_page_response([], lease_ms=0))
    with pytest.raises(ProtocolError):
        _decode_page(_page_response([], lease_ms=0x100000000))

def test_decode_fetch_rejects_too_many_batches():
    batches = [
        (bytes([i + 1]), [i + 1], uuid.uuid4().hex) for i in range(11)
    ]
    with pytest.raises(ProtocolError):
        _decode_page(_page_response(batches))

def test_decode_fetch_rejects_zero_message_batch():
    with pytest.raises(ProtocolError):
        _decode_page(_page_response([(b"a", [], uuid.uuid4().hex)]))

def test_decode_fetch_rejects_non_singleton_keyless_batch():
    with pytest.raises(ProtocolError):
        _decode_page(_page_response([(None, [1, 2], uuid.uuid4().hex)]))

def test_decode_fetch_rejects_keyed_batch_above_max_key_messages():
    with pytest.raises(ProtocolError):
        _decode_page(_page_response([(b"a", [1, 2, 3, 4, 5, 6], uuid.uuid4().hex)]))

def test_decode_fetch_rejects_more_keyed_batches_than_requested():
    batches = [
        (bytes([i + 1]), [i + 1], uuid.uuid4().hex) for i in range(5)
    ]
    with pytest.raises(ProtocolError):
        _decode_page(_page_response(batches))

def test_decode_fetch_rejects_more_messages_than_requested():
    with pytest.raises(ProtocolError):
        _decode_page(
            _page_response([(b"a", [1, 2, 3, 4], uuid.uuid4().hex)]),
            max_messages=3,
            max_key_batches=1,
        )

def test_decode_fetch_rejects_out_of_order_keyed_seqs():
    with pytest.raises(ProtocolError):
        _decode_page(_page_response([(b"a", [2, 1], uuid.uuid4().hex)]))

def test_decode_fetch_rejects_duplicate_receipts_and_keys():
    dup = uuid.uuid4().hex
    with pytest.raises(ProtocolError):
        _decode_page(_page_response([(b"a", [1], dup), (b"b", [2], dup)]))
    with pytest.raises(ProtocolError):
        _decode_page(
            _page_response(
                [(b"a", [1], uuid.uuid4().hex), (b"a", [2], uuid.uuid4().hex)]
            )
        )
