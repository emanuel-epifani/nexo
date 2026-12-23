from __future__ import annotations

from typing import Any
from ...errors import ProtocolError
from ...data import decode_data
from ...wire import wire_codec
from .limits import FETCH_PAGE_MIN_BYTES


_EVENT_WIRE_BYTES = 32
_BATCH_WIRE_BYTES = 40


def _malformed_fetch_page(reason: str) -> ProtocolError:
    return ProtocolError(f"Malformed fetch page: {reason}")


def _decode_fetch_page(
    response: wire_codec.FetchResponse,
    max_messages: int,
    max_key_messages: int,
    max_key_batches: int,
    max_bytes: int,
) -> tuple[int, list[dict[str, Any]]]:
    lease_ms = response.lease_ms
    if lease_ms <= 0 or lease_ms > 0x7FFFFFFF:
        raise _malformed_fetch_page("lease_ms is not a valid timer duration")
    if len(response.batches) > max_messages:
        raise _malformed_fetch_page("batch count exceeds the requested limits")
    seen_receipts: set[str] = set()
    seen_keys: set[bytes] = set()
    total_messages = 0
    total_bytes = 0
    keyed_count = 0
    batches: list[dict[str, Any]] = []
    for proto in response.batches:
        receipt = proto.receipt.hex()
        if receipt in seen_receipts:
            raise _malformed_fetch_page("duplicate receipt")
        seen_receipts.add(receipt)
        key = bytes(proto.key) if proto.key else None
        count = len(proto.messages)
        if count == 0:
            raise _malformed_fetch_page("empty batch")
        if key is None:
            if count != 1:
                raise _malformed_fetch_page("keyless batch must be a singleton")
        else:
            keyed_count += 1
            if keyed_count > max_key_batches:
                raise _malformed_fetch_page("more keyed batches than requested")
            if count > max_key_messages:
                raise _malformed_fetch_page("keyed batch exceeds max_key_messages")
            if key in seen_keys:
                raise _malformed_fetch_page("same key leased twice in one page")
            seen_keys.add(key)
        total_messages += count
        if total_messages > max_messages:
            raise _malformed_fetch_page("more messages than requested")
        messages: list[dict[str, Any]] = []
        prev_seq = -1
        wire_bytes = _BATCH_WIRE_BYTES
        for event in proto.messages:
            data = decode_data(event.payload)
            if key is not None and event.seq <= prev_seq:
                raise _malformed_fetch_page("keyed batch out of order")
            prev_seq = event.seq
            wire_bytes += len(event.payload) + _EVENT_WIRE_BYTES
            messages.append({"seq": event.seq, "data": data})
        total_bytes += wire_bytes
        if total_bytes > max_bytes + FETCH_PAGE_MIN_BYTES:
            raise _malformed_fetch_page("response exceeds the requested byte budget")
        batches.append(
            {
                "receipt": receipt,
                "key": key,
                "messages": messages,
                "wire_bytes": wire_bytes,
            }
        )
    return lease_ms, batches
