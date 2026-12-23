from __future__ import annotations


from nexo.wire import wire_codec

def _page_response(batches, lease_ms=30000):
    payload = b"\x01x"
    return wire_codec.FetchResponse(
        lease_ms=lease_ms,
        batches=[
            wire_codec.FetchBatch(
                receipt=bytes.fromhex(receipt),
                key=key or b"",
                messages=[
                    wire_codec.StreamMessage(seq=seq, timestamp=0, payload=payload)
                    for seq in seqs
                ],
            )
            for key, seqs, receipt in batches
        ],
    )

_LIMITS = dict(max_messages=10, max_key_messages=5, max_key_batches=4, max_bytes=1 << 20)

def _decode_page(response, **overrides):
    from nexo.brokers.stream.decoder import _decode_fetch_page

    limits = {**_LIMITS, **overrides}
    return _decode_fetch_page(
        response,
        limits["max_messages"],
        limits["max_key_messages"],
        limits["max_key_batches"],
        limits["max_bytes"],
    )
