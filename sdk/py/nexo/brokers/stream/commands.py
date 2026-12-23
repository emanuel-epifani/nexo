from __future__ import annotations

from typing import Any, Literal
from ...errors import ProtocolError
from ...data import encode_data
from ...session import NexoSession
from ...wire import wire_codec
from .. import ProvisionOutcome, ProvisionResult
from .limits import STREAM_MAX_KEY_BYTES
from .types import DLSEntry, StreamConfig, StreamDefinition, StreamPublishItem, StreamRetention

def _encode_stream_key(key: str | bytes | None) -> bytes:
    if key is None:
        return b""
    key_bytes = key.encode("utf-8") if isinstance(key, str) else bytes(key)
    if not key_bytes:
        raise ValueError("Stream key must not be empty")
    if len(key_bytes) > STREAM_MAX_KEY_BYTES:
        raise ValueError(f"Stream key exceeds {STREAM_MAX_KEY_BYTES} bytes")
    return key_bytes


def _read_definition(definition: wire_codec.StreamDefinition) -> StreamDefinition:
    return StreamDefinition(
        name=definition.name,
        config=StreamConfig(
            retention=StreamRetention(
                max_age_ms=definition.retention_max_age_ms,
                max_bytes=definition.retention_max_bytes,
            ),
            max_ack_pending=definition.max_ack_pending,
            max_ack_pending_bytes=definition.max_ack_pending_bytes,
            ack_wait_ms=definition.ack_wait_ms,
            max_deliveries=definition.max_deliveries,
        ),
    )


def _read_provision_result(
    outcome_proto: int, definition: wire_codec.StreamDefinition
) -> ProvisionResult[StreamDefinition]:
    if outcome_proto == wire_codec.PROVISION_OUTCOME_CREATED:
        outcome = ProvisionOutcome.CREATED
    elif outcome_proto == wire_codec.PROVISION_OUTCOME_UNCHANGED:
        outcome = ProvisionOutcome.UNCHANGED
    else:
        raise ProtocolError("Unknown stream provision outcome")
    return ProvisionResult(status=outcome, definition=_read_definition(definition))


class StreamCommands:
    @staticmethod
    async def create(
        conn: NexoSession,
        name: str,
        *,
        max_age_ms: int | None,
        max_bytes: int | None,
    ) -> ProvisionResult[StreamDefinition]:
        request = wire_codec.CreateStreamRequest(stream=name)
        if max_age_ms is not None:
            request.retention_max_age_ms = max_age_ms
        if max_bytes is not None:
            request.retention_max_bytes = max_bytes
        response = await conn.invoke(conn.stream.CreateStream, request)
        return _read_provision_result(response.outcome, response.definition)

    @staticmethod
    async def describe(conn: NexoSession, name: str) -> StreamDefinition:
        response = await conn.invoke(
            conn.stream.DescribeStream,
            wire_codec.DescribeStreamRequest(stream=name),
        )
        return _read_definition(response.definition)

    @staticmethod
    async def exists(conn: NexoSession, name: str) -> bool:
        response = await conn.invoke(
            conn.stream.StreamExists,
            wire_codec.StreamExistsRequest(stream=name),
        )
        return response.exists

    @staticmethod
    async def delete(conn: NexoSession, name: str) -> None:
        await conn.invoke(
            conn.stream.DeleteStream,
            wire_codec.DeleteStreamRequest(stream=name),
        )

    @staticmethod
    async def publish(
        conn: NexoSession,
        name: str,
        data: Any,
        *,
        key: str | bytes | None,
    ) -> int:
        response = await conn.invoke(
            conn.stream.Publish,
            wire_codec.StreamServicePublishRequest(
                stream=name,
                items=[
                    wire_codec.StreamPubItem(
                        key=_encode_stream_key(key),
                        payload=encode_data(data),
                    )
                ],
            ),
        )
        return response.seqs[0] if response.seqs else 0

    @staticmethod
    async def publish_batch(
        conn: NexoSession,
        name: str,
        items: list[StreamPublishItem[Any]],
    ) -> list[int]:
        response = await conn.invoke(
            conn.stream.Publish,
            wire_codec.StreamServicePublishRequest(
                stream=name,
                items=[
                    wire_codec.StreamPubItem(
                        key=_encode_stream_key(item.key),
                        payload=encode_data(item.data),
                    )
                    for item in items
                ],
            ),
        )
        return list(response.seqs)

    @staticmethod
    async def seek(
        conn: NexoSession,
        stream_name: str,
        group_name: str,
        target: Literal["beginning", "end"],
    ) -> None:
        await conn.invoke(
            conn.stream.Seek,
            wire_codec.SeekRequest(
                stream=stream_name,
                group=group_name,
                target=wire_codec.SEEK_TARGET_BEGINNING
                if target == "beginning"
                else wire_codec.SEEK_TARGET_END,
            ),
        )

    @staticmethod
    async def peek_dls(
        conn: NexoSession,
        stream_name: str,
        group_name: str,
        limit: int,
        offset: int,
    ) -> list[DLSEntry]:
        response = await conn.invoke(
            conn.stream.PeekDls,
            wire_codec.PeekDlsRequest(
                stream=stream_name,
                group=group_name,
                limit=limit,
                offset=offset,
            ),
        )
        return [
            {
                "seq": entry.seq,
                "reason": entry.reason,
                "attempts": entry.attempts,
                "key": bytes(entry.key) if entry.key else None,
            }
            for entry in response.entries
        ]

    @staticmethod
    async def move_to_stream(
        conn: NexoSession,
        stream_name: str,
        group_name: str,
        seq: int,
    ) -> None:
        await conn.invoke(
            conn.stream.MoveToStream,
            wire_codec.MoveToStreamRequest(
                stream=stream_name,
                group=group_name,
                seq=seq,
            ),
        )

    @staticmethod
    async def delete_dls(
        conn: NexoSession,
        stream_name: str,
        group_name: str,
        seq: int,
    ) -> None:
        await conn.invoke(
            conn.stream.DeleteDls,
            wire_codec.DeleteDlsRequest(
                stream=stream_name,
                group=group_name,
                seq=seq,
            ),
        )

    @staticmethod
    async def purge_dls(
        conn: NexoSession,
        stream_name: str,
        group_name: str,
    ) -> int:
        response = await conn.invoke(
            conn.stream.PurgeDls,
            wire_codec.PurgeDlsRequest(
                stream=stream_name,
                group=group_name,
            ),
        )
        return response.purged
