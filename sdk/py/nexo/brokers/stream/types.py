from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Generic, TypeVar, TypedDict


T = TypeVar("T")


class StreamMessageMeta(TypedDict):
    seq: int
    key: bytes | None


StreamHandler = Callable[[T, StreamMessageMeta], Any] | Callable[[T], Any]


@dataclass(frozen=True)
class StreamRetention:
    max_age_ms: int | None
    max_bytes: int | None


@dataclass(frozen=True)
class StreamConfig:
    retention: StreamRetention
    max_ack_pending: int
    max_ack_pending_bytes: int
    ack_wait_ms: int
    max_deliveries: int


@dataclass(frozen=True)
class StreamDefinition:
    name: str
    config: StreamConfig


@dataclass(frozen=True)
class StreamPublishItem(Generic[T]):
    data: T
    key: str | bytes | None = None


class DLSEntry(TypedDict):
    seq: int
    reason: str
    attempts: int
    key: bytes | None
