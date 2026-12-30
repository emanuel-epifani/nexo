from __future__ import annotations
from dataclasses import dataclass, field
from typing import Final

DEFAULT_HOST: Final[str] = "127.0.0.1"
DEFAULT_PORT: Final[int] = 7654

# Only tells a stuck callback from a slow one: no working callback should reach it.
CALLBACK_TIMEOUT_MS: Final[int] = 30 * 60 * 1000


@dataclass(frozen=True)
class NexoConnectionConfig:
    host: str = DEFAULT_HOST
    port: int = DEFAULT_PORT
    request_timeout_ms: int = 15000
    reconnect_delay_ms: int = 1500
    backoff_short_ms: int = 1000
    backoff_long_ms: int = 2000


@dataclass(frozen=True)
class _QueueDefaults:
    wait_ms: int = 20000
    concurrency: int = 16
    stop_timeout_ms: int = 5000
    callback_timeout_ms: int = CALLBACK_TIMEOUT_MS
    peek_limit: int = 10
    peek_offset: int = 0


@dataclass(frozen=True)
class _StreamDefaults:
    min_batch_size: int = 100
    key_batch_size: int = 32
    wait_ms: int = 20000
    concurrency: int = 16
    stop_timeout_ms: int = 30000
    callback_timeout_ms: int = CALLBACK_TIMEOUT_MS
    max_buffered_bytes: int = 20 * 1024 * 1024


@dataclass(frozen=True)
class _PubSubDefaults:
    # More than one network read can carry, so only a slow callback fills it.
    listener_queue_capacity: int = 4096


@dataclass(frozen=True)
class _LoggerDefaults:
    level: str = "ERROR"


@dataclass(frozen=True)
class _DefaultConfig:
    connection: NexoConnectionConfig = field(default_factory=NexoConnectionConfig)
    queue: _QueueDefaults = field(default_factory=_QueueDefaults)
    stream: _StreamDefaults = field(default_factory=_StreamDefaults)
    pubsub: _PubSubDefaults = field(default_factory=_PubSubDefaults)
    logger: _LoggerDefaults = field(default_factory=_LoggerDefaults)


DEFAULT_CONFIG: Final[_DefaultConfig] = _DefaultConfig()
