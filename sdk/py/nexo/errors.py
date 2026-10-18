from __future__ import annotations

from enum import IntEnum
from typing import Any, ClassVar, TypedDict


class ErrorCode(IntEnum):
    """Stable SDK error codes — kept identical to the former wire protocol
    values so ``error.code`` checks keep working. NO_SESSION is new: session-
    scoped RPCs fail with it when the Session stream is not open."""

    INTERNAL = 0x00
    INVALID_ARGUMENT = 0x01
    RESOURCE_NOT_FOUND = 0x02
    RESOURCE_CONFIG_CONFLICT = 0x03
    NOT_AUTHORIZED = 0x04
    FENCED = 0x05
    NOT_MEMBER = 0x06
    SLOW_CONSUMER = 0x07
    STORAGE_ERROR = 0x08
    PROTOCOL_ERROR = 0x09
    NO_SESSION = 0x0A


class ConfigurationDifference(TypedDict):
    path: str
    requested: Any
    actual: Any


class ResourceConfigurationConflictDetails(TypedDict):
    resourceKind: str
    resourceName: str
    requested: dict[str, Any]
    actual: dict[str, Any]
    differences: list[ConfigurationDifference]


class NexoError(Exception):
    def __init__(
        self,
        message: str,
        *,
        code: ErrorCode | int | None = None,
        details: Any = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.details = details


class ServerError(NexoError):
    error_code: ClassVar[ErrorCode]

    def __init__(self, message: str, *, details: Any = None) -> None:
        super().__init__(message, code=self.error_code, details=details)


class InternalError(ServerError):
    error_code = ErrorCode.INTERNAL


class InvalidArgumentError(ServerError):
    error_code = ErrorCode.INVALID_ARGUMENT


class ResourceNotFoundError(ServerError):
    error_code = ErrorCode.RESOURCE_NOT_FOUND


class ResourceConfigurationConflictError(ServerError):
    error_code = ErrorCode.RESOURCE_CONFIG_CONFLICT


class NotAuthorizedError(ServerError):
    error_code = ErrorCode.NOT_AUTHORIZED


class FencedError(ServerError):
    error_code = ErrorCode.FENCED


class NotMemberError(ServerError):
    error_code = ErrorCode.NOT_MEMBER


class SlowConsumerError(ServerError):
    error_code = ErrorCode.SLOW_CONSUMER


class StorageError(ServerError):
    error_code = ErrorCode.STORAGE_ERROR


class ProtocolError(ServerError):
    error_code = ErrorCode.PROTOCOL_ERROR


class NoSessionError(ServerError):
    error_code = ErrorCode.NO_SESSION


_ERROR_TYPES: dict[ErrorCode, type[ServerError]] = {
    error_type.error_code: error_type
    for error_type in (
        InternalError,
        InvalidArgumentError,
        ResourceNotFoundError,
        ResourceConfigurationConflictError,
        NotAuthorizedError,
        FencedError,
        NotMemberError,
        SlowConsumerError,
        StorageError,
        ProtocolError,
        NoSessionError,
    )
}


def server_error(
    code: ErrorCode | int,
    message: str,
    *,
    details: Any = None,
) -> NexoError:
    try:
        known_code = ErrorCode(code)
    except ValueError:
        return NexoError(message, code=code, details=details)
    return _ERROR_TYPES[known_code](message, details=details)


class ConnectionClosedError(NexoError):
    def __init__(self) -> None:
        super().__init__("Connection closed")


class RequestTimeoutError(NexoError):
    def __init__(self, timeout_ms: int) -> None:
        super().__init__(f"Request timeout after {timeout_ms}ms")


class RequestCancelledError(NexoError):
    def __init__(self) -> None:
        super().__init__("Request cancelled")


class NotConnectedError(NexoError):
    def __init__(self) -> None:
        super().__init__("Client not connected")
