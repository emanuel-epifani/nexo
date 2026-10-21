from __future__ import annotations

import asyncio
import inspect
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Callable, Generic, TypeVar, TypedDict

from . import ProvisionOutcome, ProvisionResult
from ..config import DEFAULT_CONFIG
from ..errors import (
    ConnectionClosedError,
    NotConnectedError,
    ProtocolError,
    RequestCancelledError,
    RequestTimeoutError,
)
from ..data import decode_data, encode_data
from ..session import NexoSession
from ..subscription import Subscription
from ..utils.concurrent import run_concurrent
from ..utils.logger import Logger
from ..wire import wire_codec

QUEUE_MAX_PUSH_ITEMS = 1024


T = TypeVar("T")
QueueHandler = Callable[[T], Any] | Callable[[T, "QueueMessageMeta"], Any]


CONSUME_TIMEOUT_MARGIN_MS = 5000


@dataclass(frozen=True)
class QueueConfig:
    visibility_timeout_ms: int
    max_deliveries: int


@dataclass(frozen=True)
class QueueDefinition:
    name: str
    config: QueueConfig


@dataclass(frozen=True)
class QueuePushItem(Generic[T]):
    data: T
    priority: int | None = None


class QueueMessageMeta(TypedDict):
    id: str


def _callback_accepts_meta(callback: Callable[..., Any]) -> bool:
    try:
        signature = inspect.signature(callback)
    except (TypeError, ValueError):
        return True
    positional = 0
    for parameter in signature.parameters.values():
        if parameter.kind == parameter.VAR_POSITIONAL:
            return True
        if parameter.kind in (
            parameter.POSITIONAL_ONLY,
            parameter.POSITIONAL_OR_KEYWORD,
        ):
            positional += 1
    return positional >= 2


def _read_definition(definition: wire_codec.QueueDefinition) -> QueueDefinition:
    return QueueDefinition(
        name=definition.name,
        config=QueueConfig(
            visibility_timeout_ms=definition.visibility_timeout_ms,
            max_deliveries=definition.max_deliveries,
        ),
    )


def _read_provision_result(
    outcome_proto: int, definition: wire_codec.QueueDefinition
) -> ProvisionResult[QueueDefinition]:
    if outcome_proto == wire_codec.PROVISION_OUTCOME_CREATED:
        outcome = ProvisionOutcome.CREATED
    elif outcome_proto == wire_codec.PROVISION_OUTCOME_UNCHANGED:
        outcome = ProvisionOutcome.UNCHANGED
    else:
        raise ProtocolError("Unknown queue provision outcome")
    return ProvisionResult(status=outcome, definition=_read_definition(definition))


def _validate_priority(priority: int | None) -> None:
    if priority is not None and (
        not isinstance(priority, int)
        or isinstance(priority, bool)
        or priority < 0
        or priority > 0xFF
    ):
        raise ValueError("priority must be an integer between 0 and 255")


class QueueCommands:
    @staticmethod
    async def create(
        session: NexoSession,
        name: str,
        *,
        visibility_timeout_ms: int | None,
        max_deliveries: int | None,
    ) -> ProvisionResult[QueueDefinition]:
        kwargs: dict[str, Any] = {"queue": name}
        if visibility_timeout_ms is not None:
            kwargs["visibility_timeout_ms"] = visibility_timeout_ms
        if max_deliveries is not None:
            kwargs["max_deliveries"] = max_deliveries
        request = wire_codec.CreateQueueRequest(**kwargs)
        response = await session.invoke(session.queue.CreateQueue, request)
        return _read_provision_result(response.outcome, response.definition)

    @staticmethod
    async def describe(session: NexoSession, name: str) -> QueueDefinition:
        response = await session.invoke(
            session.queue.DescribeQueue,
            wire_codec.DescribeQueueRequest(queue=name),
        )
        return _read_definition(response.definition)

    @staticmethod
    async def exists(session: NexoSession, name: str) -> bool:
        response = await session.invoke(
            session.queue.QueueExists,
            wire_codec.QueueExistsRequest(queue=name),
        )
        return response.exists

    @staticmethod
    async def delete(session: NexoSession, name: str) -> None:
        await session.invoke(
            session.queue.DeleteQueue,
            wire_codec.DeleteQueueRequest(queue=name),
        )

    @staticmethod
    async def push(
        session: NexoSession,
        name: str,
        data: Any,
        *,
        priority: int | None,
    ) -> None:
        item = wire_codec.PushItem(
            payload=encode_data(data),
            **({"priority": priority} if priority is not None else {}),
        )
        await session.invoke(
            session.queue.Push,
            wire_codec.PushRequest(queue=name, items=[item]),
        )

    @staticmethod
    async def push_batch(
        session: NexoSession,
        name: str,
        items: list[QueuePushItem[Any]],
    ) -> None:
        proto_items = []
        for item in items:
            proto_item = wire_codec.PushItem(
                payload=encode_data(item.data),
                **(
                    {"priority": item.priority}
                    if item.priority is not None
                    else {}
                ),
            )
            proto_items.append(proto_item)
        await session.invoke(
            session.queue.Push,
            wire_codec.PushRequest(queue=name, items=proto_items),
        )

    @staticmethod
    async def consume(
        session: NexoSession,
        name: str,
        batch_size: int,
        wait_ms: int,
    ) -> list[dict[str, Any]]:
        response = await session.invoke(
            session.queue.Consume,
            wire_codec.ConsumeRequest(
                queue=name,
                batch_size=batch_size,
                wait_ms=wait_ms,
            ),
            timeout_ms=wait_ms + CONSUME_TIMEOUT_MARGIN_MS,
        )
        return [
            {
                "id": message.id.hex(),
                "delivery_token": message.delivery_token,
                "data": decode_data(message.payload),
            }
            for message in response.messages
        ]

    @staticmethod
    def ack(
        session: NexoSession,
        name: str,
        message_id: str,
        delivery_token: int,
    ) -> None:
        session.invoke_fire_and_forget(
            session.queue.Ack,
            wire_codec.AckRequest(
                queue=name,
                id=bytes.fromhex(message_id),
                delivery_token=delivery_token,
            ),
        )

    @staticmethod
    def nack(
        session: NexoSession,
        name: str,
        message_id: str,
        delivery_token: int,
        reason: str,
    ) -> None:
        session.invoke_fire_and_forget(
            session.queue.Nack,
            wire_codec.NackRequest(
                queue=name,
                id=bytes.fromhex(message_id),
                delivery_token=delivery_token,
                reason=reason,
            ),
        )

    @staticmethod
    async def peek_dlq(
        session: NexoSession,
        name: str,
        limit: int,
        offset: int,
    ) -> dict[str, Any]:
        response = await session.invoke(
            session.queue.PeekDlq,
            wire_codec.PeekDlqRequest(queue=name, limit=limit, offset=offset),
        )
        return {
            "total": response.total,
            "items": [
                {
                    "id": message.id.hex(),
                    "data": decode_data(message.payload),
                    "attempts": message.attempts,
                    "failure_reason": message.failure_reason,
                }
                for message in response.messages
            ],
        }

    @staticmethod
    async def move_to_queue(
        session: NexoSession,
        name: str,
        message_id: str,
    ) -> bool:
        response = await session.invoke(
            session.queue.MoveToQueue,
            wire_codec.MoveToQueueRequest(
                queue=name,
                message_id=bytes.fromhex(message_id),
            ),
        )
        return response.found

    @staticmethod
    async def delete_dlq(
        session: NexoSession,
        name: str,
        message_id: str,
    ) -> bool:
        response = await session.invoke(
            session.queue.DeleteDlq,
            wire_codec.DeleteDlqRequest(
                queue=name,
                message_id=bytes.fromhex(message_id),
            ),
        )
        return response.found

    @staticmethod
    async def purge_dlq(session: NexoSession, name: str) -> int:
        response = await session.invoke(
            session.queue.PurgeDlq,
            wire_codec.PurgeDlqRequest(queue=name),
        )
        return response.purged


class NexoDLQ:
    def __init__(self, session: NexoSession, queue_name: str, logger: Logger) -> None:
        self._session = session
        self._queue_name = queue_name
        self._logger = logger

    async def peek(
        self,
        *,
        limit: int = DEFAULT_CONFIG.queue.peek_limit,
        offset: int = DEFAULT_CONFIG.queue.peek_offset,
    ) -> dict[str, Any]:
        self._logger.debug(
            f"[DLQ:{self._queue_name}] Peeking {limit} messages at offset {offset}"
        )
        return await QueueCommands.peek_dlq(
            self._session,
            self._queue_name,
            limit,
            offset,
        )

    async def replay(self, message_id: str) -> bool:
        self._logger.debug(
            f"[DLQ:{self._queue_name}] Moving message {message_id} to main queue"
        )
        return await QueueCommands.move_to_queue(
            self._session,
            self._queue_name,
            message_id,
        )

    async def delete(self, message_id: str) -> bool:
        self._logger.debug(
            f"[DLQ:{self._queue_name}] Deleting message {message_id}"
        )
        return await QueueCommands.delete_dlq(
            self._session,
            self._queue_name,
            message_id,
        )

    async def purge(self) -> int:
        self._logger.debug(f"[DLQ:{self._queue_name}] Purging all messages")
        return await QueueCommands.purge_dlq(self._session, self._queue_name)


class QueueSubscription(Generic[T]):
    def __init__(
        self,
        session: NexoSession,
        queue_name: str,
        logger: Logger,
        callback: QueueHandler[T],
        batch_size: int,
        wait_ms: int,
        concurrency: int,
        stop_timeout_ms: int,
    ) -> None:
        self._session = session
        self._queue_name = queue_name
        self._logger = logger
        self._callback: Callable[..., Any] = callback
        self._callback_wants_meta = _callback_accepts_meta(callback)
        self._batch_size = batch_size
        self._wait_ms = wait_ms
        self._concurrency = concurrency
        self._stop_timeout_ms = stop_timeout_ms
        self._active = False
        self._loop_task: asyncio.Task[None] | None = None
        self._consume_task: asyncio.Task[list[dict[str, Any]]] | None = None
        self._terminal_error: BaseException | None = None

    @property
    def completion(self) -> asyncio.Task[None]:
        assert self._loop_task is not None
        return self._loop_task

    @property
    def error(self) -> BaseException | None:
        return self._terminal_error

    def start(self) -> None:
        self._active = True
        self._loop_task = asyncio.create_task(self._loop())
        self._loop_task.add_done_callback(self._on_done)

    def _on_done(self, task: asyncio.Task[None]) -> None:
        self._active = False
        if task.cancelled():
            return
        error = task.exception()
        if error is not None:
            self._logger.error(
                f"[CRITICAL] Queue loop crashed for {self._queue_name}",
                error,
            )

    async def stop(self) -> None:
        self._active = False
        if self._consume_task is not None and not self._consume_task.done():
            self._consume_task.cancel()
        if self._loop_task is None:
            return
        try:
            await asyncio.wait_for(
                asyncio.shield(self._loop_task),
                timeout=self._stop_timeout_ms / 1000.0,
            )
        except asyncio.TimeoutError as error:
            self._loop_task.cancel()
            try:
                await self._loop_task
            except asyncio.CancelledError:
                pass
            raise TimeoutError(
                f"Queue subscription stop timed out after {self._stop_timeout_ms}ms"
            ) from error

    async def _loop(self) -> None:
        try:
            while self._active:
                if not self._session.is_connected:
                    await asyncio.sleep(
                        DEFAULT_CONFIG.connection.backoff_short_ms / 1000.0
                    )
                    continue
                try:
                    self._consume_task = asyncio.create_task(
                        QueueCommands.consume(
                            self._session,
                            self._queue_name,
                            self._batch_size,
                            self._wait_ms,
                        )
                    )
                    messages = await self._consume_task
                    self._consume_task = None
                    if not messages:
                        continue

                    async def process_message(message: dict[str, Any]) -> None:
                        if not self._active:
                            return
                        try:
                            if self._callback_wants_meta:
                                result = self._callback(
                                    message["data"],
                                    {"id": message["id"]},
                                )
                            else:
                                result = self._callback(message["data"])
                            if asyncio.iscoroutine(result):
                                await result
                            QueueCommands.ack(
                                self._session,
                                self._queue_name,
                                message["id"],
                                message["delivery_token"],
                            )
                        except Exception as error:
                            if not self._session.is_connected:
                                return
                            reason = str(error)
                            self._logger.error(
                                f"[Queue:{self._queue_name}] Consumer error, "
                                f"sending NACK. Reason: {reason}"
                            )
                            QueueCommands.nack(
                                self._session,
                                self._queue_name,
                                message["id"],
                                message["delivery_token"],
                                reason,
                            )

                    await run_concurrent(
                        messages,
                        self._concurrency,
                        process_message,
                    )
                except asyncio.CancelledError:
                    if not self._active:
                        break
                    raise
                except (
                    ConnectionClosedError,
                    NotConnectedError,
                    RequestCancelledError,
                    RequestTimeoutError,
                ):
                    if not self._active:
                        break
                    await asyncio.sleep(
                        DEFAULT_CONFIG.connection.backoff_short_ms / 1000.0
                    )
                except Exception as error:
                    self._terminal_error = error
                    self._logger.error(
                        f"[Queue:{self._queue_name}] Consumer stopping: {error}"
                    )
                    break
        finally:
            self._active = False
            self._consume_task = None


class NexoQueue(Generic[T]):
    def __init__(self, session: NexoSession, name: str, logger: Logger) -> None:
        self._session = session
        self.name = name
        self._logger = logger
        self._dlq = NexoDLQ(session, name, logger)

    @property
    def dlq(self) -> NexoDLQ:
        return self._dlq

    async def push(self, data: T, *, priority: int | None = None) -> None:
        _validate_priority(priority)
        await QueueCommands.push(
            self._session,
            self.name,
            data,
            priority=priority,
        )

    async def push_batch(
        self,
        items: Sequence[QueuePushItem[T] | Mapping[str, Any]],
    ) -> None:
        if not items:
            return
        if len(items) > QUEUE_MAX_PUSH_ITEMS:
            raise ValueError(
                f"Push batch too large: {len(items)} items "
                f"(max: {QUEUE_MAX_PUSH_ITEMS})"
            )
        normalized: list[QueuePushItem[Any]] = []
        for item in items:
            if isinstance(item, QueuePushItem):
                normalized_item = item
            elif isinstance(item, Mapping):
                if "options" in item:
                    raise TypeError("Queue batch options must be direct item fields")
                if "data" not in item:
                    raise ValueError("Queue batch item requires data")
                normalized_item = QueuePushItem(
                    data=item["data"],
                    priority=item.get("priority"),
                )
            else:
                raise TypeError("Queue batch items must be QueuePushItem or mapping")
            _validate_priority(normalized_item.priority)
            normalized.append(normalized_item)
        await QueueCommands.push_batch(self._session, self.name, normalized)

    async def subscribe(
        self,
        callback: QueueHandler[T],
        *,
        batch_size: int = DEFAULT_CONFIG.queue.batch_size,
        wait_ms: int = DEFAULT_CONFIG.queue.wait_ms,
        concurrency: int = DEFAULT_CONFIG.queue.concurrency,
    ) -> Subscription[T]:
        if not isinstance(batch_size, int) or isinstance(batch_size, bool) or batch_size < 1:
            raise ValueError(f"batch_size must be >= 1, got {batch_size}")
        if not isinstance(wait_ms, int) or isinstance(wait_ms, bool) or wait_ms < 1:
            raise ValueError(f"wait_ms must be >= 1, got {wait_ms}")
        if not isinstance(concurrency, int) or isinstance(concurrency, bool) or concurrency < 1:
            raise ValueError(f"concurrency must be >= 1, got {concurrency}")

        await QueueCommands.describe(self._session, self.name)
        consumer = QueueSubscription[T](
            self._session,
            self.name,
            self._logger,
            callback,
            batch_size,
            wait_ms,
            concurrency,
            DEFAULT_CONFIG.queue.stop_timeout_ms,
        )
        consumer.start()
        return Subscription(
            stop_fn=consumer.stop,
            active_fn=lambda: consumer._active,
            completion=consumer.completion,
            error_fn=lambda: consumer.error,
        )


class NexoQueueFacade:
    def __init__(self, session: NexoSession, logger: Logger) -> None:
        self._session = session
        self._logger = logger

    async def create(
        self,
        name: str,
        *,
        visibility_timeout_ms: int | None = None,
        max_deliveries: int | None = None,
    ) -> ProvisionResult[QueueDefinition]:
        return await QueueCommands.create(
            self._session,
            name,
            visibility_timeout_ms=visibility_timeout_ms,
            max_deliveries=max_deliveries,
        )

    async def describe(self, name: str) -> QueueDefinition:
        return await QueueCommands.describe(self._session, name)

    async def get(self, name: str) -> NexoQueue[Any]:
        await self.describe(name)
        return NexoQueue(self._session, name, self._logger)

    async def exists(self, name: str) -> bool:
        return await QueueCommands.exists(self._session, name)

    async def delete(self, name: str) -> None:
        await QueueCommands.delete(self._session, name)
