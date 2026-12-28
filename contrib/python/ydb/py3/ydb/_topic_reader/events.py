import asyncio
import threading
from dataclasses import dataclass, field
from typing import Awaitable, Callable, Optional, Union

from ..issues import ClientInternalError

__all__ = [
    "OnCommit",
    "OnPartitionGetStartOffsetRequest",
    "OnPartitionGetStartOffsetResponse",
    "OnPartitionSessionStart",
    "OnPartitionSessionStop",
    "OnInitPartition",
    "OnShutdownPartition",
    "EventHandler",
]


class BaseReaderEvent:
    pass


@dataclass
class OnCommit(BaseReaderEvent):
    topic: str
    offset: int


@dataclass
class OnPartitionGetStartOffsetRequest(BaseReaderEvent):
    topic: str
    partition_id: int


@dataclass
class OnPartitionGetStartOffsetResponse:
    start_offset: Optional[int]


@dataclass
class OnPartitionSessionStart(BaseReaderEvent):
    """
    Server assigned a partition to the reader. No data is read from the partition until confirm() is called.
    confirm() may be called after the handler returns, from any thread.
    """

    topic: str
    partition_id: int
    committed_offset: int
    """All messages with offset less than committed_offset are committed by the consumer."""
    read_offset: int
    """Offset the server will start reading from if confirm() is called without read_offset."""
    end_offset: int
    """Offset after the last message in the partition at the moment of the assignment."""

    _confirm_callback: Callable[[Optional[int], Optional[int]], None] = field(repr=False, compare=False)
    _confirmed: bool = field(default=False, init=False, repr=False, compare=False)
    _confirm_lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False, compare=False)

    def confirm(self, read_offset: Optional[int] = None, commit_offset: Optional[int] = None) -> None:
        """
        Start reading the partition.

        :param read_offset: read messages starting from this offset. The server checks that it is not less than
            the committed offset and closes the read session otherwise.
        :param commit_offset: all messages with offset less than commit_offset are processed by the client,
            the server commits this position if it is not committed yet.
        """
        with self._confirm_lock:
            if self._confirmed:
                raise ValueError("partition session start is already confirmed")
            self._confirmed = True
        self._confirm_callback(read_offset, commit_offset)


@dataclass
class OnPartitionSessionStop(BaseReaderEvent):
    topic: str
    partition_id: int
    committed_offset: int
    graceful: bool


class OnInitPartition(BaseReaderEvent):
    pass


class OnShutdownPartition:
    pass


TopicEventDispatchType = Optional[OnPartitionGetStartOffsetResponse]


class EventHandler:
    def on_commit(self, event: OnCommit) -> Union[None, Awaitable[None]]:
        return None

    def on_partition_get_start_offset(
        self,
        event: OnPartitionGetStartOffsetRequest,
    ) -> Union[OnPartitionGetStartOffsetResponse, Awaitable[OnPartitionGetStartOffsetResponse]]:
        return OnPartitionGetStartOffsetResponse(start_offset=None)

    def on_partition_session_start(self, event: OnPartitionSessionStart) -> Union[None, Awaitable[None]]:
        """
        Override to confirm partitions manually. The overridden method must call event.confirm(),
        now or later, otherwise the partition is never read.
        By default confirms immediately with the offset returned by on_partition_get_start_offset.
        """
        return self._confirm_with_start_offset(event)

    def on_partition_session_stop(self, event: OnPartitionSessionStop) -> Union[None, Awaitable[None]]:
        return None

    def on_init_partition(self, event: OnInitPartition) -> Union[None, Awaitable[None]]:
        return None

    def on_shutdown_partition(self, event: OnShutdownPartition) -> Union[None, Awaitable[None]]:
        return None

    async def _confirm_with_start_offset(self, event: OnPartitionSessionStart) -> None:
        resp = await self._dispatch(OnPartitionGetStartOffsetRequest(event.topic, event.partition_id))
        event.confirm(read_offset=None if resp is None else resp.start_offset)

    async def _dispatch(self, event: BaseReaderEvent) -> TopicEventDispatchType:
        if isinstance(event, OnCommit):
            commit_result = self.on_commit(event)
            if asyncio.iscoroutine(commit_result):
                await commit_result
            return None
        elif isinstance(event, OnPartitionGetStartOffsetRequest):
            offset_result = self.on_partition_get_start_offset(event)
            if asyncio.iscoroutine(offset_result):
                return await offset_result
            return offset_result  # type: ignore[return-value]
        elif isinstance(event, OnPartitionSessionStart):
            start_result = self.on_partition_session_start(event)
            if start_result is not None:
                await start_result
            return None
        elif isinstance(event, OnPartitionSessionStop):
            stop_result = self.on_partition_session_stop(event)
            if stop_result is not None:
                await stop_result
            return None
        elif isinstance(event, OnInitPartition):
            init_result = self.on_init_partition(event)
            if asyncio.iscoroutine(init_result):
                await init_result
            return None
        elif isinstance(event, OnShutdownPartition):
            shutdown_result = self.on_shutdown_partition(event)
            if asyncio.iscoroutine(shutdown_result):
                await shutdown_result
            return None
        else:
            raise ClientInternalError("Unsupported topic reader event")
