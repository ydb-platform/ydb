from __future__ import annotations

import asyncio
import concurrent.futures
import datetime
import gzip
import time
import typing
from collections import deque
from typing import Deque, AsyncIterator, Union, List, Optional, Dict, Callable, Tuple

import logging

import ydb
from .topic_writer import (
    PublicWriterSettings,
    WriterSettings,
    PublicMessage,
    PublicWriterInitInfo,
    InternalMessage,
    TopicWriterStopped,
    TopicWriterError,
    TopicWriterPartitionSplitError,
    TopicWriterClosedError,
    TopicWriterBufferFullError,
    internal_message_size_bytes,
    messages_to_proto_requests,
    PublicWriteResult,
    PublicWriteResultTypes,
    Message,
)
from .. import (
    _apis,
    issues,
)
from .._utilities import AtomicCounter
from .._errors import ErrorRetryInfo, check_retriable_error
from ..retries import RetrySettings
from ..observability.metrics import TopicWriterMetrics, create_topic_writer_metrics
from .._grpc.grpcwrapper.ydb_topic_public_types import PublicCodec
from .._grpc.grpcwrapper.ydb_topic import (
    UpdateTokenRequest,
    UpdateTokenResponse,
    StreamWriteMessage,
    TransactionIdentity,
    WriterMessagesFromServerToClient,
)
from .._grpc.grpcwrapper.common_utils import (
    IGrpcWrapperAsyncIO,
    SupportedDriverType,
    GrpcWrapperAsyncIO,
)

from ..query.base import TxEvent

if typing.TYPE_CHECKING:
    from ..query.transaction import BaseQueryTxContext

from .._constants import DEFAULT_INITIAL_RESPONSE_TIMEOUT

logger = logging.getLogger(__name__)

_WRITER_CODEC_NAMES = {
    PublicCodec.UNSPECIFIED: "unspecified",
    PublicCodec.RAW: "raw",
    PublicCodec.GZIP: "gzip",
    PublicCodec.LZOP: "lzop",
    PublicCodec.ZSTD: "zstd",
}


class _TopicWriterStreamClosedError(RuntimeError):
    pass


class _TopicWriterInitTimeout(TopicWriterError):
    pass


def _writer_codec_name(codec: Optional[int]) -> str:
    if codec is None:
        return "unspecified"
    return _WRITER_CODEC_NAMES.get(codec, str(codec))


def _check_unkeyed(messages: Union[Message, List[Message]]) -> None:
    batch = messages if isinstance(messages, list) else (messages,)
    for message in batch:
        if isinstance(message, PublicMessage) and message.key is not None:
            raise TopicWriterError("A message with a partition key requires a multiwriter")


class WriterBuffer:
    """Track the soft limits for accepted messages until delivery completes."""

    def __init__(self, max_bytes: Optional[int], max_messages: Optional[int], timeout: Optional[float]):
        self.max_bytes = max_bytes
        self.max_messages = max_messages
        self.timeout = timeout
        self.bytes = 0
        self.messages = 0
        self.updated = asyncio.Event()

    def is_full(self) -> bool:
        return (self.max_bytes is not None and self.bytes >= self.max_bytes) or (
            self.max_messages is not None and self.messages >= self.max_messages
        )

    def deadline(self) -> Optional[float]:
        return None if self.timeout is None else asyncio.get_running_loop().time() + self.timeout

    async def wait_for_space(self, check_open: Callable[[], None], deadline: Optional[float]) -> None:
        while self.is_full():
            check_open()
            self.updated.clear()
            if deadline is None:
                await self.updated.wait()
                continue
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                assert self.timeout is not None
                raise TopicWriterBufferFullError(
                    "Topic writer buffer full: no free space within %.1f s"
                    " (buffer_bytes=%d, max_bytes=%s, buffer_msgs=%d, max_msgs=%s)"
                    % (self.timeout, self.bytes, self.max_bytes, self.messages, self.max_messages)
                )
            try:
                await asyncio.wait_for(self.updated.wait(), remaining)
            except asyncio.TimeoutError:
                pass
        check_open()

    def add(self, size: int, count: int) -> None:
        self.bytes += size
        self.messages += count

    def release(self, size: int) -> None:
        self.bytes -= size
        self.messages -= 1
        self.updated.set()


def _identity_encoder(data: bytes) -> bytes:
    return data


class _TimedEncoderError(Exception):
    def __init__(self, duration: float, error: BaseException) -> None:
        self.duration = duration
        self.error = error
        super().__init__(duration, error)


def _encode_with_duration(encoder: Callable[[bytes], bytes], data: bytes) -> Tuple[bytes, float]:
    started_at = time.monotonic()
    try:
        encoded = encoder(data)
    except BaseException as error:
        raise _TimedEncoderError(time.monotonic() - started_at, error) from error
    return encoded, time.monotonic() - started_at


def _select_codec_by_compressed_size(
    available_codecs: List[PublicCodec],
    encoders: Dict[PublicCodec, Callable[[bytes], bytes]],
    test_data: List[bytes],
) -> PublicCodec:
    min_codec = available_codecs[0]
    min_size: Optional[int] = None
    for codec in available_codecs:
        encoder = encoders[codec]
        size = sum(len(encoder(data)) for data in test_data)
        if min_size is None or size < min_size:
            min_codec = codec
            min_size = size
    return min_codec


class WriterAsyncIO:
    _loop: asyncio.AbstractEventLoop
    _reconnector: "WriterAsyncIOReconnector"
    _closed: bool
    _parent: typing.Any  # need for prevent close parent client by GC

    def __init__(
        self,
        driver: SupportedDriverType,
        settings: PublicWriterSettings,
        _client=None,
    ):
        self._loop = asyncio.get_running_loop()
        self._closed = False
        self._reconnector = WriterAsyncIOReconnector(driver=driver, settings=WriterSettings(settings))
        self._parent = _client

    async def __aenter__(self) -> "WriterAsyncIO":
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        try:
            await self.close()
        except BaseException:
            if exc_val is None:
                raise

    def __del__(self):
        if self._closed or self._loop.is_closed():
            return
        try:
            logger.debug("Topic writer was not closed properly. Consider using method close().")
            task = self._loop.create_task(self.close(flush=False))
            task.set_name("close writer")
        except BaseException:
            logger.warning("Something went wrong during writer close in __del__")

    async def close(self, *, flush: bool = True):
        first_close = not self._closed
        if first_close:
            logger.debug("Close topic writer")
            self._closed = True

        try:
            await self._reconnector.close(flush)
        except asyncio.CancelledError:
            if not first_close:
                raise
            self._reconnector._stop(TopicWriterStopped())
            try:
                await self._reconnector.close(flush=False)
            except BaseException:
                pass
            raise
        if first_close:
            logger.debug("Topic writer was closed")

    def _check_closed(self) -> None:
        if self._closed:
            raise TopicWriterClosedError()

    async def write_with_ack(
        self,
        messages: Union[Message, List[Message]],
    ) -> Union[PublicWriteResultTypes, List[PublicWriteResultTypes]]:
        """
        IT IS SLOWLY WAY. IT IS BAD CHOICE IN MOST CASES.
        It is recommended to use write with optionally flush or write_with_ack_futures and receive acks by wait futures.

        send one or number of messages to server and wait acks.

        For wait with timeout use asyncio.wait_for.
        """
        logger.debug(
            "write_with_ack %s messages",
            len(messages) if isinstance(messages, list) else 1,
        )
        futures = await self.write_with_ack_future(messages)
        if not isinstance(futures, list):
            futures = [futures]

        await asyncio.wait(futures)
        results = [f.result() for f in futures]

        return results if isinstance(messages, list) else results[0]

    async def write_with_ack_future(
        self,
        messages: Union[Message, List[Message]],
    ) -> Union[asyncio.Future, List[asyncio.Future]]:
        """
        send one or number of messages to server.
        return feature, which can be waited for check send result.

        Usually it is fast method, but can wait if internal buffer is full.

        For wait with timeout use asyncio.wait_for.
        """
        self._check_closed()
        logger.debug(
            "write_with_ack_future %s messages",
            len(messages) if isinstance(messages, list) else 1,
        )
        input_single_message = not isinstance(messages, list)
        _check_unkeyed(messages)
        batch = messages if isinstance(messages, list) else [messages]
        converted_messages = [PublicMessage._create_message(source) for source in batch]

        futures = await self._reconnector.write_with_ack_future(converted_messages)
        if input_single_message:
            return futures[0]
        else:
            return futures

    async def write(
        self,
        messages: Union[Message, List[Message]],
    ):
        """
        send one or number of messages to server.
        it put message to internal buffer

        For wait with timeout use asyncio.wait_for.
        """
        logger.debug(
            "write %s messages",
            len(messages) if isinstance(messages, list) else 1,
        )
        await self.write_with_ack_future(messages)

    async def flush(self):
        """
        Force send all messages from internal buffer and wait acks from server for all
        messages.

        For wait with timeout use asyncio.wait_for.
        """
        self._check_closed()
        logger.debug("flush writer")
        return await self._reconnector.flush()

    async def _write_routed_message(self, message: PublicMessage) -> asyncio.Future:
        (ack,) = await self._reconnector.write_with_ack_future([message])
        return ack

    async def wait_init(self) -> PublicWriterInitInfo:
        """
        wait while real connection will be established to server.

        For wait with timeout use asyncio.wait_for()
        """
        self._check_closed()
        logger.debug("wait writer init")
        return await self._reconnector.wait_init()


class TxWriterAsyncIO(WriterAsyncIO):
    _tx: "BaseQueryTxContext"

    def __init__(
        self,
        tx: "BaseQueryTxContext",
        driver: SupportedDriverType,
        settings: PublicWriterSettings,
        _client=None,
        _is_implicit=False,
    ):
        self._tx = tx
        self._loop = asyncio.get_running_loop()
        self._closed = False
        self._reconnector = WriterAsyncIOReconnector(driver=driver, settings=WriterSettings(settings), tx=self._tx)
        self._parent = _client
        self._is_implicit = _is_implicit

        # For some reason, creating partition could conflict with other session operations.
        # Could be removed later.
        self._first_write = True

        tx._add_callback(TxEvent.BEFORE_COMMIT, self._on_before_commit, self._loop)
        tx._add_callback(TxEvent.BEFORE_ROLLBACK, self._on_before_rollback, self._loop)

    async def write(
        self,
        messages: Union[Message, List[Message]],
    ):
        """
        send one or number of messages to server.
        it put message to internal buffer

        For wait with timeout use asyncio.wait_for.
        """
        if self._first_write:
            _check_unkeyed(messages)
            self._first_write = False
            return await super().write_with_ack(messages)
        return await super().write(messages)

    async def _on_before_commit(self, tx: "BaseQueryTxContext"):
        if self._is_implicit:
            return
        await self.close()

    async def _on_before_rollback(self, tx: "BaseQueryTxContext"):
        if self._is_implicit:
            return
        await self.close(flush=False)


class WriterAsyncIOReconnector:
    _static_id_counter = AtomicCounter()

    _closed: bool
    _close_task: Optional[asyncio.Task]
    _loop: asyncio.AbstractEventLoop
    _credentials: Union[ydb.credentials.Credentials, None]
    _driver: ydb.aio.Driver
    _init_message: StreamWriteMessage.InitRequest
    _stream_connected: asyncio.Event
    _settings: WriterSettings
    _metrics: TopicWriterMetrics
    _codec: Optional[PublicCodec]
    _codec_functions: Dict[PublicCodec, Callable[[bytes], bytes]]
    _encode_executor: Optional[concurrent.futures.Executor]
    _codec_selector_batch_num: int
    _codec_selector_last_codec: Optional[PublicCodec]
    _codec_selector_check_batches_interval: int
    _tx: Optional["BaseQueryTxContext"]

    if typing.TYPE_CHECKING:
        _messages_for_encode: asyncio.Queue[List[InternalMessage]]
    else:
        _messages_for_encode: asyncio.Queue
    _messages: Deque[InternalMessage]
    _messages_future: Deque[asyncio.Future]
    _new_messages: asyncio.Queue
    _background_tasks: List[asyncio.Task]

    _state_changed: asyncio.Event
    if typing.TYPE_CHECKING:
        _stop_reason: asyncio.Future[BaseException]
    else:
        _stop_reason: asyncio.Future
    _init_info: Optional[PublicWriterInitInfo]

    def __init__(
        self, driver: SupportedDriverType, settings: WriterSettings, tx: Optional["BaseQueryTxContext"] = None
    ):
        self._closed = False
        self._close_task = None
        self._id = WriterAsyncIOReconnector._static_id_counter.inc_and_get()
        self._loop = asyncio.get_running_loop()
        self._driver = driver  # type: ignore[assignment]
        self._credentials = driver._credentials
        self._init_message = settings.create_init_request()
        self._new_messages = asyncio.Queue()
        self._init_info = None
        self._stream_connected = asyncio.Event()
        self._settings = settings
        self._tx = tx

        self._codec_functions: Dict[PublicCodec, Callable[[bytes], bytes]] = {
            PublicCodec(PublicCodec.RAW): _identity_encoder,
            PublicCodec(PublicCodec.GZIP): gzip.compress,
        }

        if settings.encoders:
            self._codec_functions.update(settings.encoders)

        self._encode_executor = settings.encoder_executor

        self._codec_selector_batch_num = 0
        self._codec_selector_last_codec = None
        self._codec_selector_check_batches_interval = 10000

        self._codec: Optional[PublicCodec] = self._settings.codec
        if self._codec is not None and self._codec not in self._codec_functions:
            known_codecs = sorted(self._codec_functions.keys())
            raise ValueError("Unknown codec for writer: %s, supported codecs: %s" % (self._codec, known_codecs))

        self._last_known_seq_no = 0
        self._messages_for_encode = asyncio.Queue()
        self._messages = deque()
        self._messages_future = deque()
        self._new_messages = asyncio.Queue()
        self._buffer = None
        if settings.max_buffer_size_bytes is not None or settings.max_buffer_messages is not None:
            self._buffer = WriterBuffer(
                settings.max_buffer_size_bytes, settings.max_buffer_messages, settings.buffer_wait_timeout_sec
            )
        self._metrics = create_topic_writer_metrics(
            driver,
            settings.topic,
            settings.writer_name,
            buffer=self._buffer,
        )
        self._stop_reason = self._loop.create_future()
        connection_task = asyncio.create_task(self._connection_loop())
        connection_task.set_name("connection_loop")
        encode_task = asyncio.create_task(self._encode_loop())
        encode_task.set_name("encode_loop")
        self._background_tasks = [connection_task, encode_task]

        self._state_changed = asyncio.Event()
        logger.debug("init writer reconnector id=%s", self._id)

    async def close(self, flush: bool):
        close_task = self._close_task
        if close_task is None:
            self._closed = True
            if self._buffer is not None:
                self._buffer.updated.set()
            self._state_changed.set()
            close_task = asyncio.create_task(self._close(flush))
            close_task.set_name("writer reconnector close")
            self._close_task = close_task
        elif not flush and not close_task.done() and self._messages_future:
            self._stop(TopicWriterStopped())

        drained = await asyncio.shield(close_task)
        if flush and not drained:
            raise TopicWriterStopped()

    async def _close(self, flush: bool):
        logger.debug("Close writer reconnector id=%s", self._id)
        try:
            if flush:
                await self.flush()
                # A caller can cancel its result future before the server acknowledges the write.
                while self._messages_future and not self._stop_reason.done():
                    self._state_changed.clear()
                    await self._state_changed.wait()
            drained = not self._messages_future
        finally:
            try:
                self._stop(TopicWriterStopped())
            finally:
                for task in self._background_tasks:
                    task.cancel()
                try:
                    await asyncio.gather(*self._background_tasks, return_exceptions=True)
                finally:
                    self._metrics.close()

        # if work was stopped before close by error - raise the error
        try:
            self._check_stop()
        except TopicWriterStopped:
            pass

        logger.debug("Writer reconnector id=%s was closed", self._id)
        return drained

    async def wait_init(self) -> PublicWriterInitInfo:
        return await self._wait_init(allow_closed=False)

    async def _wait_init(self, *, allow_closed: bool) -> PublicWriterInitInfo:
        while True:
            if not allow_closed:
                self._check_closed()
            if self._stop_reason.done():
                exc = self._stop_reason.exception()
                if exc is not None:
                    raise exc
                raise TopicWriterError("Writer stopped without exception")

            if self._init_info:
                return self._init_info

            self._state_changed.clear()
            await self._state_changed.wait()

    async def wait_stop(self) -> BaseException:
        try:
            await self._stop_reason
            return TopicWriterError("Writer stopped without exception")
        except BaseException as stop_reason:
            return stop_reason

    async def write_with_ack_future(self, messages: List[PublicMessage]) -> List[asyncio.Future]:
        self._check_closed()
        self._check_stop()

        if self._settings.auto_seqno:
            await self.wait_init()

        internal_messages = self._prepare_internal_messages(messages)
        messages_future = [self._loop.create_future() for _ in internal_messages]

        if self._buffer is not None:
            await self._acquire_buffer_space(internal_messages)

        self._check_closed()

        self._messages_future.extend(messages_future)

        if self._metrics.is_instrumented:
            accepted_at = self._metrics.capture_message_accepted_at()
            for message in internal_messages:
                message._accepted_at = accepted_at
            self._metrics.add_pending_messages(accepted_at, len(internal_messages))
            self._metrics.record_sending_messages(len(internal_messages))
            self._metrics.record_sending_bytes(sum(message.uncompressed_size for message in internal_messages))

        if self._codec is not None and self._codec == PublicCodec.RAW:
            self._add_messages_to_send_queue(internal_messages)
        else:
            self._messages_for_encode.put_nowait(internal_messages)

        return messages_future

    async def _acquire_buffer_space(self, internal_messages: List[InternalMessage]) -> None:
        """Wait until the buffer is below its limit, then admit the batch (soft-limit semantics).

        Blocking starts only when the buffer is already at or above the limit at call time.
        Once unblocked, the entire batch is admitted regardless of its size, so callers that
        batch messages never get a permanent deadlock.
        """
        buffer = self._buffer
        if buffer is None:
            return

        wait_started = buffer.is_full()
        wait_started_at = None
        if wait_started and self._metrics.is_instrumented:
            wait_started_at = self._metrics.capture_buffer_wait_started_at()
        await buffer.wait_for_space(self._check_open, buffer.deadline())
        self._check_open()
        buffer.add(
            sum(internal_message_size_bytes(message) for message in internal_messages),
            len(internal_messages),
        )
        if wait_started_at is not None:
            self._metrics.record_buffer_wait_duration(wait_started_at)

    def _add_messages_to_send_queue(self, internal_messages: List[InternalMessage]):
        self._messages.extend(internal_messages)
        for m in internal_messages:
            self._new_messages.put_nowait(m)

    def _record_message_processing(
        self,
        messages: List[InternalMessage],
        codec: Optional[PublicCodec],
        error: Optional[BaseException] = None,
    ) -> None:
        if not self._metrics.is_instrumented or codec == PublicCodec.RAW:
            return
        codec_name: Optional[str] = None
        for message in messages:
            if message._accepted_at is None:
                continue
            if codec_name is None:
                codec_name = _writer_codec_name(codec)
            self._metrics.record_message_processing_duration(message._accepted_at, codec_name, error)

    def _prepare_internal_messages(self, messages: List[PublicMessage]) -> List[InternalMessage]:
        if self._settings.auto_created_at:
            now = datetime.datetime.now(datetime.timezone.utc)
        else:
            now = None

        res = []
        for m in messages:
            internal_message = InternalMessage(m)
            if self._settings.auto_seqno:
                if internal_message.seq_no is None or internal_message.seq_no == 0:
                    self._last_known_seq_no += 1
                    internal_message.seq_no = self._last_known_seq_no
                else:
                    raise TopicWriterError("Explicit seqno and auto_seq setting is mutual exclusive")
            else:
                if internal_message.seq_no is None or internal_message.seq_no == 0:
                    raise TopicWriterError("Empty seqno and auto_seq setting is disabled")
                elif internal_message.seq_no <= self._last_known_seq_no:
                    raise TopicWriterError("Message seqno is duplicated: %s" % internal_message.seq_no)
                else:
                    self._last_known_seq_no = internal_message.seq_no

            if self._settings.auto_created_at:
                if internal_message.created_at is not None:
                    raise TopicWriterError(
                        "Explicit set auto_created_at and setting auto_created_at is mutual exclusive"
                    )
                else:
                    internal_message.created_at = now

            res.append(internal_message)

        return res

    def _check_stop(self):
        if self._stop_reason.done():
            raise self._stop_reason.exception()

    def _check_closed(self) -> None:
        if self._closed:
            raise TopicWriterClosedError()

    def _check_open(self) -> None:
        self._check_closed()
        self._check_stop()

    async def _connection_loop(self):
        retry_settings = RetrySettings(retry_cancelled=True)  # todo
        attempt = 0

        while True:
            tasks = []

            # noinspection PyBroadException
            stream_writer = None
            try:
                logger.debug("writer reconnector %s connect attempt %s", self._id, attempt)
                tx_identity = None if self._tx is None else self._tx._tx_identity()
                stream_writer = await WriterAsyncIOStream.create(
                    self._driver,
                    self._init_message,
                    self._settings.update_token_interval,
                    tx_identity=tx_identity,
                )
                attempt = 0
                if self._stop_reason.done():
                    return
                logger.debug(
                    "writer reconnector %s connected stream %s",
                    self._id,
                    stream_writer._id,
                )
                try:
                    if self._init_info is None:
                        self._last_known_seq_no = stream_writer.last_seqno
                        self._init_info = PublicWriterInitInfo(
                            last_seqno=stream_writer.last_seqno,
                            supported_codecs=stream_writer.supported_codecs,
                        )
                        self._state_changed.set()

                except asyncio.InvalidStateError:
                    pass

                self._stream_connected.set()

                send_loop = asyncio.create_task(self._send_loop(stream_writer))
                send_loop.set_name("writer send loop")
                receive_loop = asyncio.create_task(self._read_loop(stream_writer))
                receive_loop.set_name("writer receive loop")

                tasks = [send_loop, receive_loop]
                done, _ = await asyncio.wait([send_loop, receive_loop], return_when=asyncio.FIRST_COMPLETED)
                done.pop().result()  # need for raise exception - reason of stop task
            except (asyncio.CancelledError, issues.Error) as err:
                if isinstance(err, asyncio.CancelledError):
                    # close(flush=True) still needs reconnects until pending writes are acked.
                    if self._stop_reason.done():
                        return
                    err = issues.ConnectionLost("gRPC stream cancelled")

                if self._settings._on_check_retriable_error is not None and self._settings._on_check_retriable_error(
                    err
                ):
                    logger.debug(
                        "writer reconnector %s stop connection loop by on_check_retriable_error hook due to %s",
                        self._id,
                        err,
                    )
                    self._stop(TopicWriterPartitionSplitError())
                    return

                if isinstance(err, _TopicWriterInitTimeout) and self._init_info is not None:
                    err_info = ErrorRetryInfo(True, retry_settings.slow_backoff.calc_timeout(attempt))
                else:
                    err_info = check_retriable_error(err, retry_settings, attempt)
                should_retry = err_info.is_retriable and self._tx is None
                if self._metrics.is_instrumented:
                    self._metrics.record_session_error(err, should_retry)
                if not should_retry:  # no retries in tx writer
                    logger.debug("writer reconnector %s stop connection loop due to %s", self._id, err)
                    self._stop(err)
                    return

                logger.debug(
                    "writer reconnector %s retry in %s seconds",
                    self._id,
                    err_info.sleep_timeout_seconds,
                )
                await asyncio.sleep(err_info.sleep_timeout_seconds)
                attempt += 1

            except Exception as err:
                if self._metrics.is_instrumented:
                    if isinstance(err, (StopAsyncIteration, _TopicWriterStreamClosedError)):
                        self._metrics.record_session_error(err, False, session_closed=True)
                    else:
                        self._metrics.record_session_error(err, False)
                self._stop(err)
                return
            finally:
                for task in tasks:
                    task.cancel()
                if tasks:
                    await asyncio.wait(tasks)
                if stream_writer:
                    await stream_writer.close()

    async def _encode_loop(self):
        try:
            while True:
                messages = await self._messages_for_encode.get()
                while not self._messages_for_encode.empty():
                    messages.extend(self._messages_for_encode.get_nowait())

                logger.debug(
                    "writer reconnector %s start encoding %s messages",
                    self._id,
                    len(messages),
                )

                batch_codec = self._codec
                try:
                    batch_codec = await self._codec_selector(messages)
                    await self._encode_data_inplace(batch_codec, messages)
                except asyncio.CancelledError:
                    raise
                except BaseException as err:
                    if self._metrics.is_instrumented and batch_codec != PublicCodec.RAW:
                        self._record_message_processing(messages, batch_codec, err)
                    raise

                logger.debug(
                    "writer reconnector %s encoded %s messages",
                    self._id,
                    len(messages),
                )

                if self._metrics.is_instrumented and batch_codec != PublicCodec.RAW:
                    self._record_message_processing(messages, batch_codec)
                self._add_messages_to_send_queue(messages)
        except BaseException as err:
            self._stop(err)

    async def _encode_data_inplace(self, codec: PublicCodec, messages: List[InternalMessage]):
        if codec == PublicCodec.RAW:
            return

        eventloop = asyncio.get_running_loop()
        encoder = self._codec_functions[codec]
        instrumented = self._metrics.is_instrumented
        if instrumented:
            compression_provider = self._metrics.capture_compression_provider()
            encode_waiters = []
            for message in messages:
                encode_waiters.append(
                    eventloop.run_in_executor(
                        self._encode_executor,
                        _encode_with_duration,
                        encoder,
                        message.get_data_bytes(),
                    )
                )

            codec_name = _writer_codec_name(codec)

            async def record_encoded_result(encode_waiter):
                try:
                    encoded, duration = await encode_waiter
                except _TimedEncoderError as error:
                    self._metrics.record_compression_duration_value(
                        compression_provider,
                        error.duration,
                        codec_name,
                        error.error,
                    )
                    raise error.error from error
                self._metrics.record_compression_duration_value(
                    compression_provider,
                    duration,
                    codec_name,
                    None,
                )
                return encoded

            record_tasks = [asyncio.create_task(record_encoded_result(waiter)) for waiter in encode_waiters]
            try:
                encoded_datas = await asyncio.gather(*record_tasks)
            except BaseException:
                for task in record_tasks:
                    task.cancel()
                for waiter in encode_waiters:
                    waiter.cancel()
                await asyncio.gather(*record_tasks, return_exceptions=True)
                await asyncio.gather(*encode_waiters, return_exceptions=True)
                raise
        else:
            direct_encode_waiters = [
                eventloop.run_in_executor(
                    self._encode_executor,
                    encoder,
                    message.get_data_bytes(),
                )
                for message in messages
            ]
            try:
                encoded_datas = await asyncio.gather(*direct_encode_waiters)
            except BaseException:
                for direct_waiter in direct_encode_waiters:
                    direct_waiter.cancel()
                await asyncio.gather(*direct_encode_waiters, return_exceptions=True)
                raise

        for index, data in enumerate(encoded_datas):
            message = messages[index]
            message.codec = codec
            message.data = data

    async def _codec_selector(self, messages: List[InternalMessage]) -> PublicCodec:
        if self._codec is not None:
            return self._codec

        if self._codec_selector_last_codec is None:
            available_codecs = await self._get_available_codecs()

            # use every of available encoders at start for prevent problems
            # with rare used encoders (on writer or reader side)
            if self._codec_selector_batch_num < len(available_codecs):
                codec = available_codecs[self._codec_selector_batch_num]
            else:
                codec = await self._codec_selector_by_check_compress(messages)
                self._codec_selector_last_codec = codec
        else:
            if self._codec_selector_batch_num % self._codec_selector_check_batches_interval == 0:
                self._codec_selector_last_codec = await self._codec_selector_by_check_compress(messages)
            codec = self._codec_selector_last_codec
        self._codec_selector_batch_num += 1
        return codec

    async def _get_available_codecs(self) -> List[PublicCodec]:
        # Codec selection is part of draining already accepted messages during close(flush=True).
        info = await self._wait_init(allow_closed=True)
        topic_supported_codecs = info.supported_codecs
        if not topic_supported_codecs:
            topic_supported_codecs = [PublicCodec(PublicCodec.RAW), PublicCodec(PublicCodec.GZIP)]

        res = []
        for codec in topic_supported_codecs:
            if codec in self._codec_functions:
                res.append(codec)

        if not res:
            raise TopicWriterError("Writer does not support topic's codecs")

        res.sort()

        return res

    async def _codec_selector_by_check_compress(self, messages: List[InternalMessage]) -> PublicCodec:
        """
        Try to compress messages and choose codec with the smallest result size.
        """

        available_codecs = await self._get_available_codecs()
        if len(available_codecs) == 1:
            return available_codecs[0]

        loop = asyncio.get_running_loop()
        codec = await loop.run_in_executor(
            self._encode_executor,
            _select_codec_by_compressed_size,
            available_codecs,
            {codec: self._codec_functions[codec] for codec in available_codecs},
            [message.get_data_bytes() for message in messages[:10]],
        )
        return codec

    async def _read_loop(self, writer: "WriterAsyncIOStream"):
        while True:
            resp = await writer.receive()

            logger.debug("writer reconnector %s received %s acks", self._id, len(resp.acks))

            for ack in resp.acks:
                self._handle_receive_ack(ack)

            logger.debug("writer reconnector %s handled %s acks", self._id, len(resp.acks))

    def _handle_receive_ack(self, ack):
        current_message = self._messages.popleft()
        message_future = self._messages_future.popleft()
        if current_message.seq_no != ack.seq_no:
            raise TopicWriterError(
                "internal error - receive unexpected ack. Expected seqno: %s, received seqno: %s"
                % (current_message.seq_no, ack.seq_no)
            )
        if self._buffer is not None:
            self._buffer.release(internal_message_size_bytes(current_message))
        write_ack_msg = StreamWriteMessage.WriteResponse.WriteAck
        status = ack.message_write_status
        if isinstance(status, write_ack_msg.StatusSkipped):
            result = PublicWriteResult.Skipped()
        elif isinstance(status, write_ack_msg.StatusWritten):
            result = PublicWriteResult.Written(offset=status.offset)
        elif isinstance(status, write_ack_msg.StatusWrittenInTx):
            result = PublicWriteResult.WrittenInTx()
        else:
            raise TopicWriterError("internal error - receive unexpected ack message.")
        if self._metrics.is_instrumented:
            self._metrics.record_message_ack_duration(current_message._first_sent_at)
            self._metrics.complete_pending_message(current_message._accepted_at)
            self._metrics.record_written_messages(1)
        if not message_future.done():
            message_future.set_result(result)
        if self._closed and not self._messages_future:
            self._state_changed.set()

    def _capture_first_send(self, messages: List[InternalMessage]) -> None:
        if not self._metrics.is_instrumented:
            return
        unsent_messages = [message for message in messages if message._first_sent_at is None]
        if not unsent_messages:
            return
        first_sent_at = self._metrics.capture_message_first_sent_at()
        for message in unsent_messages:
            message._first_sent_at = first_sent_at

    async def _send_loop(self, writer: "WriterAsyncIOStream"):
        try:
            logger.debug("writer reconnector %s send loop start", self._id)
            messages = list(self._messages)

            last_seq_no = 0
            if messages:
                if self._metrics.is_instrumented:
                    self._capture_first_send(messages)
                writer.write(messages)
                last_seq_no = messages[-1].seq_no
                logger.debug(
                    "writer reconnector %s sent %s buffered messages seqno=%s..%s",
                    self._id,
                    len(messages),
                    messages[0].seq_no,
                    messages[-1].seq_no,
                )

            while True:
                new_msg: InternalMessage = await self._new_messages.get()
                if new_msg.seq_no <= last_seq_no:
                    continue

                batch = [new_msg]
                while not self._new_messages.empty():
                    next_msg = self._new_messages.get_nowait()
                    if next_msg.seq_no > last_seq_no:
                        batch.append(next_msg)

                if self._metrics.is_instrumented:
                    self._capture_first_send(batch)
                writer.write(batch)
                last_seq_no = batch[-1].seq_no
                logger.debug(
                    "writer reconnector %s sent %s messages seqno=%s..%s",
                    self._id,
                    len(batch),
                    batch[0].seq_no,
                    batch[-1].seq_no,
                )
        except asyncio.CancelledError:
            # the loop task cancelled be parent code, for example for reconnection
            # no need to stop all work.
            raise
        except BaseException as e:
            self._stop(e)
            raise

    def _stop(self, reason: BaseException):
        if reason is None:
            raise Exception("writer stop reason can not be None")

        if self._stop_reason.done():
            return

        self._stop_reason.set_exception(reason)
        self._stop_reason.exception()  # close() may itself have been cancelled.

        for f in self._messages_future:
            if f.done():
                continue
            f.set_exception(reason)
            f.exception()  # mark as retrieved so asyncio does not log "Future exception was never retrieved"

        if self._metrics.is_instrumented:
            self._metrics.clear_pending_messages()

        if self._buffer is not None:
            self._buffer.bytes = 0
            self._buffer.messages = 0
            self._buffer.updated.set()
        self._state_changed.set()
        logger.info("Stop topic writer %s: %s" % (self._id, reason))

    async def flush(self):
        if not self._messages_future:
            return

        # wait last message
        await asyncio.wait(self._messages_future)


class WriterAsyncIOStream:
    _static_id_counter = AtomicCounter()

    # todo slots
    _closed: bool

    last_seqno: int
    supported_codecs: Optional[List[PublicCodec]]

    _stream: IGrpcWrapperAsyncIO
    _requests: asyncio.Queue
    _responses: AsyncIterator

    _update_token_interval: Optional[Union[int, float]]
    _update_token_task: Optional[asyncio.Task]
    _update_token_event: asyncio.Event
    _get_token_function: Optional[Callable[[], str]]

    _tx_identity: Optional[TransactionIdentity]

    def __init__(
        self,
        update_token_interval: Optional[Union[int, float]] = None,
        get_token_function: Optional[Callable[[], str]] = None,
        tx_identity: Optional[TransactionIdentity] = None,
    ):
        self._closed = False
        self._id = WriterAsyncIOStream._static_id_counter.inc_and_get()

        self._update_token_interval = update_token_interval
        self._get_token_function = get_token_function
        self._update_token_event = asyncio.Event()
        self._update_token_task = None

        self._tx_identity = tx_identity

    async def close(self):
        if self._closed:
            return
        self._closed = True
        logger.debug("writer stream %s close", self._id)

        if self._update_token_task:
            self._update_token_task.cancel()
            await asyncio.wait([self._update_token_task])

        if getattr(self, "_stream", None) is not None:
            self._stream.close()
        logger.debug("writer stream %s was closed", self._id)

    @staticmethod
    async def create(
        driver: SupportedDriverType,
        init_request: StreamWriteMessage.InitRequest,
        update_token_interval: Optional[Union[int, float]] = None,
        tx_identity: Optional[TransactionIdentity] = None,
    ) -> "WriterAsyncIOStream":
        stream = GrpcWrapperAsyncIO(StreamWriteMessage.FromServer.from_proto)

        writer = None
        try:
            await stream.start(driver, _apis.TopicService.Stub, _apis.TopicService.StreamWrite)

            creds = driver._credentials
            writer = WriterAsyncIOStream(
                update_token_interval=update_token_interval,
                get_token_function=creds.get_auth_token if creds else lambda: "",
                tx_identity=tx_identity,
            )
            await writer._start(stream, init_request)
        except BaseException:
            # If create() fails after stream.start() (e.g. the connection is lost while
            # waiting for the init response), the stream is not yet handed to the
            # reconnector, so its finally cannot reach it. Close it here to avoid a
            # stranded gRPC consumption thread that blocks forever on the request queue.
            if writer is not None:
                await writer.close()
            else:
                stream.close()
            raise
        logger.debug(
            "writer stream %s started seqno=%s",
            writer._id,
            writer.last_seqno,
        )
        return writer

    async def receive(self) -> StreamWriteMessage.WriteResponse:
        while True:
            item = await self._stream.receive()

            if isinstance(item, StreamWriteMessage.WriteResponse):
                return item
            if isinstance(item, UpdateTokenResponse):
                self._update_token_event.set()
                continue

            # todo log unknown messages instead of raise exception
            raise Exception("Unknown message while read writer answers: %s" % item)

    async def _start(self, stream: IGrpcWrapperAsyncIO, init_message: StreamWriteMessage.InitRequest):
        # Assign before the init handshake (mirrors ReaderStream._start) so that if _start
        # fails mid-handshake, close() can still reach the stream and release its gRPC thread.
        self._stream = stream

        logger.debug("writer stream %s send init request", self._id)
        stream.write(StreamWriteMessage.FromClient(init_message))

        try:
            resp = await stream.receive(timeout=DEFAULT_INITIAL_RESPONSE_TIMEOUT)
        except asyncio.TimeoutError:
            raise _TopicWriterInitTimeout("Timeout waiting for init response")

        self._ensure_ok(resp)
        if not isinstance(resp, StreamWriteMessage.InitResponse):
            raise TopicWriterError("Unexpected answer for init request: %s" % resp)

        self.last_seqno = resp.last_seq_no if resp.last_seq_no is not None else 0
        self.supported_codecs = [PublicCodec(codec) for codec in resp.supported_codecs]
        logger.debug(
            "writer stream %s init done last_seqno=%s",
            self._id,
            self.last_seqno,
        )

        if self._update_token_interval is not None:
            self._update_token_event.set()
            self._update_token_task = asyncio.create_task(self._update_token_loop())
            self._update_token_task.set_name("update_token_loop")

    @staticmethod
    def _ensure_ok(message: WriterMessagesFromServerToClient):
        if message.status is None or not message.status.is_success():
            raise TopicWriterError(f"status error from server in writer: {message.status}")

    def write(self, messages: List[InternalMessage]):
        if self._closed:
            raise _TopicWriterStreamClosedError("Can not write on closed stream.")

        logger.debug("writer stream %s send %s messages", self._id, len(messages))

        for request in messages_to_proto_requests(messages, self._tx_identity):
            self._stream.write(request)

    async def _update_token_loop(self):
        while True:
            await asyncio.sleep(self._update_token_interval)
            token = self._get_token_function()
            if asyncio.iscoroutine(token):
                token = await token
            logger.debug("writer stream %s update token", self._id)
            await self._update_token(token=token)

    async def _update_token(self, token: str):
        await self._update_token_event.wait()
        try:
            msg = StreamWriteMessage.FromClient(UpdateTokenRequest(token))
            self._stream.write(msg)
            logger.debug("writer stream %s token sent", self._id)
        finally:
            self._update_token_event.clear()
