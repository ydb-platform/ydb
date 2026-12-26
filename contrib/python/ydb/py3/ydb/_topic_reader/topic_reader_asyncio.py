from __future__ import annotations

import asyncio
import concurrent.futures
import functools
import gzip
import math
from time import monotonic
import typing
from asyncio import Task
from collections import defaultdict, OrderedDict
from typing import Optional, Set, Dict, Union, Callable

import ydb
from .. import _apis, issues
from .._topic_common import common as topic_common
from .._utilities import AtomicCounter
from ..aio import Driver
from ..issues import Error as YdbError, _process_response
from . import datatypes
from . import events
from . import topic_reader
from .._grpc.grpcwrapper.common_utils import (
    IGrpcWrapperAsyncIO,
    SupportedDriverType,
    to_thread,
    GrpcWrapperAsyncIO,
)
from .._grpc.grpcwrapper.ydb_topic import (
    StreamReadMessage,
    UpdateTokenRequest,
    UpdateTokenResponse,
    UpdateOffsetsInTransactionRequest,
    Codec,
)
from .._errors import check_retriable_error
import logging

from ..query.base import TxEvent
from ..observability.metrics import (
    TopicReaderMetrics,
    _NOOP_TOPIC_READER_METRICS,
    create_topic_reader_metrics,
)

if typing.TYPE_CHECKING:
    from ..query.transaction import BaseQueryTxContext

from .._constants import DEFAULT_INITIAL_RESPONSE_TIMEOUT

logger = logging.getLogger(__name__)

_CODEC_NAMES = {
    Codec.CODEC_UNSPECIFIED: "unspecified",
    Codec.CODEC_RAW: "raw",
    Codec.CODEC_GZIP: "gzip",
    Codec.CODEC_LZOP: "lzop",
    Codec.CODEC_ZSTD: "zstd",
}


def _codec_name(codec: int) -> str:
    return _CODEC_NAMES.get(codec, str(codec))


class TopicReaderError(YdbError):
    pass


class PublicTopicReaderUnexpectedCodecError(YdbError):
    pass


class PublicTopicReaderPartitionExpiredError(TopicReaderError):
    """
    This error is raised when trying to commit a message/batch that belongs to
    a partition read session that has already ended (expired).

    A partition read session can end for several reasons, e.g.:
      - the reader reconnected to the server (connection was lost and restored);
      - the partition was rebalanced to another reader in the same consumer group.

    This is an expected situation, not a bug. The message/batch simply will not be
    committed to the server, and will be delivered again in a new read session
    (either by this reader or by another reader in the same consumer group).

    You do not need to recreate the reader when this error occurs - it can be
    safely ignored. Just be prepared that the same message may be received more
    than once (at-least-once delivery semantics).
    """

    def __init__(self, message: str = "Topic reader partition session is closed"):
        super().__init__(message)


class TopicReaderStreamClosedError(TopicReaderError):
    def __init__(self):
        super().__init__("Topic reader stream is closed")


class TopicReaderClosedError(TopicReaderError):
    def __init__(self):
        super().__init__("Topic reader is closed already")


class PublicAsyncIOReader:
    _loop: asyncio.AbstractEventLoop
    _closed: bool
    _log_prefix: str
    _settings: topic_reader.PublicReaderSettings
    _reconnector: ReaderReconnector
    _parent: typing.Any  # need for prevent close parent client by GC

    def __init__(
        self,
        driver: Driver,
        settings: topic_reader.PublicReaderSettings,
        *,
        _parent=None,
    ):
        self._loop = asyncio.get_running_loop()
        self._closed = False
        self._log_prefix = "topic reader"
        self._settings = settings
        self._reconnector = ReaderReconnector(driver, settings, self._loop)
        self._log_prefix = self._reconnector._log_prefix
        self._parent = _parent

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.close()

    def __del__(self):
        if getattr(self, "_closed", True):
            return

        loop = getattr(self, "_loop", None)
        if getattr(self, "_reconnector", None) is None or loop is None or loop.is_closed() or not loop.is_running():
            return

        try:
            logger.debug("%s was not closed properly. Consider using method close().", self._log_prefix)
            task = loop.create_task(self.close(flush=False))
            task.set_name("close reader")
        except BaseException:
            logger.warning("%s failed to close in __del__", self._log_prefix)

    async def wait_message(self):
        """
        Wait at least one message from reader.
        """
        await self._reconnector.wait_message()

    async def receive_batch(
        self,
        max_messages: typing.Union[int, None] = None,
        max_bytes: typing.Union[int, None] = None,
    ) -> typing.Union[datatypes.PublicBatch, None]:
        """
        Get one messages batch from reader.
        All messages in a batch from same partition.

        The batch is capped by max_messages and/or max_bytes when set; at least
        one message is always returned. max_bytes uses the batch's server-reported
        size, so the cut is approximate.

        use asyncio.wait_for for wait with timeout.
        """
        logger.debug("%s receive_batch max_messages=%s max_bytes=%s", self._log_prefix, max_messages, max_bytes)
        await self._reconnector.wait_message()
        return self._reconnector.receive_batch_nowait(
            max_messages=max_messages,
            max_bytes=max_bytes,
        )

    async def receive_batch_with_tx(
        self,
        tx: "BaseQueryTxContext",
        max_messages: typing.Union[int, None] = None,
        max_bytes: typing.Union[int, None] = None,
    ) -> typing.Union[datatypes.PublicBatch, None]:
        """
        Get one messages batch with tx from reader.
        All messages in a batch from same partition.

        The batch is capped by max_messages and/or max_bytes when set; at least
        one message is always returned. max_bytes uses the batch's server-reported
        size, so the cut is approximate.

        use asyncio.wait_for for wait with timeout.
        """
        logger.debug(
            "%s receive_batch_with_tx tx=%s max_messages=%s max_bytes=%s",
            self._log_prefix,
            tx,
            max_messages,
            max_bytes,
        )
        await self._reconnector.wait_message()
        return self._reconnector.receive_batch_with_tx_nowait(
            tx=tx,
            max_messages=max_messages,
            max_bytes=max_bytes,
        )

    async def receive_message(self) -> typing.Optional[datatypes.PublicMessage]:
        """
        Block until receive new message

        use asyncio.wait_for for wait with timeout.
        """
        logger.debug("%s receive_message", self._log_prefix)
        await self._reconnector.wait_message()
        return self._reconnector.receive_message_nowait()

    def commit(self, batch: typing.Union[datatypes.PublicMessage, datatypes.PublicBatch]):
        """
        Write commit message to a buffer.

        For the method no way check the commit result
        (for example if lost connection - commits will not re-send and committed messages will receive again).
        """
        logger.debug("%s commit message or batch", self._log_prefix)
        if self._settings.consumer is None:
            raise issues.Error("Commit operations are not supported for topic reader without consumer.")

        try:
            self._reconnector.commit(batch)
        except PublicTopicReaderPartitionExpiredError:
            pass

    async def commit_with_ack(self, batch: typing.Union[datatypes.PublicMessage, datatypes.PublicBatch]):
        """
        write commit message to a buffer and wait ack from the server.

        use asyncio.wait_for for wait with timeout.

        may raise ydb.TopicReaderPartitionExpiredError, the error mean reader partition closed from server
        before receive commit ack. Message may be acked or not (if not - it will send in other read session,
        to this or other reader).
        """
        logger.debug("%s commit_with_ack message or batch", self._log_prefix)
        if self._settings.consumer is None:
            raise issues.Error("Commit operations are not supported for topic reader without consumer.")

        waiter = self._reconnector.commit(batch)
        await waiter.future

    async def close(self, flush: bool = True):
        if self._closed:
            raise TopicReaderClosedError()

        logger.debug("%s close", self._log_prefix)
        self._closed = True
        await self._reconnector.close(flush)
        logger.debug("%s was closed", self._log_prefix)

    @property
    def read_session_id(self) -> Optional[str]:
        return self._reconnector.read_session_id


class ReaderReconnector:
    _static_reader_reconnector_counter = AtomicCounter()

    _id: int
    _settings: topic_reader.PublicReaderSettings
    _driver: Driver
    _background_tasks: Set[Task]
    _reader_name: str
    _metrics: TopicReaderMetrics
    _log_prefix: str

    _state_changed: asyncio.Event
    _stream_reader: Optional["ReaderStream"]
    _first_error: asyncio.Future[YdbError]
    _tx_to_batches_map: Dict[str, typing.List[datatypes.PublicBatch]]
    _closed: bool

    def __init__(
        self,
        driver: Driver,
        settings: topic_reader.PublicReaderSettings,
        loop: Optional[asyncio.AbstractEventLoop] = None,
    ):
        self._id = ReaderReconnector._static_reader_reconnector_counter.inc_and_get()
        self._settings = settings
        self._driver = driver
        self._reader_name = settings.reader_name or "reader-%d" % self._id
        self._metrics = create_topic_reader_metrics(
            driver,
            consumer_name=settings.consumer,
            reader_name=settings.reader_name,
            topics=settings.topic,
        )
        self._log_prefix = "topic reader reader_name=%r reader_id=%s" % (self._reader_name, self._id)
        self._loop = loop if loop is not None else asyncio.get_running_loop()
        self._background_tasks = set()
        logger.debug("%s initialize reconnector", self._log_prefix)

        self._state_changed = asyncio.Event()
        self._stream_reader = None
        self._closed = False
        self._background_tasks.add(asyncio.create_task(self._connection_loop()))
        self._first_error = asyncio.get_running_loop().create_future()

        self._tx_to_batches_map = dict()

    async def _connection_loop(self):
        attempt = 0
        while True:
            if self._closed:
                return
            try:
                logger.debug("%s connect attempt=%s", self._log_prefix, attempt)
                self._stream_reader = await ReaderStream.create(
                    self._id,
                    self._driver,
                    self._settings,
                    reader_name=self._reader_name,
                    metrics=self._metrics,
                )
                logger.debug("%s connected stream_id=%s", self._log_prefix, self._stream_reader._id)
                attempt = 0
                self._state_changed.set()
                await self._stream_reader.wait_error()
            except BaseException as err:
                logger.debug("%s connection attempt=%s failed: %s", self._log_prefix, attempt, err)
                if self._closed:
                    return
                retry_info = check_retriable_error(err, self._settings._retry_settings(), attempt)
                if isinstance(err, (StopAsyncIteration, TopicReaderStreamClosedError)):
                    self._metrics.record_session_error(err, retry_info.is_retriable, session_closed=True)
                else:
                    self._metrics.record_session_error(err, retry_info.is_retriable)
                if not retry_info.is_retriable:
                    logger.debug("%s stop connection loop: %s", self._log_prefix, err)
                    self._set_first_error(err)
                    return

                logger.debug(
                    "%s sleep before retry for %s seconds",
                    self._log_prefix,
                    retry_info.sleep_timeout_seconds,
                )

                await asyncio.sleep(retry_info.sleep_timeout_seconds)

                attempt += 1
            finally:
                if self._stream_reader is not None:
                    # noinspection PyBroadException
                    try:
                        await self._stream_reader.close(flush=False)
                    except asyncio.CancelledError:
                        # propagate cancellation (e.g. from reader.close()) so the loop stops
                        # instead of swallowing it and reconnecting into a zombie stream
                        raise
                    except Exception:
                        # suppress any error on close stream reader
                        pass

    async def wait_message(self):
        while True:
            if self._first_error.done():
                raise self._first_error.result()

            if self._stream_reader:
                try:
                    await self._stream_reader.wait_messages()
                    return
                except YdbError:
                    pass  # handle errors in reconnection loop

            await self._state_changed.wait()
            self._state_changed.clear()

    def receive_batch_nowait(self, max_messages: Optional[int] = None, max_bytes: Optional[int] = None):
        if self._stream_reader is None:
            return None
        batch = self._stream_reader.receive_batch_nowait(
            max_messages=max_messages,
            max_bytes=max_bytes,
        )
        if self._metrics.events_enabled and batch is not None:
            self._metrics.record_delivered_messages(
                len(batch.messages),
                batch._partition_session.topic_path,
            )
        return batch

    def receive_batch_with_tx_nowait(
        self, tx: "BaseQueryTxContext", max_messages: Optional[int] = None, max_bytes: Optional[int] = None
    ):
        if self._stream_reader is None:
            return None
        batch = self._stream_reader.receive_batch_nowait(
            max_messages=max_messages,
            max_bytes=max_bytes,
        )

        self._init_tx(tx)

        tx_id = tx.tx_id
        if tx_id is None:
            raise TopicReaderError("Transaction ID is None")
        self._tx_to_batches_map[tx_id].append(batch)

        tx._add_callback(TxEvent.AFTER_COMMIT, batch._update_partition_offsets, self._loop)

        if self._metrics.events_enabled:
            self._metrics.record_delivered_messages(
                len(batch.messages),
                batch._partition_session.topic_path,
            )

        return batch

    def receive_message_nowait(self):
        message = self._stream_reader.receive_message_nowait()
        if self._metrics.events_enabled and message is not None:
            self._metrics.record_delivered_messages(
                1,
                message._partition_session.topic_path,
            )
        return message

    def _init_tx(self, tx: "BaseQueryTxContext"):
        tx_id = tx.tx_id
        if tx_id is None:
            raise TopicReaderError("Transaction ID is None")
        if tx_id not in self._tx_to_batches_map:  # Init tx callbacks
            self._tx_to_batches_map[tx_id] = []
            tx._add_callback(TxEvent.BEFORE_COMMIT, self._commit_batches_with_tx, self._loop)
            tx._add_callback(TxEvent.AFTER_COMMIT, functools.partial(self._handle_after_tx_commit, tx_id), self._loop)
            tx._add_callback(
                TxEvent.AFTER_ROLLBACK, functools.partial(self._handle_after_tx_rollback, tx_id), self._loop
            )

    def _batch_partition_session_expired(self, batch: datatypes.PublicBatch) -> bool:
        # A batch is expired if the reader reconnected after it was received: its partition
        # session no longer belongs to the current stream. Mirrors the guard in
        # ReaderStream.commit() for the non-transactional commit path.
        stream = self._stream_reader
        partition_session = batch._partition_session
        return (
            stream is None
            or partition_session.reader_stream_id != stream._id
            or partition_session.id not in stream._partition_sessions
        )

    async def _commit_batches_with_tx(self, tx: "BaseQueryTxContext"):
        tx_id = tx.tx_id
        if tx_id is None:
            raise TopicReaderError("Transaction ID is None")

        batches = self._tx_to_batches_map[tx_id]

        if any(self._batch_partition_session_expired(batch) for batch in batches):
            # The reader reconnected between receive_batch_with_tx() and tx.commit(), so
            # these offsets belong to a partition session that no longer exists. Committing
            # them would send a stale/gapped range (server "Gap", issue_code 2011) while the
            # client believes the commit succeeded. Fail the tx instead (retriable) without
            # sending the request; the AFTER_COMMIT handler then reconnects to reset the
            # read-ahead state, and the pool re-reads from the committed offset.
            err = issues.ClientInternalError(
                "Topic reader partition session expired before tx commit; "
                "offsets were not committed, the transaction will be retried"
            )
            tx._set_external_error(err)
            del self._tx_to_batches_map[tx_id]
            return

        grouped_batches: Dict[str, Dict[int, typing.List[datatypes.PublicBatch]]] = defaultdict(
            lambda: defaultdict(list)
        )
        for batch in batches:
            grouped_batches[batch._partition_session.topic_path][batch._partition_session.partition_id].append(batch)

        consumer = self._settings.consumer
        if consumer is None:
            raise TopicReaderError("Consumer is None")
        request = UpdateOffsetsInTransactionRequest(tx=tx._tx_identity(), consumer=consumer, topics=[])

        for topic_path in grouped_batches:
            topic_offsets = UpdateOffsetsInTransactionRequest.TopicOffsets(path=topic_path, partitions=[])
            for partition_id in grouped_batches[topic_path]:
                ranges = [batch._commit_get_offsets_range() for batch in grouped_batches[topic_path][partition_id]]
                partition_offsets = UpdateOffsetsInTransactionRequest.TopicOffsets.PartitionOffsets(
                    partition_id=partition_id,
                    partition_offsets=ranges,
                )
                topic_offsets.partitions.append(partition_offsets)
            request.topics.append(topic_offsets)

        if self._metrics.events_enabled:
            for topic_offsets in request.topics:
                for partition_offsets in topic_offsets.partitions:
                    for offsets in partition_offsets.partition_offsets:
                        self._metrics.record_commit_queued(offsets.end - offsets.start, topic_offsets.path)

        try:
            result = await self._do_commit_batches_with_tx_call(request)
        except BaseException:
            err = issues.ClientInternalError("Failed to update offsets in tx.")
            tx._set_external_error(err)
            if self._stream_reader is not None:
                self._stream_reader._set_first_error(err)
            if tx_id in self._tx_to_batches_map:
                del self._tx_to_batches_map[tx_id]
            return None

        return result

    async def _do_commit_batches_with_tx_call(self, request: UpdateOffsetsInTransactionRequest):
        args = (
            request.to_proto(),
            _apis.TopicService.Stub,
            _apis.TopicService.UpdateOffsetsInTransaction,
            topic_common.wrap_operation,
        )

        if asyncio.iscoroutinefunction(self._driver.__call__):
            res = await self._driver(*args)
        else:
            res = await to_thread(self._driver, *args, executor=None)

        return res

    async def _handle_after_tx_rollback(
        self, tx_id: str, tx: "BaseQueryTxContext", exc: Optional[BaseException]
    ) -> None:
        self._tx_to_batches_map.pop(tx_id, None)
        err = issues.ClientInternalError("Reconnect due to transaction rollback")
        if self._stream_reader is not None:
            self._stream_reader._set_first_error(err)

    async def _handle_after_tx_commit(self, tx_id: str, tx: "BaseQueryTxContext", exc: Optional[BaseException]) -> None:
        batches = self._tx_to_batches_map.pop(tx_id, [])

        if exc is None and self._metrics.events_enabled:
            for batch in batches:
                offsets = batch._commit_get_offsets_range()
                self._metrics.record_commit_acknowledged(
                    offsets.end - offsets.start,
                    batch._partition_session.topic_path,
                )

        if exc is not None and self._stream_reader is not None:
            self._stream_reader._set_first_error(
                issues.ClientInternalError("Reconnect due to transaction commit failed")
            )

    def commit(self, batch: datatypes.ICommittable) -> datatypes.PartitionSession.CommitAckWaiter:
        if self._stream_reader is None:
            raise TopicReaderError("Stream reader is not connected")
        return self._stream_reader.commit(batch)

    async def close(self, flush: bool):
        logger.debug("%s close reconnector", self._log_prefix)
        # Mark closed so the connection loop won't start a new stream, then close the
        # current stream with the requested flush before cancelling the loop. On a normal
        # close this flushes pending commits; cancelling the loop first would let it close
        # the stream with flush=False instead and skip the flush.
        self._closed = True
        try:
            if self._stream_reader:
                await self._stream_reader.close(flush)
        finally:
            try:
                # Wake any pending wait_message() waiter (e.g. a concurrent receive) so it doesn't
                # hang if the loop was reconnecting when close() cancelled it.
                self._set_first_error(TopicReaderStreamClosedError())
                for task in self._background_tasks:
                    task.cancel()

                if self._background_tasks:
                    await asyncio.wait(self._background_tasks)
            finally:
                self._metrics.close()

    async def flush(self):
        if self._stream_reader:
            await self._stream_reader.flush()

    def _set_first_error(self, err: issues.Error):
        try:
            self._first_error.set_result(err)
            self._state_changed.set()
        except asyncio.InvalidStateError:
            # skip if already has result
            pass

    @property
    def read_session_id(self) -> Optional[str]:
        if not self._stream_reader:
            return None
        return self._stream_reader._session_id


class ReaderStream:
    _static_id_counter = AtomicCounter()

    _loop: asyncio.AbstractEventLoop
    _id: int
    _reader_reconnector_id: int
    _reader_name: str
    _metrics: TopicReaderMetrics
    _session_id: str
    _stream: Optional[IGrpcWrapperAsyncIO]
    _started: bool
    _background_tasks: Set[asyncio.Task]
    _partition_sessions: Dict[int, datatypes.PartitionSession]
    _buffer_size_bytes: int  # use for init request, then for debug purposes only
    _min_buffer_release_bytes: int
    _pending_buffer_release_bytes: int
    _decode_executor: Optional[concurrent.futures.Executor]
    _decoders: Dict[int, typing.Callable[[bytes], bytes]]  # dict[codec_code] func(encoded_bytes)->decoded_bytes

    if typing.TYPE_CHECKING:
        _batches_to_decode: asyncio.Queue[datatypes.PublicBatch]
    else:
        _batches_to_decode: asyncio.Queue

    _state_changed: asyncio.Event
    _closed: bool
    _message_batches: "OrderedDict[int, datatypes.PublicBatch]"  # keys are partition session ID
    _first_error: asyncio.Future[YdbError]

    _update_token_interval: Union[int, float]
    _update_token_event: asyncio.Event
    _get_token_function: Optional[Callable[[], str]]
    _settings: topic_reader.PublicReaderSettings

    def __init__(
        self,
        reader_reconnector_id: int,
        settings: topic_reader.PublicReaderSettings,
        get_token_function: Optional[Callable[[], str]] = None,
        *,
        reader_name: str,
        metrics: TopicReaderMetrics = _NOOP_TOPIC_READER_METRICS,
    ):
        self._loop = asyncio.get_running_loop()
        self._id = ReaderStream._static_id_counter.inc_and_get()
        self._reader_reconnector_id = reader_reconnector_id
        self._reader_name = reader_name
        self._metrics = metrics
        self._session_id = "not initialized"
        self._log_prefix = "topic reader reader_name=%r reader_id=%s stream_id=%s session_id=%s" % (
            self._reader_name,
            self._reader_reconnector_id,
            self._id,
            self._session_id,
        )
        self._stream = None
        self._started = False
        self._background_tasks = set()
        self._partition_sessions = dict()
        self._buffer_size_bytes = settings.buffer_size_bytes
        self._min_buffer_release_bytes = math.ceil(settings.buffer_size_bytes * settings.buffer_release_threshold)
        self._pending_buffer_release_bytes = 0
        self._decode_executor = settings.decoder_executor

        self._decoders = {Codec.CODEC_GZIP: gzip.decompress}
        if settings.decoders:
            self._decoders.update(settings.decoders)

        self._state_changed = asyncio.Event()
        self._closed = False
        self._first_error = asyncio.get_running_loop().create_future()
        self._batches_to_decode = asyncio.Queue()
        self._message_batches = OrderedDict()

        self._update_token_interval = settings.update_token_interval
        self._get_token_function = get_token_function
        self._update_token_event = asyncio.Event()

        self._settings = settings

        logger.debug("%s created", self._log_prefix)

    @staticmethod
    async def create(
        reader_reconnector_id: int,
        driver: SupportedDriverType,
        settings: topic_reader.PublicReaderSettings,
        *,
        reader_name: str,
        metrics: TopicReaderMetrics = _NOOP_TOPIC_READER_METRICS,
    ) -> "ReaderStream":
        stream = GrpcWrapperAsyncIO(StreamReadMessage.FromServer.from_proto)
        reader = None
        try:
            await stream.start(driver, _apis.TopicService.Stub, _apis.TopicService.StreamRead)

            creds = driver._credentials
            reader = ReaderStream(
                reader_reconnector_id,
                settings,
                get_token_function=creds.get_auth_token if creds else None,
                reader_name=reader_name,
                metrics=metrics,
            )
            await reader._start(stream, settings._init_message(reader_name=reader_name))
        except BaseException:
            # If create() is interrupted (e.g. reader.close() cancels the connection loop
            # mid-reconnect) the in-flight stream is not yet assigned to the reconnector, so
            # its finally cannot reach it. Close it here to avoid a zombie gRPC read session
            # that keeps holding the consumer's partition on the server.
            if reader is not None:
                await reader.close(flush=False)
            else:
                stream.close()
            raise
        logger.debug("%s started", reader._log_prefix)
        return reader

    async def _start(self, stream: IGrpcWrapperAsyncIO, init_message: StreamReadMessage.InitRequest):
        if self._started:
            raise TopicReaderError("Double start ReaderStream")

        self._started = True
        self._stream = stream
        logger.debug("%s send init request", self._log_prefix)

        stream.write(StreamReadMessage.FromClient(client_message=init_message))
        try:
            init_response = await stream.receive(timeout=DEFAULT_INITIAL_RESPONSE_TIMEOUT)  # type: StreamReadMessage.FromServer
        except asyncio.TimeoutError:
            raise TopicReaderError("Timeout waiting for init response")

        if isinstance(init_response.server_message, StreamReadMessage.InitResponse):
            self._session_id = init_response.server_message.session_id
            self._log_prefix = "topic reader reader_name=%r reader_id=%s stream_id=%s session_id=%s" % (
                self._reader_name,
                self._reader_reconnector_id,
                self._id,
                self._session_id,
            )
            logger.debug("%s initialized", self._log_prefix)
        else:
            raise TopicReaderError("Unexpected message after InitRequest: %s" % init_response)

        self._update_token_event.set()

        read_task = asyncio.create_task(self._read_messages_loop())
        read_task.set_name("read_messages_loop")
        self._background_tasks.add(read_task)

        decode_task = asyncio.create_task(self._decode_batches_loop())
        decode_task.set_name("decode_batches")
        self._background_tasks.add(decode_task)

        if self._get_token_function:
            update_token_task = asyncio.create_task(self._update_token_loop())
            update_token_task.set_name("update_token_loop")
            self._background_tasks.add(update_token_task)

        errors_task = asyncio.create_task(self._handle_background_errors())
        errors_task.set_name("handle_background_errors")
        self._background_tasks.add(errors_task)

    async def wait_error(self):
        raise await self._first_error

    async def wait_messages(self):
        while True:
            first_error = self._get_first_error()
            if first_error is not None:
                raise first_error

            if self._message_batches:
                return

            await self._state_changed.wait()
            self._state_changed.clear()

    def _get_first_batch(self) -> typing.Tuple[int, datatypes.PublicBatch]:
        partition_session_id, batch = self._message_batches.popitem(last=False)
        return partition_session_id, batch

    def _return_batch_to_queue(self, part_sess_id: int, batch: datatypes.PublicBatch):
        self._message_batches[part_sess_id] = batch

        # In case of auto-split we should return all parent messages ASAP
        # without queue rotation to prevent child's messages before parent's.
        if part_sess_id in self._partition_sessions and self._partition_sessions[part_sess_id].ended:
            self._message_batches.move_to_end(part_sess_id, last=False)

    def receive_batch_nowait(self, max_messages: Optional[int] = None, max_bytes: Optional[int] = None):
        first_error = self._get_first_error()
        if first_error is not None:
            raise first_error

        if not self._message_batches:
            return None

        part_sess_id, batch = self._get_first_batch()

        cutted_batch = batch._pop_batch(max_messages=max_messages, max_bytes=max_bytes)
        if self._metrics.tracks_lifecycle:
            self._metrics.remove_local_buffer_messages(
                len(cutted_batch.messages),
                cutted_batch._partition_session,
            )

        if not batch.empty():
            self._return_batch_to_queue(part_sess_id, batch)

        self._buffer_release_bytes(cutted_batch._bytes_size)

        return cutted_batch

    def receive_message_nowait(self):
        first_error = self._get_first_error()
        if first_error is not None:
            raise first_error

        if not self._message_batches:
            return None

        part_sess_id, batch = self._get_first_batch()

        message, msgs_left = batch._pop()
        if self._metrics.tracks_lifecycle:
            self._metrics.remove_local_buffer_messages(1, message._partition_session)

        if not msgs_left:
            self._buffer_release_bytes(batch._bytes_size)
        else:
            # TODO: we should somehow release bytes from single message as well
            self._return_batch_to_queue(part_sess_id, batch)

        return message

    def commit(self, batch: datatypes.ICommittable) -> datatypes.PartitionSession.CommitAckWaiter:
        partition_session = batch._commit_get_partition_session()

        if partition_session.reader_reconnector_id != self._reader_reconnector_id:
            raise TopicReaderError("reader can commit only self-produced messages")

        if partition_session.reader_stream_id != self._id:
            raise PublicTopicReaderPartitionExpiredError("commit messages after reconnect to server")

        if partition_session.id not in self._partition_sessions:
            raise PublicTopicReaderPartitionExpiredError("commit messages after server stop the partition read session")

        commit_range = batch._commit_get_offsets_range()
        waiter = partition_session.add_waiter(commit_range.end)

        if not waiter.future.done():
            client_message = StreamReadMessage.CommitOffsetRequest(
                commit_offsets=[
                    StreamReadMessage.CommitOffsetRequest.PartitionCommitOffset(
                        partition_session_id=partition_session.id,
                        offsets=[commit_range],
                    )
                ]
            )
            if self._stream is not None:
                self._stream.write(StreamReadMessage.FromClient(client_message=client_message))
                self._metrics.record_commit_offset_queued(partition_session, commit_range.end)
                self._metrics.record_commit_queued(
                    commit_range.end - commit_range.start,
                    partition_session.topic_path,
                )

        return waiter

    async def _handle_background_errors(self):
        done, _ = await asyncio.wait(self._background_tasks, return_when=asyncio.FIRST_EXCEPTION)
        for f in done:
            f = f  # type: asyncio.Future
            err = f.exception()
            if not isinstance(err, ydb.Error):
                old_err = err
                err = ydb.Error("Background process failed unexpected")
                err.__cause__ = old_err
            self._set_first_error(err)

    async def _read_messages_loop(self):
        try:
            logger.debug("%s start read loop", self._log_prefix)
            initial_credit_bytes = self._buffer_size_bytes
            self._stream.write(
                StreamReadMessage.FromClient(
                    client_message=StreamReadMessage.ReadRequest(
                        bytes_size=initial_credit_bytes,
                    ),
                )
            )
            self._metrics.reset_credit_balance_bytes(initial_credit_bytes)
            while True:
                try:
                    message = await self._stream.receive()  # type: StreamReadMessage.FromServer
                    _process_response(message.server_status)

                    if isinstance(message.server_message, StreamReadMessage.ReadResponse):
                        logger.debug("%s read %s bytes", self._log_prefix, message.server_message.bytes_size)
                        self._on_read_response(message.server_message)

                    elif isinstance(message.server_message, StreamReadMessage.CommitOffsetResponse):
                        self._on_commit_response(message.server_message)

                    elif isinstance(
                        message.server_message,
                        StreamReadMessage.StartPartitionSessionRequest,
                    ):
                        logger.debug(
                            "%s start partition %s",
                            self._log_prefix,
                            message.server_message.partition_session.partition_session_id,
                        )
                        await self._on_start_partition_session(message.server_message)

                    elif isinstance(
                        message.server_message,
                        StreamReadMessage.StopPartitionSessionRequest,
                    ):
                        logger.debug(
                            "%s stop partition %s",
                            self._log_prefix,
                            message.server_message.partition_session_id,
                        )
                        await self._on_partition_session_stop(message.server_message)

                    elif isinstance(
                        message.server_message,
                        StreamReadMessage.EndPartitionSession,
                    ):
                        logger.debug(
                            "%s end partition %s",
                            self._log_prefix,
                            message.server_message.partition_session_id,
                        )
                        self._on_end_partition_session(message.server_message)

                    elif isinstance(message.server_message, UpdateTokenResponse):
                        self._update_token_event.set()

                    else:
                        raise issues.UnexpectedGrpcMessage(
                            "Unexpected message in _read_messages_loop: %s" % type(message.server_message)
                        )
                except issues.UnexpectedGrpcMessage as e:
                    logger.exception("%s unexpected message in stream reader: %s", self._log_prefix, e)

                self._state_changed.set()
        except asyncio.CancelledError as e:
            logger.debug("%s error: %s", self._log_prefix, e)
            if not self._closed:
                self._set_first_error(issues.ConnectionLost("gRPC stream cancelled"))
            raise
        except Exception as e:
            logger.debug("%s error: %s", self._log_prefix, e)
            self._set_first_error(e)
            return

    async def _update_token_loop(self):
        while True:
            await asyncio.sleep(self._update_token_interval)
            if self._get_token_function is None:
                return
            token = self._get_token_function()
            if asyncio.iscoroutine(token):
                token = await token
            await self._update_token(token=token)

    async def _update_token(self, token: str):
        await self._update_token_event.wait()
        try:
            msg = StreamReadMessage.FromClient(UpdateTokenRequest(token))
            if self._stream is not None:
                self._stream.write(msg)
        finally:
            self._update_token_event.clear()

    async def _on_start_partition_session(self, message: StreamReadMessage.StartPartitionSessionRequest):
        try:
            if message.partition_session.partition_session_id in self._partition_sessions:
                raise TopicReaderError(
                    "Double start partition session: %s" % message.partition_session.partition_session_id
                )

            partition_session = datatypes.PartitionSession(
                id=message.partition_session.partition_session_id,
                state=datatypes.PartitionSession.State.Active,
                topic_path=message.partition_session.path,
                partition_id=message.partition_session.partition_id,
                committed_offset=message.committed_offset,
                reader_reconnector_id=self._reader_reconnector_id,
                reader_stream_id=self._id,
            )
            self._partition_sessions[partition_session.id] = partition_session
            self._metrics.add_partition_session(partition_session.topic_path, partition_session)

            event = events.OnPartitionSessionStart(
                topic=message.partition_session.path,
                partition_id=message.partition_session.partition_id,
                committed_offset=message.committed_offset,
                read_offset=message.partition_offsets.start,
                end_offset=message.partition_offsets.end,
                _confirm_callback=lambda read_offset, commit_offset: self._confirm_partition_session_start(
                    partition_session, read_offset, commit_offset
                ),
            )

            if self._settings.event_handler is None:
                event.confirm()
            else:
                await self._settings.event_handler._dispatch(event)
        except YdbError as err:
            self._set_first_error(err)

    def _confirm_partition_session_start(
        self,
        partition_session: datatypes.PartitionSession,
        read_offset: Optional[int],
        commit_offset: Optional[int],
    ):
        try:
            in_reader_loop = asyncio.get_running_loop() is self._loop
        except RuntimeError:
            in_reader_loop = False

        if not in_reader_loop:
            try:
                self._loop.call_soon_threadsafe(
                    self._confirm_partition_session_start, partition_session, read_offset, commit_offset
                )
            except RuntimeError:
                if not self._loop.is_closed():
                    raise
            return

        if self._closed or self._stream is None:
            return

        if self._partition_sessions.get(partition_session.id) is not partition_session:
            return

        self._stream.write(
            StreamReadMessage.FromClient(
                client_message=StreamReadMessage.StartPartitionSessionResponse(
                    partition_session_id=partition_session.id,
                    read_offset=read_offset,
                    commit_offset=commit_offset,
                )
            ),
        )
        if commit_offset is not None:
            partition_session._next_message_start_commit_offset = max(partition_session.committed_offset, commit_offset)

    async def _on_partition_session_stop(self, message: StreamReadMessage.StopPartitionSessionRequest):
        if message.partition_session_id not in self._partition_sessions:
            # may if receive stop partition with graceful=false after response on stop partition
            # with graceful=true and remove partition from internal dictionary
            return

        partition = self._partition_sessions.pop(message.partition_session_id)
        partition.close()
        self._metrics.remove_partition_session(partition.topic_path, partition)

        if message.graceful and self._stream is not None:
            self._stream.write(
                StreamReadMessage.FromClient(
                    client_message=StreamReadMessage.StopPartitionSessionResponse(
                        partition_session_id=message.partition_session_id,
                    )
                )
            )

        if self._settings.event_handler is not None:
            await self._settings.event_handler._dispatch(
                events.OnPartitionSessionStop(
                    topic=partition.topic_path,
                    partition_id=partition.partition_id,
                    committed_offset=message.committed_offset,
                    graceful=message.graceful,
                )
            )

    def _on_end_partition_session(self, message: StreamReadMessage.EndPartitionSession):
        logger.debug(
            f"End partition session with id: {message.partition_session_id}, "
            f"child partitions: {message.child_partition_ids}"
        )

        if message.partition_session_id in self._partition_sessions:
            # Mark partition session as ended not to shuffle messages.
            self._partition_sessions[message.partition_session_id].end()

    def _on_read_response(self, message: StreamReadMessage.ReadResponse):
        received_at = self._metrics.capture_received_at() if self._metrics.events_enabled else None
        self._buffer_consume_bytes(message.bytes_size)
        if self._metrics.events_enabled:
            self._metrics.record_received_bytes(message.bytes_size)

        batches = self._read_response_to_batches(message)
        for batch in batches:
            if received_at is not None:
                batch._received_at = received_at
            self._batches_to_decode.put_nowait(batch)

        if self._metrics.tracks_lifecycle:
            self._metrics.record_received_messages(batches, received_at=received_at)

    def _on_commit_response(self, message: StreamReadMessage.CommitOffsetResponse):
        for partition_offset in message.partitions_committed_offsets:
            if partition_offset.partition_session_id not in self._partition_sessions:
                continue

            session = self._partition_sessions[partition_offset.partition_session_id]
            acknowledged_messages = session.ack_notify(partition_offset.committed_offset)
            self._metrics.record_commit_offset_acknowledged(
                session,
                partition_offset.committed_offset,
            )
            self._metrics.record_commit_acknowledged(
                acknowledged_messages,
                session.topic_path,
            )

    def _buffer_consume_bytes(self, bytes_size):
        self._buffer_size_bytes -= bytes_size
        self._metrics.add_credit_balance_bytes(-bytes_size)

    def _buffer_release_bytes(self, bytes_size):
        self._pending_buffer_release_bytes += bytes_size
        if self._pending_buffer_release_bytes >= self._min_buffer_release_bytes:
            released_bytes = self._pending_buffer_release_bytes
            self._stream.write(
                StreamReadMessage.FromClient(
                    client_message=StreamReadMessage.ReadRequest(
                        bytes_size=released_bytes,
                    )
                )
            )
            self._buffer_size_bytes += released_bytes
            self._pending_buffer_release_bytes = 0
            self._metrics.add_credit_balance_bytes(released_bytes)

    def _read_response_to_batches(self, message: StreamReadMessage.ReadResponse) -> typing.List[datatypes.PublicBatch]:
        batches: typing.List[datatypes.PublicBatch] = []

        batch_count = sum(len(p.batches) for p in message.partition_data)
        if batch_count == 0:
            return batches

        bytes_per_batch = message.bytes_size // batch_count
        additional_bytes_to_last_batch = message.bytes_size - bytes_per_batch * batch_count

        for partition_data in message.partition_data:
            partition_session = self._partition_sessions[partition_data.partition_session_id]
            for server_batch in partition_data.batches:
                messages = []
                for message_data in server_batch.message_data:
                    mess = datatypes.PublicMessage(
                        seqno=message_data.seq_no,
                        created_at=message_data.created_at,
                        message_group_id=message_data.message_group_id,
                        session_metadata=server_batch.write_session_meta,
                        offset=message_data.offset,
                        written_at=server_batch.written_at,
                        producer_id=server_batch.producer_id,
                        data=message_data.data,
                        metadata_items=message_data.metadata_items,
                        _partition_session=partition_session,
                        _commit_start_offset=partition_session._next_message_start_commit_offset,
                        _commit_end_offset=message_data.offset + 1,
                    )
                    messages.append(mess)
                    partition_session._next_message_start_commit_offset = mess._commit_end_offset

                if messages:
                    batch = datatypes.PublicBatch(
                        messages=messages,
                        _partition_session=partition_session,
                        _bytes_size=bytes_per_batch,
                        _codec=Codec(server_batch.codec),
                    )
                    batches.append(batch)

        batches[-1]._bytes_size += additional_bytes_to_last_batch
        return batches

    async def _decode_batches_loop(self):
        while True:
            batch = await self._batches_to_decode.get()
            logger.debug("%s decode batch %s messages", self._log_prefix, len(batch.messages))
            await self._decode_batch_inplace(batch)
            self._add_batch_to_queue(batch)
            self._state_changed.set()

    def _add_batch_to_queue(self, batch: datatypes.PublicBatch):
        part_sess_id = batch._partition_session.id
        if part_sess_id in self._message_batches:
            self._message_batches[part_sess_id]._extend(batch)
            logger.debug(
                "%s extend batch partition=%s size=%s",
                self._log_prefix,
                part_sess_id,
                len(batch.messages),
            )
            return

        self._message_batches[part_sess_id] = batch
        logger.debug(
            "%s new batch partition=%s size=%s",
            self._log_prefix,
            part_sess_id,
            len(batch.messages),
        )

    async def _decode_batch_inplace(self, batch):
        if batch._codec == Codec.CODEC_RAW:
            return

        try:
            decode_func = self._decoders[batch._codec]
        except KeyError:
            error = PublicTopicReaderUnexpectedCodecError("Receive message with unexpected codec: %s" % batch._codec)
            if batch._received_at is not None and self._metrics.events_enabled:
                processing_duration = monotonic() - batch._received_at
                codec = _codec_name(batch._codec)
                for _ in batch.messages:
                    self._metrics.record_compression_duration(0.0, codec, batch._partition_session.topic_path, error)
                    self._metrics.record_message_processing_duration(
                        processing_duration,
                        codec,
                        batch._partition_session.topic_path,
                        error,
                    )
            raise error

        decode_data_futures = []
        if batch._received_at is None or not self._metrics.events_enabled:
            for message in batch.messages:
                future = self._loop.run_in_executor(self._decode_executor, decode_func, message.data)
                decode_data_futures.append(future)

            decoded_data = await asyncio.gather(*decode_data_futures)
            for index, message in enumerate(batch.messages):
                message.data = decoded_data[index]

            batch._codec = Codec.CODEC_RAW
            return

        for message in batch.messages:
            future = self._loop.run_in_executor(
                self._decode_executor, self._decode_with_timing, decode_func, message.data
            )
            decode_data_futures.append(future)

        decoded_data = await asyncio.gather(*decode_data_futures)
        processing_duration = monotonic() - batch._received_at
        processing_error = next((error for _, _, error in decoded_data if error is not None), None)
        codec = _codec_name(batch._codec)
        topic = batch._partition_session.topic_path

        for _, compression_duration, error in decoded_data:
            self._metrics.record_compression_duration(compression_duration, codec, topic, error)
            self._metrics.record_message_processing_duration(processing_duration, codec, topic, processing_error)

        if processing_error is not None:
            raise processing_error

        for index, message in enumerate(batch.messages):
            message.data = decoded_data[index][0]

        batch._codec = Codec.CODEC_RAW

    @staticmethod
    def _decode_with_timing(decode_func, data):
        started_at = monotonic()
        try:
            decoded = decode_func(data)
            return decoded, monotonic() - started_at, None
        except Exception as error:
            return None, monotonic() - started_at, error

    def _set_first_error(self, err: YdbError):
        try:
            self._first_error.set_result(err)
            self._state_changed.set()
        except asyncio.InvalidStateError:
            # skip later set errors
            pass

    def _get_first_error(self) -> Optional[YdbError]:
        if self._first_error.done():
            return self._first_error.result()
        return None

    async def flush(self):
        futures = []
        for session in self._partition_sessions.values():
            futures.extend(w.future for w in session._ack_waiters)

        if not futures:
            return

        all_acks_received = asyncio.ensure_future(asyncio.wait(futures))
        try:
            await asyncio.wait((all_acks_received, self._first_error), return_when=asyncio.FIRST_COMPLETED)
        finally:
            all_acks_received.cancel()

    async def close(self, flush: bool):
        if self._closed:
            return

        self._closed = True
        logger.debug("%s close", self._log_prefix)

        try:
            if flush:
                await self.flush()
        finally:
            try:
                self._set_first_error(TopicReaderStreamClosedError())
                self._state_changed.set()
                if self._stream is not None:
                    self._stream.close()

                for session in self._partition_sessions.values():
                    session.close()
                self._partition_sessions.clear()

                for task in self._background_tasks:
                    task.cancel()

                if self._background_tasks:
                    await asyncio.wait(self._background_tasks)
            finally:
                try:
                    self._metrics.reset_credit_balance_bytes()
                finally:
                    try:
                        self._metrics.reset_local_buffer_messages()
                    finally:
                        self._metrics.reset_partition_sessions()
        logger.debug("%s was closed", self._log_prefix)
