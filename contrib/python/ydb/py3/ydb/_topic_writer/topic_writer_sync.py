from __future__ import annotations

import asyncio
import concurrent.futures
import logging
import threading
import typing
from concurrent.futures import Future
from typing import Union, List, Optional

from .._grpc.grpcwrapper.common_utils import SupportedDriverType
from .topic_writer import (
    PublicWriterSettings,
    PublicWriterInitInfo,
    PublicWriteResult,
    Message,
    TopicWriterClosedError,
)

from ..query.base import TxEvent

from .topic_writer_asyncio import (
    TxWriterAsyncIO,
    WriterAsyncIO,
)
from .._topic_common.common import (
    _get_shared_event_loop,
    TimeoutType,
    CallFromSyncToAsync,
)

if typing.TYPE_CHECKING:
    from ..query.transaction import BaseQueryTxContext

logger = logging.getLogger(__name__)


class WriterSync:
    _caller: CallFromSyncToAsync
    _async_writer: WriterAsyncIO
    _closed: bool
    _close_future: Optional[Future]
    _close_lock: threading.Lock
    _parent: typing.Any  # need for prevent close parent client by GC

    def __init__(
        self,
        driver: SupportedDriverType,
        settings: PublicWriterSettings,
        *,
        eventloop: Optional[asyncio.AbstractEventLoop] = None,
        _parent=None,
    ):

        self._closed = False
        self._close_future = None
        self._close_flush = False
        self._close_lock = threading.Lock()

        if eventloop:
            loop = eventloop
        else:
            loop = _get_shared_event_loop()

        self._caller = CallFromSyncToAsync(loop)

        async def create_async_writer():
            return WriterAsyncIO(driver, settings)

        self._async_writer = self._caller.safe_call_with_result(create_async_writer(), None)
        self._parent = _parent

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        try:
            self.close()
        except BaseException:
            if exc_val is None:
                raise

    def __del__(self):
        if not self._closed:
            try:
                logger.debug("Topic writer was not closed properly. Consider using method close().")
                self.close(flush=False)
            except BaseException:
                logger.warning("Something went wrong during writer close in __del__")

    def close(self, *, flush: bool = True, timeout: TimeoutType = None):
        with self._close_lock:
            close_future = self._close_future
            if close_future is None or (self._close_flush and not flush and not close_future.done()):
                self._close_flush = flush
                logger.debug("Close topic writer")
                self._closed = True
                close_coro = self._async_writer.close(flush=flush)
                try:
                    close_future = self._caller.unsafe_call_with_future(close_coro)
                except BaseException as error:
                    close_coro.close()
                    close_future = Future()
                    close_future.set_exception(error)
                self._close_future = close_future

        try:
            return close_future.result(timeout)
        except concurrent.futures.TimeoutError:
            raise TimeoutError()

    def _check_closed(self):
        if self._closed:
            raise TopicWriterClosedError()

    def async_flush(self) -> Future:
        self._check_closed()

        return self._caller.unsafe_call_with_future(self._async_writer.flush())

    def flush(self, *, timeout=None):
        self._check_closed()

        logger.debug("flush writer")

        return self._caller.unsafe_call_with_result(self._async_writer.flush(), timeout)

    def async_wait_init(self) -> Future[PublicWriterInitInfo]:
        self._check_closed()

        logger.debug("wait writer init")

        return self._caller.unsafe_call_with_future(self._async_writer.wait_init())

    def wait_init(self, *, timeout: TimeoutType = None) -> PublicWriterInitInfo:
        self._check_closed()

        logger.debug("wait writer init")

        return self._caller.unsafe_call_with_result(self._async_writer.wait_init(), timeout)

    def write(
        self,
        messages: Union[Message, List[Message]],
        timeout: TimeoutType = None,
    ):
        self._check_closed()

        logger.debug(
            "write %s messages",
            len(messages) if isinstance(messages, list) else 1,
        )

        self._caller.safe_call_with_result(self._async_writer.write(messages), timeout)

    def async_write_with_ack(
        self,
        messages: Union[Message, List[Message]],
    ) -> Future[Union[PublicWriteResult, List[PublicWriteResult]]]:
        self._check_closed()

        return self._caller.unsafe_call_with_future(self._async_writer.write_with_ack(messages))

    def write_with_ack(
        self,
        messages: Union[Message, List[Message]],
        timeout: Union[float, None] = None,
    ) -> Union[PublicWriteResult, List[PublicWriteResult]]:
        self._check_closed()

        logger.debug(
            "write_with_ack %s messages",
            len(messages) if isinstance(messages, list) else 1,
        )

        return self._caller.unsafe_call_with_result(self._async_writer.write_with_ack(messages), timeout=timeout)


class TxWriterSync(WriterSync):
    def __init__(
        self,
        tx: "BaseQueryTxContext",
        driver: SupportedDriverType,
        settings: PublicWriterSettings,
        *,
        eventloop: Optional[asyncio.AbstractEventLoop] = None,
        _parent=None,
    ):

        self._closed = False
        self._close_future = None
        self._close_flush = False
        self._close_lock = threading.Lock()

        if eventloop:
            loop = eventloop
        else:
            loop = _get_shared_event_loop()

        self._caller = CallFromSyncToAsync(loop)

        async def create_async_writer():
            return TxWriterAsyncIO(tx, driver, settings, _is_implicit=True)

        self._async_writer = self._caller.safe_call_with_result(create_async_writer(), None)
        self._parent = _parent

        tx._add_callback(TxEvent.BEFORE_COMMIT, self._on_before_commit, None)
        tx._add_callback(TxEvent.BEFORE_ROLLBACK, self._on_before_rollback, None)

    def _on_before_commit(self, tx: "BaseQueryTxContext"):
        self.close()

    def _on_before_rollback(self, tx: "BaseQueryTxContext"):
        self.close(flush=False)
