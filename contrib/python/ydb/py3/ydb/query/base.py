import asyncio
import enum
import functools
from collections import defaultdict

import typing
from typing import (
    Optional,
    Any,
    Callable,
    List,
    DefaultDict,
    TypeVar,
    Union,
    cast,
)

from .._grpc.grpcwrapper import ydb_query
from .._grpc.grpcwrapper.ydb_query_public_types import (
    BaseQueryTxMode,
    ArrowFormatSettings,
    VirtualTimestamp,
)
from ..connection import _RpcState as RpcState
from .. import convert
from .. import issues
from .. import _utilities
from .. import _apis

from ydb._topic_common.common import CallFromSyncToAsync, _get_shared_event_loop
from ydb._grpc.grpcwrapper.common_utils import to_thread

if typing.TYPE_CHECKING:
    from .transaction import BaseQueryTxContext
    from .session import BaseQuerySession

CallableT = TypeVar("CallableT", bound=Callable[..., Any])


class QuerySyntax(enum.IntEnum):
    UNSPECIFIED = 0
    YQL_V1 = 1
    PG = 2


class QueryExecMode(enum.IntEnum):
    UNSPECIFIED = 0
    PARSE = 10
    VALIDATE = 20
    EXPLAIN = 30
    EXECUTE = 50


class QueryExplainResultFormat(enum.Enum):
    STR = 0
    DICT = 10


class QueryStatsMode(enum.IntEnum):
    UNSPECIFIED = 0
    NONE = 10
    BASIC = 20
    FULL = 30
    PROFILE = 40


class QuerySchemaInclusionMode(enum.IntEnum):
    UNSPECIFIED = 0
    ALWAYS = 1
    FIRST_ONLY = 2


class QueryResultSetFormat(enum.IntEnum):
    UNSPECIFIED = 0
    VALUE = 1
    ARROW = 2


class SyncResponseContextIterator(_utilities.SyncResponseIterator):
    """Streams ExecuteQuery results."""

    def __init__(self, it, wrapper, on_error=None, on_finish=None, on_complete=None):
        super().__init__(it, wrapper)
        self._on_error = on_error
        self._on_finish = on_finish
        self._on_complete = on_complete

    def __enter__(self) -> "SyncResponseContextIterator":
        return self

    def cancel(self):
        error = issues.Cancelled("Query stream was cancelled by client")
        if self._on_error:
            self._on_error(error)
        self._call_on_finish(error)
        return super().cancel()

    def _next(self):
        try:
            return super()._next()
        except StopIteration:
            # Normal stream termination is not an error and must not invalidate
            # the session.
            if self._on_complete is not None:
                self._on_complete()
                self._on_complete = None
            self._call_on_finish()
            raise
        except BaseException as e:
            # BaseException (not Exception) for parity with the async iterator:
            # KeyboardInterrupt / SystemExit should still invalidate the session
            # before they propagate, otherwise the next caller that reuses the
            # session races the undrained stream and the server can reply with
            # SessionBusy.
            if self._on_error:
                self._on_error(e)
            self._call_on_finish(e)
            raise

    def _call_on_finish(self, exception=None):
        if self._on_finish is not None:
            self._on_finish(exception)
            self._on_finish = None
        self._on_error = None
        self._on_complete = None

    def __del__(self):
        self._call_on_finish()

    def __exit__(self, exc_type, exc_val, exc_tb):
        #  To close stream on YDB it is necessary to scroll through it to the end.
        # Errors during the cleanup drain have already been reported to _on_error
        # inside _next; swallow them here so __exit__ does not mask a primary
        # exception and the caller's own cleanup (e.g. tx rollback) can still run.
        try:
            for _ in self:
                pass
        except BaseException:
            pass
        self._call_on_finish()


class QueryClientSettings:
    def __init__(self):
        self._native_datetime_in_result_sets = True
        self._native_date_in_result_sets = True
        self._native_json_in_result_sets = True
        self._native_interval_in_result_sets = True
        self._native_timestamp_in_result_sets = True

    def with_native_timestamp_in_result_sets(self, enabled: bool) -> "QueryClientSettings":
        self._native_timestamp_in_result_sets = enabled
        return self

    def with_native_interval_in_result_sets(self, enabled: bool) -> "QueryClientSettings":
        self._native_interval_in_result_sets = enabled
        return self

    def with_native_json_in_result_sets(self, enabled: bool) -> "QueryClientSettings":
        self._native_json_in_result_sets = enabled
        return self

    def with_native_date_in_result_sets(self, enabled: bool) -> "QueryClientSettings":
        self._native_date_in_result_sets = enabled
        return self

    def with_native_datetime_in_result_sets(self, enabled: bool) -> "QueryClientSettings":
        self._native_datetime_in_result_sets = enabled
        return self


def create_execute_query_request(
    query: str,
    session_id: str,
    tx_id: Optional[str],
    commit_tx: Optional[bool],
    tx_mode: Optional[BaseQueryTxMode],
    syntax: Optional[QuerySyntax],
    exec_mode: Optional[QueryExecMode],
    stats_mode: Optional[QueryStatsMode],
    schema_inclusion_mode: Optional[QuerySchemaInclusionMode],
    result_set_format: Optional[QueryResultSetFormat],
    arrow_format_settings: Optional[ArrowFormatSettings],
    parameters: Optional[dict],
    concurrent_result_sets: Optional[bool],
    pool_id: Optional[str],
    type_mapping: Optional[typing.Mapping] = None,
) -> ydb_query.ExecuteQueryRequest:
    try:
        syntax = QuerySyntax.YQL_V1 if not syntax else syntax
        exec_mode = QueryExecMode.EXECUTE if not exec_mode else exec_mode
        stats_mode = QueryStatsMode.NONE if stats_mode is None else stats_mode
        schema_inclusion_mode = (
            QuerySchemaInclusionMode.ALWAYS if schema_inclusion_mode is None else schema_inclusion_mode
        )
        result_set_format = QueryResultSetFormat.VALUE if result_set_format is None else result_set_format

        tx_control = None
        if not tx_id and not tx_mode:
            tx_control = None
        elif tx_id:
            tx_control = ydb_query.TransactionControl(
                tx_id=tx_id,
                commit_tx=commit_tx,
                begin_tx=None,
            )
        elif tx_mode is not None:
            tx_control = ydb_query.TransactionControl(
                begin_tx=ydb_query.TransactionSettings(
                    tx_mode=tx_mode,
                ),
                commit_tx=commit_tx,
                tx_id=None,
            )

        return ydb_query.ExecuteQueryRequest(
            session_id=session_id,
            query_content=ydb_query.QueryContent.from_public(
                query=query,
                syntax=syntax,
            ),
            tx_control=tx_control,
            exec_mode=exec_mode,
            parameters=parameters if parameters is not None else {},
            concurrent_result_sets=concurrent_result_sets if concurrent_result_sets is not None else False,
            stats_mode=stats_mode,
            schema_inclusion_mode=schema_inclusion_mode,
            result_set_format=result_set_format,
            arrow_format_settings=arrow_format_settings,
            pool_id=pool_id,
            type_mapping=type_mapping,
        )
    except BaseException as e:
        raise issues.ClientInternalError("Unable to prepare execute request") from e


def bad_session_handler(func: CallableT) -> CallableT:
    @functools.wraps(func)
    def decorator(rpc_state, response_pb, session: "BaseQuerySession", *args, **kwargs):
        try:
            return func(rpc_state, response_pb, session, *args, **kwargs)
        except (issues.BadSession, issues.SessionExpired):
            session._close_session(invalidate=True, reason="bad_session")
            raise

    return cast(CallableT, decorator)


@bad_session_handler
def wrap_execute_query_response(
    rpc_state: Optional[RpcState],
    response_pb: _apis.ydb_query.ExecuteQueryResponsePart,
    session: "BaseQuerySession",
    tx: Optional["BaseQueryTxContext"] = None,
    commit_tx: Optional[bool] = False,
    settings: Optional[QueryClientSettings] = None,
) -> Optional[convert.ResultSet]:
    issues._process_response(response_pb)
    if tx and commit_tx:
        tx._move_to_commited()
    elif tx and response_pb.tx_meta and not tx.tx_id:
        tx._move_to_beginned(response_pb.tx_meta.id)

    if response_pb.HasField("exec_stats"):
        if tx is not None:
            tx._last_query_stats = response_pb.exec_stats
        if session is not None:
            session._last_query_stats = response_pb.exec_stats

    if response_pb.HasField("result_set"):
        return convert.ResultSet.from_message(
            response_pb.result_set,
            settings,
            index=response_pb.result_set_index,
            type_mapping=getattr(session._driver_config, "type_mapping", None),
        )

    return None


class CommitTimestampTracker:
    """Publish only a timestamp carried by the final, successfully drained part."""

    def __init__(self, session: "BaseQuerySession"):
        self._session = session
        self._last_timestamp: Optional[VirtualTimestamp] = None

    def observe(self, response_pb: _apis.ydb_query.ExecuteQueryResponsePart) -> None:
        self._last_timestamp = None
        if response_pb.HasField("commit_timestamp"):
            config = self._session._driver_config
            self._last_timestamp = VirtualTimestamp(
                response_pb.commit_timestamp.plan_step,
                response_pb.commit_timestamp.tx_id,
                getattr(config, "database", None),
                getattr(config, "endpoint", None),
            )

    @property
    def commit_timestamp(self) -> Optional[VirtualTimestamp]:
        return self._last_timestamp


class TxEvent(enum.Enum):
    BEFORE_COMMIT = "BEFORE_COMMIT"
    AFTER_COMMIT = "AFTER_COMMIT"
    BEFORE_ROLLBACK = "BEFORE_ROLLBACK"
    AFTER_ROLLBACK = "AFTER_ROLLBACK"


class CallbackHandlerMode(enum.Enum):
    SYNC = "SYNC"
    ASYNC = "ASYNC"


def _get_sync_callback(method: typing.Callable, loop: Optional[asyncio.AbstractEventLoop]):
    if asyncio.iscoroutinefunction(method):
        if loop is None:
            loop = _get_shared_event_loop()

        def async_to_sync_callback(*args, **kwargs):
            caller = CallFromSyncToAsync(loop)
            return caller.safe_call_with_result(method(*args, **kwargs), 10)

        return async_to_sync_callback
    return method


def _get_async_callback(method: typing.Callable):
    if asyncio.iscoroutinefunction(method):
        return method

    async def sync_to_async_callback(*args, **kwargs):
        return await to_thread(method, *args, **kwargs, executor=None)

    return sync_to_async_callback


class CallbackHandler:
    _callbacks: DefaultDict[str, List[Callable[..., Any]]]
    _callback_mode: CallbackHandlerMode

    def _init_callback_handler(self, mode: CallbackHandlerMode) -> None:
        self._callbacks = defaultdict(list)
        self._callback_mode = mode

    def _execute_callbacks_sync(self, event_name: Union[str, TxEvent], *args: Any, **kwargs: Any) -> None:
        key = event_name.value if isinstance(event_name, TxEvent) else event_name
        for callback in self._callbacks[key]:
            callback(self, *args, **kwargs)

    async def _execute_callbacks_async(self, event_name: Union[str, TxEvent], *args: Any, **kwargs: Any) -> None:
        key = event_name.value if isinstance(event_name, TxEvent) else event_name
        tasks = [asyncio.create_task(callback(self, *args, **kwargs)) for callback in self._callbacks[key]]
        if not tasks:
            return
        await asyncio.gather(*tasks)

    def _prepare_callback(
        self, callback: typing.Callable[..., Any], loop: Optional[asyncio.AbstractEventLoop]
    ) -> typing.Callable[..., Any]:
        if self._callback_mode == CallbackHandlerMode.SYNC:
            return _get_sync_callback(callback, loop)
        return _get_async_callback(callback)

    def _add_callback(
        self,
        event_name: Union[str, TxEvent],
        callback: typing.Callable[..., Any],
        loop: Optional[asyncio.AbstractEventLoop],
    ) -> None:
        key = event_name.value if isinstance(event_name, TxEvent) else event_name
        self._callbacks[key].append(self._prepare_callback(callback, loop))
