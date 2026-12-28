import abc
import logging
import enum
import functools
import weakref
from typing import (
    Any,
    Awaitable,
    Generic,
    Iterable,
    Optional,
    TYPE_CHECKING,
    TypeVar,
    Union,
    Callable,
    cast,
    overload,
)

from .. import (
    _apis,
    issues,
)
from ..observability.tracing import SpanName, create_ydb_span, span_finish_callback
from .._grpc.grpcwrapper import ydb_topic as _ydb_topic
from .._grpc.grpcwrapper import ydb_query as _ydb_query
from .._grpc.grpcwrapper.ydb_query_public_types import VirtualTimestamp
from ..connection import _RpcState as RpcState
from .._typing import DriverT

from . import base
from ..settings import BaseRequestSettings

if TYPE_CHECKING:
    from .session import BaseQuerySession
    from ..driver import Driver as SyncDriver
    from ..aio.driver import Driver as AsyncDriver

logger = logging.getLogger(__name__)
CallableT = TypeVar("CallableT", bound=Callable[..., Any])


class QueryTxStateEnum(enum.Enum):
    NOT_INITIALIZED = "NOT_INITIALIZED"
    BEGINED = "BEGINED"
    COMMITTED = "COMMITTED"
    ROLLBACKED = "ROLLBACKED"
    DEAD = "DEAD"


class QueryTxStateHelper(abc.ABC):
    _VALID_TRANSITIONS = {
        QueryTxStateEnum.NOT_INITIALIZED: [
            QueryTxStateEnum.BEGINED,
            QueryTxStateEnum.DEAD,
            QueryTxStateEnum.COMMITTED,
            QueryTxStateEnum.ROLLBACKED,
        ],
        QueryTxStateEnum.BEGINED: [QueryTxStateEnum.COMMITTED, QueryTxStateEnum.ROLLBACKED, QueryTxStateEnum.DEAD],
        QueryTxStateEnum.COMMITTED: [],
        QueryTxStateEnum.ROLLBACKED: [],
        QueryTxStateEnum.DEAD: [],
    }

    _SKIP_TRANSITIONS = {
        QueryTxStateEnum.NOT_INITIALIZED: [],
        QueryTxStateEnum.BEGINED: [],
        QueryTxStateEnum.COMMITTED: [QueryTxStateEnum.COMMITTED, QueryTxStateEnum.ROLLBACKED],
        QueryTxStateEnum.ROLLBACKED: [QueryTxStateEnum.COMMITTED, QueryTxStateEnum.ROLLBACKED],
        QueryTxStateEnum.DEAD: [QueryTxStateEnum.ROLLBACKED],
    }

    @classmethod
    def valid_transition(cls, before: QueryTxStateEnum, after: QueryTxStateEnum) -> bool:
        return after in cls._VALID_TRANSITIONS[before]

    @classmethod
    def should_skip(cls, before: QueryTxStateEnum, after: QueryTxStateEnum) -> bool:
        return after in cls._SKIP_TRANSITIONS[before]

    @classmethod
    def terminal(cls, state: QueryTxStateEnum) -> bool:
        return len(cls._VALID_TRANSITIONS[state]) == 0


def reset_tx_id_handler(func: CallableT) -> CallableT:
    @functools.wraps(func)
    def decorator(rpc_state, response_pb, session: "BaseQuerySession", tx_state: "QueryTxState", *args, **kwargs):
        try:
            return func(rpc_state, response_pb, session, tx_state, *args, **kwargs)
        except issues.Error:
            tx_state._change_state(QueryTxStateEnum.DEAD)
            tx_state.tx_id = None
            raise

    return cast(CallableT, decorator)


class QueryTxState:
    tx_id: Optional[str]
    tx_mode: base.BaseQueryTxMode
    _state: QueryTxStateEnum

    def __init__(self, tx_mode: base.BaseQueryTxMode):
        """
        Holds transaction context manager info
        :param tx_mode: A mode of transaction
        """
        self.tx_id = None
        self.tx_mode = tx_mode
        self._state = QueryTxStateEnum.NOT_INITIALIZED

    def _check_invalid_transition(self, target: QueryTxStateEnum) -> None:
        if not QueryTxStateHelper.valid_transition(self._state, target):
            raise RuntimeError(f"Transaction could not be moved from {self._state.value} to {target.value}")

    def _change_state(self, target: QueryTxStateEnum) -> None:
        self._check_invalid_transition(target)
        self._state = target

    def _check_tx_ready_to_use(self) -> None:
        if QueryTxStateHelper.terminal(self._state):
            raise RuntimeError(f"Transaction is in terminal state: {self._state.value}")

    def _should_skip(self, target: QueryTxStateEnum) -> bool:
        return QueryTxStateHelper.should_skip(self._state, target)


def _construct_tx_settings(tx_state: QueryTxState) -> _ydb_query.TransactionSettings:
    tx_settings = _ydb_query.TransactionSettings.from_public(tx_state.tx_mode)
    return tx_settings


def _create_begin_transaction_request(
    session: "BaseQuerySession", tx_state: QueryTxState
) -> _apis.ydb_query.BeginTransactionRequest:
    if session.session_id is None:
        raise RuntimeError("Session is not initialized")
    request = _ydb_query.BeginTransactionRequest(
        session_id=session.session_id,
        tx_settings=_construct_tx_settings(tx_state),
    ).to_proto()
    return request


def _create_commit_transaction_request(
    session: "BaseQuerySession", tx_state: QueryTxState
) -> _apis.ydb_query.CommitTransactionRequest:
    if session.session_id is None:
        raise RuntimeError("Session is not initialized")
    if tx_state.tx_id is None:
        raise RuntimeError("Transaction is not started")
    request = _apis.ydb_query.CommitTransactionRequest()
    request.tx_id = tx_state.tx_id
    request.session_id = session.session_id
    return request


def _create_rollback_transaction_request(
    session: "BaseQuerySession", tx_state: QueryTxState
) -> _apis.ydb_query.RollbackTransactionRequest:
    if session.session_id is None:
        raise RuntimeError("Session is not initialized")
    if tx_state.tx_id is None:
        raise RuntimeError("Transaction is not started")
    request = _apis.ydb_query.RollbackTransactionRequest()
    request.tx_id = tx_state.tx_id
    request.session_id = session.session_id
    return request


@base.bad_session_handler
def wrap_tx_begin_response(
    rpc_state: RpcState,
    response_pb: _apis.ydb_query.BeginTransactionResponse,
    session: "BaseQuerySession",
    tx_state: QueryTxState,
    tx: "BaseQueryTxContext",
) -> "BaseQueryTxContext":
    message = _ydb_query.BeginTransactionResponse.from_proto(response_pb)
    if message.status is not None:
        issues._process_response(message.status)
    tx_state._change_state(QueryTxStateEnum.BEGINED)
    tx_state.tx_id = message.tx_meta.tx_id
    return tx


@base.bad_session_handler
@reset_tx_id_handler
def wrap_tx_commit_response(
    rpc_state: RpcState,
    response_pb: _apis.ydb_query.CommitTransactionResponse,
    session: "BaseQuerySession",
    tx_state: QueryTxState,
    tx: "BaseQueryTxContext",
) -> "BaseQueryTxContext":
    config = session._driver_config
    message = _ydb_query.CommitTransactionResponse.from_proto(
        response_pb,
        database=getattr(config, "database", None),
        endpoint=getattr(config, "endpoint", None),
    )
    if message.status is not None:
        issues._process_response(message.status)
    tx_state._change_state(QueryTxStateEnum.COMMITTED)
    tx._commit_timestamp = message.commit_timestamp
    return tx


@base.bad_session_handler
@reset_tx_id_handler
def wrap_tx_rollback_response(
    rpc_state: RpcState,
    response_pb: _apis.ydb_query.RollbackTransactionResponse,
    session: "BaseQuerySession",
    tx_state: QueryTxState,
    tx: "BaseQueryTxContext",
) -> "BaseQueryTxContext":
    message = _ydb_query.RollbackTransactionResponse.from_proto(response_pb)
    if message.status is not None:
        issues._process_response(message.status)
    tx_state._change_state(QueryTxStateEnum.ROLLBACKED)
    return tx


class BaseQueryTxContext(base.CallbackHandler, Generic[DriverT]):
    """Generic transaction context - parametrized by driver type for proper typing."""

    _driver: DriverT
    _prev_stream: Any  # SyncResponseContextIterator or AsyncResponseContextIterator
    _external_error: Optional[BaseException]

    def __init__(self, driver: DriverT, session: "BaseQuerySession", tx_mode: base.BaseQueryTxMode):
        """
        An object that provides a simple transaction context manager that allows statements execution
        in a transaction. You don't have to open transaction explicitly, because context manager encapsulates
        transaction control logic, and opens new transaction if:

        1) By explicit .begin() method;
        2) On execution of a first statement, which is strictly recommended method, because that avoids useless round trip

        This context manager is not thread-safe, so you should not manipulate on it concurrently.

        :param driver: A driver instance
        :param session: A session instance
        :param tx_mode: Transaction mode, which is a one from the following choices:
         1) QuerySerializableReadWrite() which is default mode;
         2) QueryOnlineReadOnly(allow_inconsistent_reads=False);
         3) QuerySnapshotReadOnly();
         4) QueryStaleReadOnly().
        """

        self._driver = driver
        self._tx_state = QueryTxState(tx_mode)
        self.session = session
        self._prev_stream = None
        self._external_error = None
        self._last_query_stats = None
        self._commit_timestamp: Optional[VirtualTimestamp] = None

    @property
    def _driver_config(self):
        return getattr(self._driver, "_driver_config", None)

    @property
    def session_id(self) -> Optional[str]:
        """
        A transaction's session id

        :return: A transaction's session id
        """
        return self.session.session_id

    @property
    def tx_id(self) -> Optional[str]:
        """
        Returns an id of open transaction or None otherwise

        :return: An id of open transaction or None otherwise
        """
        return self._tx_state.tx_id

    @property
    def last_query_stats(self):
        return self._last_query_stats

    @property
    def commit_timestamp(self) -> Optional[VirtualTimestamp]:
        """Commit timestamp, if a StrictSerializableRW write committed successfully."""
        return self._commit_timestamp

    def _tx_identity(self) -> _ydb_topic.TransactionIdentity:
        if not self.tx_id:
            raise RuntimeError("Unable to get tx identity without started tx.")
        if not self.session_id:
            raise RuntimeError("Unable to get tx identity without session.")
        return _ydb_topic.TransactionIdentity(self.tx_id, self.session_id)

    def _set_external_error(self, exc: BaseException) -> None:
        self._external_error = exc

    def _check_external_error_set(self):
        if self._external_error is None:
            return
        raise issues.ClientInternalError("Transaction was failed by external error.") from self._external_error

    # Overloads for _begin_call - sync driver returns value, async driver returns Awaitable
    @overload
    def _begin_call(
        self: "BaseQueryTxContext[SyncDriver]", settings: Optional[BaseRequestSettings]
    ) -> "BaseQueryTxContext[SyncDriver]": ...

    @overload
    def _begin_call(
        self: "BaseQueryTxContext[AsyncDriver]", settings: Optional[BaseRequestSettings]
    ) -> Awaitable["BaseQueryTxContext[AsyncDriver]"]: ...

    def _begin_call(
        self, settings: Optional[BaseRequestSettings]
    ) -> "Union[BaseQueryTxContext[Any], Awaitable[BaseQueryTxContext[Any]]]":
        """Begin transaction. Returns Awaitable in async context."""
        self._tx_state._check_invalid_transition(QueryTxStateEnum.BEGINED)

        return self._driver(
            _create_begin_transaction_request(self.session, self._tx_state),
            _apis.QueryService.Stub,
            _apis.QueryService.BeginTransaction,
            wrap_tx_begin_response,
            settings,
            (self.session, self._tx_state, self),
            preferred_endpoint=self.session._endpoint_key,
        )

    # Overloads for _commit_call
    @overload
    def _commit_call(
        self: "BaseQueryTxContext[SyncDriver]", settings: Optional[BaseRequestSettings]
    ) -> "BaseQueryTxContext[SyncDriver]": ...

    @overload
    def _commit_call(
        self: "BaseQueryTxContext[AsyncDriver]", settings: Optional[BaseRequestSettings]
    ) -> Awaitable["BaseQueryTxContext[AsyncDriver]"]: ...

    def _commit_call(
        self, settings: Optional[BaseRequestSettings]
    ) -> "Union[BaseQueryTxContext[Any], Awaitable[BaseQueryTxContext[Any]]]":
        """Commit transaction. Returns Awaitable in async context."""
        self._check_external_error_set()
        self._tx_state._check_invalid_transition(QueryTxStateEnum.COMMITTED)

        return self._driver(
            _create_commit_transaction_request(self.session, self._tx_state),
            _apis.QueryService.Stub,
            _apis.QueryService.CommitTransaction,
            wrap_tx_commit_response,
            settings,
            (self.session, self._tx_state, self),
            preferred_endpoint=self.session._endpoint_key,
        )

    # Overloads for _rollback_call
    @overload
    def _rollback_call(
        self: "BaseQueryTxContext[SyncDriver]", settings: Optional[BaseRequestSettings]
    ) -> "BaseQueryTxContext[SyncDriver]": ...

    @overload
    def _rollback_call(
        self: "BaseQueryTxContext[AsyncDriver]", settings: Optional[BaseRequestSettings]
    ) -> Awaitable["BaseQueryTxContext[AsyncDriver]"]: ...

    def _rollback_call(
        self, settings: Optional[BaseRequestSettings]
    ) -> "Union[BaseQueryTxContext[Any], Awaitable[BaseQueryTxContext[Any]]]":
        """Rollback transaction. Returns Awaitable in async context."""
        self._check_external_error_set()
        self._tx_state._check_invalid_transition(QueryTxStateEnum.ROLLBACKED)

        return self._driver(
            _create_rollback_transaction_request(self.session, self._tx_state),
            _apis.QueryService.Stub,
            _apis.QueryService.RollbackTransaction,
            wrap_tx_rollback_response,
            settings,
            (self.session, self._tx_state, self),
            preferred_endpoint=self.session._endpoint_key,
        )

    # Overloads for _execute_call
    @overload
    def _execute_call(
        self: "BaseQueryTxContext[SyncDriver]",
        query: str,
        parameters: Optional[dict],
        commit_tx: Optional[bool],
        syntax: Optional[base.QuerySyntax],
        exec_mode: Optional[base.QueryExecMode],
        stats_mode: Optional[base.QueryStatsMode],
        schema_inclusion_mode: Optional[base.QuerySchemaInclusionMode],
        result_set_format: Optional[base.QueryResultSetFormat],
        arrow_format_settings: Optional[base.ArrowFormatSettings],
        concurrent_result_sets: Optional[bool],
        settings: Optional[BaseRequestSettings],
        pool_id: Optional[str],
    ) -> Iterable[_apis.ydb_query.ExecuteQueryResponsePart]: ...

    @overload
    def _execute_call(
        self: "BaseQueryTxContext[AsyncDriver]",
        query: str,
        parameters: Optional[dict],
        commit_tx: Optional[bool],
        syntax: Optional[base.QuerySyntax],
        exec_mode: Optional[base.QueryExecMode],
        stats_mode: Optional[base.QueryStatsMode],
        schema_inclusion_mode: Optional[base.QuerySchemaInclusionMode],
        result_set_format: Optional[base.QueryResultSetFormat],
        arrow_format_settings: Optional[base.ArrowFormatSettings],
        concurrent_result_sets: Optional[bool],
        settings: Optional[BaseRequestSettings],
        pool_id: Optional[str],
    ) -> Awaitable[Iterable[_apis.ydb_query.ExecuteQueryResponsePart]]: ...

    def _execute_call(
        self,
        query: str,
        parameters: Optional[dict],
        commit_tx: Optional[bool],
        syntax: Optional[base.QuerySyntax],
        exec_mode: Optional[base.QueryExecMode],
        stats_mode: Optional[base.QueryStatsMode],
        schema_inclusion_mode: Optional[base.QuerySchemaInclusionMode],
        result_set_format: Optional[base.QueryResultSetFormat],
        arrow_format_settings: Optional[base.ArrowFormatSettings],
        concurrent_result_sets: Optional[bool],
        settings: Optional[BaseRequestSettings],
        pool_id: Optional[str],
    ) -> Union[
        Iterable[_apis.ydb_query.ExecuteQueryResponsePart],
        Awaitable[Iterable[_apis.ydb_query.ExecuteQueryResponsePart]],
    ]:
        self._tx_state._check_tx_ready_to_use()
        self._check_external_error_set()

        if self.session.session_id is None:
            raise RuntimeError("Session is not initialized")

        self._last_query_stats = None

        request = base.create_execute_query_request(
            query=query,
            parameters=parameters,
            commit_tx=commit_tx,
            session_id=self.session.session_id,
            tx_id=self._tx_state.tx_id,
            tx_mode=self._tx_state.tx_mode,
            syntax=syntax,
            exec_mode=exec_mode,
            stats_mode=stats_mode,
            schema_inclusion_mode=schema_inclusion_mode,
            result_set_format=result_set_format,
            arrow_format_settings=arrow_format_settings,
            concurrent_result_sets=concurrent_result_sets,
            pool_id=pool_id,
            type_mapping=getattr(self.session._driver_config, "type_mapping", None),
        )

        return self._driver(
            request.to_proto(),
            _apis.QueryService.Stub,
            _apis.QueryService.ExecuteQuery,
            settings=settings,
            preferred_endpoint=self.session._endpoint_key,
        )

    def _query_stream_callbacks(self, commit_tx: Optional[bool]):
        # The transaction owns the stream for draining. A strong reference back
        # would defer RPC cleanup to cyclic GC, possibly under a gRPC lock.
        tx_ref = weakref.ref(self)
        session = self.session
        timestamp_tracker = base.CommitTimestampTracker(session) if commit_tx else None

        def wrap_response(resp):
            result = base.wrap_execute_query_response(
                rpc_state=None,
                response_pb=resp,
                session=session,
                tx=tx_ref(),
                commit_tx=commit_tx,
                settings=session._settings,
            )
            if timestamp_tracker is not None:
                timestamp_tracker.observe(resp)
            return result

        def finish_commit_timestamp():
            tx = tx_ref()
            if tx is not None and timestamp_tracker is not None:
                tx._commit_timestamp = timestamp_tracker.commit_timestamp

        return wrap_response, finish_commit_timestamp if commit_tx else None

    def _move_to_beginned(self, tx_id: str) -> None:
        if self._tx_state._should_skip(QueryTxStateEnum.BEGINED) or not tx_id:
            return
        self._tx_state._change_state(QueryTxStateEnum.BEGINED)
        self._tx_state.tx_id = tx_id

    def _move_to_commited(self) -> None:
        if self._tx_state._should_skip(QueryTxStateEnum.COMMITTED):
            return
        self._tx_state._change_state(QueryTxStateEnum.COMMITTED)


class QueryTxContext(BaseQueryTxContext["SyncDriver"]):
    """Synchronous transaction context."""

    def __init__(self, driver: "SyncDriver", session: "BaseQuerySession", tx_mode: base.BaseQueryTxMode):
        """
        An object that provides a simple transaction context manager that allows statements execution
        in a transaction. You don't have to open transaction explicitly, because context manager encapsulates
        transaction control logic, and opens new transaction if:

        1) By explicit .begin() method;
        2) On execution of a first statement, which is strictly recommended method, because that avoids useless round trip

        This context manager is not thread-safe, so you should not manipulate on it concurrently.

        :param driver: A driver instance
        :param session: A session instance
        :param tx_mode: Transaction mode, which is a one from the following choices:
         1) QuerySerializableReadWrite() which is default mode;
         2) QueryOnlineReadOnly(allow_inconsistent_reads=False);
         3) QuerySnapshotReadOnly();
         4) QuerySnapshotReadWrite();
         5) QueryStaleReadOnly().
        """

        super().__init__(driver, session, tx_mode)
        self._init_callback_handler(base.CallbackHandlerMode.SYNC)

    def __enter__(self) -> "BaseQueryTxContext":
        """
        Enters a context manager and returns a transaction

        :return: A transaction instance
        """
        return self

    def __exit__(self, *args, **kwargs):
        """
        Closes a transaction context manager and rollbacks transaction if
        it is not finished explicitly
        """
        self._ensure_prev_stream_finished()
        if self._tx_state._state == QueryTxStateEnum.BEGINED and self._external_error is None:
            # It's strictly recommended to close transactions directly
            # by using commit_tx=True flag while executing statement or by
            # .commit() or .rollback() methods, but here we trying to do best
            # effort to avoid useless open transactions
            logger.warning("Potentially leaked tx: %s", self._tx_state.tx_id)
            try:
                self.rollback()
            except issues.Error:
                logger.warning("Failed to rollback leaked tx: %s", self._tx_state.tx_id)

    def _ensure_prev_stream_finished(self) -> None:
        if self._prev_stream is not None:
            with self._prev_stream:
                pass
            self._prev_stream = None

    def begin(self, settings: Optional[BaseRequestSettings] = None) -> "QueryTxContext":
        """Explicitly begins a transaction

        :param settings: An additional request settings BaseRequestSettings;

        :return: Transaction object or exception if begin is failed
        """
        with create_ydb_span(
            SpanName.BEGIN_TRANSACTION,
            self._driver_config,
            node_id=self.session.node_id,
            peer=getattr(self.session, "_peer", None),
        ).attach_context():
            self._begin_call(settings)

        return self

    def commit(self, settings: Optional[BaseRequestSettings] = None) -> None:
        """Calls commit on a transaction if it is open otherwise is no-op. If transaction execution
        failed then this method raises PreconditionFailed.

        :param settings: An additional request settings BaseRequestSettings;

        :return: A committed transaction or exception if commit is failed
        """
        self._check_external_error_set()
        if self._tx_state._should_skip(QueryTxStateEnum.COMMITTED):
            return

        if self._tx_state._state == QueryTxStateEnum.NOT_INITIALIZED:
            self._tx_state._change_state(QueryTxStateEnum.COMMITTED)
            return

        self._ensure_prev_stream_finished()

        with create_ydb_span(
            SpanName.COMMIT,
            self._driver_config,
            node_id=self.session.node_id,
            peer=getattr(self.session, "_peer", None),
        ).attach_context():
            try:
                self._execute_callbacks_sync(base.TxEvent.BEFORE_COMMIT)
                self._commit_call(settings)
                self._execute_callbacks_sync(base.TxEvent.AFTER_COMMIT, exc=None)
            except BaseException as e:  # TODO: probably should be less wide
                self._execute_callbacks_sync(base.TxEvent.AFTER_COMMIT, exc=e)
                raise e

    def rollback(self, settings: Optional[BaseRequestSettings] = None) -> None:
        """Calls rollback on a transaction if it is open otherwise is no-op. If transaction execution
        failed then this method raises PreconditionFailed.

        :param settings: An additional request settings BaseRequestSettings;

        :return: A committed transaction or exception if commit is failed
        """
        self._check_external_error_set()
        if self._tx_state._should_skip(QueryTxStateEnum.ROLLBACKED):
            return

        if self._tx_state._state == QueryTxStateEnum.NOT_INITIALIZED:
            self._tx_state._change_state(QueryTxStateEnum.ROLLBACKED)
            return

        self._ensure_prev_stream_finished()

        with create_ydb_span(
            SpanName.ROLLBACK,
            self._driver_config,
            node_id=self.session.node_id,
            peer=getattr(self.session, "_peer", None),
        ).attach_context():
            try:
                self._execute_callbacks_sync(base.TxEvent.BEFORE_ROLLBACK)
                self._rollback_call(settings)
                self._execute_callbacks_sync(base.TxEvent.AFTER_ROLLBACK, exc=None)
            except BaseException as e:  # TODO: probably should be less wide
                self._execute_callbacks_sync(base.TxEvent.AFTER_ROLLBACK, exc=e)
                raise e

    def execute(
        self,
        query: str,
        parameters: Optional[dict] = None,
        commit_tx: Optional[bool] = False,
        syntax: Optional[base.QuerySyntax] = None,
        exec_mode: Optional[base.QueryExecMode] = None,
        concurrent_result_sets: Optional[bool] = False,
        settings: Optional[BaseRequestSettings] = None,
        *,
        stats_mode: Optional[base.QueryStatsMode] = None,
        schema_inclusion_mode: Optional[base.QuerySchemaInclusionMode] = None,
        result_set_format: Optional[base.QueryResultSetFormat] = None,
        arrow_format_settings: Optional[base.ArrowFormatSettings] = None,
        pool_id: Optional[str] = None,
    ) -> base.SyncResponseContextIterator:
        """Sends a query to Query Service

        :param query: (YQL or SQL text) to be executed.
        :param parameters: dict with parameters and YDB types;
        :param commit_tx: A special flag that allows transaction commit.
        :param syntax: Syntax of the query, which is a one from the following choices:
         1) QuerySyntax.YQL_V1, which is default;
         2) QuerySyntax.PG.
        :param exec_mode: Exec mode of the query, which is a one from the following choices:
         1) QueryExecMode.EXECUTE, which is default;
         2) QueryExecMode.EXPLAIN;
         3) QueryExecMode.VALIDATE;
         4) QueryExecMode.PARSE.
        :param concurrent_result_sets: A flag to allow YDB mix parts of different result sets. Default is False;
        :param settings: An additional request settings BaseRequestSettings;
        :param stats_mode: Mode of query statistics to gather, which is a one from the following choices:
         1) QueryStatsMode:NONE, which is default;
         2) QueryStatsMode.BASIC;
         3) QueryStatsMode.FULL;
         4) QueryStatsMode.PROFILE;
        :param schema_inclusion_mode: Schema inclusion mode for result sets:
         1) QuerySchemaInclusionMode.ALWAYS, which is default;
         2) QuerySchemaInclusionMode.FIRST_ONLY.
        :param result_set_format: Format of the result sets:
         1) QueryResultSetFormat.VALUE, which is default;
         2) QueryResultSetFormat.ARROW.
        :param arrow_format_settings: Settings for Arrow format when result_set_format is ARROW.
        :param pool_id: Optional resource pool ID for routing the query to a specific compute pool.

        :return: Iterator with result sets
        """
        self._ensure_prev_stream_finished()

        span = create_ydb_span(
            SpanName.EXECUTE_QUERY,
            self._driver_config,
            node_id=self.session.node_id,
            peer=getattr(self.session, "_peer", None),
        )

        with span.attach_context(end_on_exit=False):
            stream_it = self._execute_call(
                query=query,
                commit_tx=commit_tx,
                syntax=syntax,
                exec_mode=exec_mode,
                stats_mode=stats_mode,
                schema_inclusion_mode=schema_inclusion_mode,
                result_set_format=result_set_format,
                arrow_format_settings=arrow_format_settings,
                parameters=parameters,
                concurrent_result_sets=concurrent_result_sets,
                settings=settings,
                pool_id=pool_id,
            )
        wrap_response, on_complete = self._query_stream_callbacks(commit_tx)
        self._prev_stream = base.SyncResponseContextIterator(
            stream_it,
            wrap_response,
            on_error=self.session._on_execute_stream_error,
            on_finish=span_finish_callback(span),
            on_complete=on_complete,
        )
        return self._prev_stream
