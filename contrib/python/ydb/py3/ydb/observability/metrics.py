"""Vendor-neutral client metrics interface, Noop backend and SDK helpers.

The SDK records metrics only after :func:`ydb.observability.enable_metrics` installs a
concrete :class:`MetricsProvider` (OpenTelemetry in :mod:`ydb.opentelemetry`, or any
custom one). Until then operations, query sessions, pools and unnamed topic clients
share no-op instrumentation without metric allocations, timers, locks or state
tracking. Explicitly named topic Readers and Writers retain a lightweight identity;
Writers can also follow later provider changes without instrumenting the disabled hot
path. Metrics stay independent from tracing, and the SDK never depends on
``opentelemetry`` being importable. Enable metrics before creating query sessions,
pools or topic Readers whose lifecycle should be instrumented.

A provider handles three instrument kinds:

* ``record(name, value, attributes)`` — a value distribution (histogram);
* ``add(name, value, attributes)`` — an additive counter (may go negative, i.e. up/down);
* ``observe_gauge(name, callback)`` — an asynchronous gauge: the SDK owns the accumulated
  state (e.g. open sessions per pool) and the provider reads it via ``callback`` at
  collection time. This keeps the pool bookkeeping vendor-neutral and out of the backend.
"""

import time
import logging
import threading
import itertools
import functools
import inspect
import weakref
from collections import deque
from typing import TYPE_CHECKING, Any, Callable, Deque, Dict, Iterable, List, Optional, Protocol, Tuple, TypeVar, cast

from ydb import issues
from ydb.observability._endpoint import split_endpoint

if TYPE_CHECKING:
    from ydb._topic_writer.topic_writer_asyncio import WriterBuffer


CLIENT_OPERATION_DURATION = "ydb.client.operation.duration"
CLIENT_OPERATION_FAILED = "ydb.client.operation.failed"
QUERY_SESSION_COUNT = "ydb.query.session.count"
QUERY_SESSION_CLOSED = "ydb.query.session.closed"
QUERY_SESSION_CREATE_TIME = "ydb.query.session.create_time"
QUERY_SESSION_PENDING_REQUESTS = "ydb.query.session.pending_requests"
QUERY_SESSION_TIMEOUTS = "ydb.query.session.timeouts"
QUERY_SESSION_MAX = "ydb.query.session.max"
QUERY_SESSION_MIN = "ydb.query.session.min"
RETRY_ATTEMPTS = "ydb.client.retry.attempts"
RETRY_DURATION = "ydb.client.retry.duration"
TOPIC_READER_RECEIVED_MESSAGES = "ydb.topic.reader.received.messages"
TOPIC_READER_RECEIVED_BYTES = "ydb.topic.reader.received.bytes"
TOPIC_READER_DELIVERED_MESSAGES = "ydb.topic.reader.delivered.messages"
TOPIC_READER_COMMIT_QUEUED = "ydb.topic.reader.commit.queued"
TOPIC_READER_COMMIT_ACKNOWLEDGED = "ydb.topic.reader.commit.acknowledged"
TOPIC_READER_COMMIT_OFFSET_LAG_MAX = "ydb.topic.reader.commit_offset.lag.max"
TOPIC_READER_SESSION_ERRORS = "ydb.topic.reader.session.errors"
TOPIC_READER_COMPRESSION_DURATION = "ydb.topic.reader.compression.duration"
TOPIC_READER_MESSAGE_PROCESSING_DURATION = "ydb.topic.reader.message.processing.duration"
TOPIC_READER_CREDIT_BALANCE_BYTES = "ydb.topic.reader.credit_balance_bytes"
TOPIC_READER_LOCAL_BUFFER_MESSAGES = "ydb.topic.reader.local_buffer.messages"
TOPIC_READER_LOCAL_BUFFER_MESSAGE_AGE_MAX = "ydb.topic.reader.local_buffer.message_age.max"
TOPIC_READER_PARTITION_SESSION_COUNT = "ydb.topic.reader.partition_session.count"
TOPIC_WRITER_SENDING_MESSAGES = "ydb.topic.writer.sending.messages"
TOPIC_WRITER_SENDING_BYTES = "ydb.topic.writer.sending.bytes"
TOPIC_WRITER_WRITTEN_MESSAGES = "ydb.topic.writer.written.messages"
TOPIC_WRITER_SESSION_ERRORS = "ydb.topic.writer.session.errors"
TOPIC_WRITER_BUFFER_USED_BYTES = "ydb.topic.writer.buffer.used.bytes"
TOPIC_WRITER_BUFFER_LIMIT_BYTES = "ydb.topic.writer.buffer.limit.bytes"
TOPIC_WRITER_BUFFER_WAIT_DURATION = "ydb.topic.writer.buffer.wait.duration"
TOPIC_WRITER_MESSAGE_PROCESSING_DURATION = "ydb.topic.writer.message.processing.duration"
TOPIC_WRITER_COMPRESSION_DURATION = "ydb.topic.writer.compression.duration"
TOPIC_WRITER_MESSAGE_ACK_DURATION = "ydb.topic.writer.message.ack.duration"
TOPIC_WRITER_SENDING_OLDEST_AGE = "ydb.topic.writer.sending.oldest_age"

METRICS_SDK_BUILD_INFO = "ydb-sdk-metrics/0.25.0"

DURATION_BUCKETS_SECONDS = (
    0.001,
    0.005,
    0.01,
    0.05,
    0.1,
    0.5,
    1,
    5,
    10,
)
RETRY_DURATION_BUCKETS_SECONDS = (
    0.001,
    0.005,
    0.01,
    0.05,
    0.1,
    0.5,
    1,
    2,
    5,
    10,
    30,
)
ATTEMPT_BUCKETS = (1, 2, 3, 4, 5, 7, 10, 20)
_UNKNOWN_POOL = "unknown"
CallableT = TypeVar("CallableT", bound=Callable[..., Any])
_pool_name_counter = itertools.count(1)
_pool_metrics_counter = itertools.count(1)
_OPERATION_ATTR_KEYS = frozenset(
    {
        "database",
        "endpoint",
        "operation.name",
    }
)
_CLIENT_OPERATION_NAMES = frozenset(
    {
        "ExecuteQuery",
        "Commit",
        "Rollback",
        "CreateSession",
        "BeginTransaction",
    }
)
_CLIENT_OPERATION_NAME_BY_INPUT = {
    "ydb.ExecuteQuery": "ExecuteQuery",
    "ExecuteQuery": "ExecuteQuery",
    "ydb.Commit": "Commit",
    "Commit": "Commit",
    "ydb.Rollback": "Rollback",
    "Rollback": "Rollback",
    "ydb.CreateSession": "CreateSession",
    "CreateSession": "CreateSession",
    "ydb.BeginTransaction": "BeginTransaction",
    "BeginTransaction": "BeginTransaction",
}

# A gauge callback returns the current ``(value, attributes)`` observations.
GaugeCallback = Callable[[], Iterable[Tuple[float, Dict[str, Any]]]]


class MetricsProvider(Protocol):
    """Pluggable metrics backend.

    Implement this to wire the SDK into any metrics system. Three methods cover the
    three instrument kinds the SDK uses; see the module docstring for the semantics.
    """

    def record(self, name: str, value: float, attributes: Optional[Dict[str, Any]] = None) -> None: ...

    def add(self, name: str, value: int, attributes: Optional[Dict[str, Any]] = None) -> None: ...

    def observe_gauge(self, name: str, callback: GaugeCallback) -> None:
        """Register an asynchronous gauge whose current values *callback* returns."""
        ...


class NoopMetricsProvider:
    """Default backend used while metrics are disabled — drops everything."""

    def record(self, name, value, attributes=None):
        pass

    def add(self, name, value, attributes=None):
        pass

    def observe_gauge(self, name, callback):
        pass


_NOOP_PROVIDER = NoopMetricsProvider()
_provider: MetricsProvider = _NOOP_PROVIDER
_provider_generation = 0
_writer_metrics_generation = 0
_provider_lock = threading.Lock()
# Garbage collection during registration can finalize another name on the same thread.
_topic_client_name_lock = threading.RLock()
_active_topic_reader_names: set[str] = set()
_active_topic_writer_names: set[str] = set()
_MetricProviderContext = Tuple[MetricsProvider, int]
_TimedMetricStart = Tuple[MetricsProvider, int, float]
_writer_metrics_state: _MetricProviderContext = (_NOOP_PROVIDER, _writer_metrics_generation)

# Trackers created while metrics are active live independently from the current
# provider. This lets a replacement provider observe their current state and prevents
# a disable/re-enable cycle from manufacturing negative counts. Explicitly named topic
# clients also reserve their names while metrics are disabled. Writers keep dynamic
# trackers so their hot path can follow later provider changes; Readers keep lightweight
# per-instance no-op trackers, and other disabled objects use shared no-op trackers.
_gauge_lock = threading.Lock()
_session_count_state: Dict[Tuple, int] = {}
_session_max_state: Dict[Tuple, int] = {}
_live_session_metrics: "weakref.WeakSet[SessionMetrics]" = weakref.WeakSet()
_live_pool_metrics: "weakref.WeakSet[QuerySessionPoolMetrics]" = weakref.WeakSet()
_live_topic_reader_metrics: "weakref.WeakSet[TopicReaderMetrics]" = weakref.WeakSet()
_live_topic_writer_metrics: "weakref.WeakSet[TopicWriterMetrics]" = weakref.WeakSet()


class _TopicClientNameRegistration:
    __slots__ = ("_active_names", "_name", "_closed")

    def __init__(self, active_names: set[str], name: str, argument_name: str, active_clients: str) -> None:
        self._active_names = active_names
        self._name = name
        self._closed = True
        with _topic_client_name_lock:
            if name in active_names:
                raise ValueError("%s must be unique among active %s" % (argument_name, active_clients))
            active_names.add(name)
            self._closed = False

    def close(self) -> None:
        with _topic_client_name_lock:
            if self._closed:
                return
            self._closed = True
            self._active_names.discard(self._name)

    def __del__(self) -> None:
        try:
            self.close()
        except BaseException:
            pass


def _register_topic_reader_name(reader_name: str) -> _TopicClientNameRegistration:
    return _TopicClientNameRegistration(_active_topic_reader_names, reader_name, "reader_name", "topic readers")


def _register_topic_writer_name(writer_name: str) -> _TopicClientNameRegistration:
    return _TopicClientNameRegistration(_active_topic_writer_names, writer_name, "writer_name", "topic writers")


def is_metrics_enabled() -> bool:
    return _provider is not _NOOP_PROVIDER


def _capture_timed_metric_start() -> Optional[_TimedMetricStart]:
    provider, generation = _writer_metrics_state
    if provider is _NOOP_PROVIDER:
        return None
    return provider, generation, time.monotonic()


def _observe_session_count() -> List[Tuple[float, Dict[str, Any]]]:
    with _gauge_lock:
        values = dict(_session_count_state)
        for session_metrics in _live_session_metrics:
            attrs = _pool_attrs(session_metrics.pool_name)
            attrs["ydb.query.session.state"] = session_metrics.state
            key = tuple(sorted(attrs.items()))
            values[key] = values.get(key, 0) + 1
        return [(value, dict(attrs)) for attrs, value in values.items()]


def _observe_session_max() -> List[Tuple[float, Dict[str, Any]]]:
    with _gauge_lock:
        # Preserve the current last-created-wins behavior for duplicate pool names.
        pools_by_key: Dict[Tuple, Tuple[int, int]] = {}
        for pool_metrics in _live_pool_metrics:
            key = tuple(sorted(_pool_attrs(pool_metrics._pool_name).items()))
            current = (pool_metrics._registration_id, pool_metrics._size)
            pools_by_key[key] = max(pools_by_key.get(key, (0, 0)), current)

        values = {key: value for key, (_, value) in pools_by_key.items()}
        values.update(_session_max_state)
        return [(value, dict(attrs)) for attrs, value in values.items()]


def _observe_session_min() -> List[Tuple[float, Dict[str, Any]]]:
    # The SDK never configures a pool minimum, so this is always 0 for every known pool.
    return [(0, attrs) for _, attrs in _observe_session_max()]


def _observe_topic_reader_local_buffer_messages() -> List[Tuple[float, Dict[str, Any]]]:
    with _gauge_lock:
        return [
            (reader_metrics._local_buffer_messages, dict(reader_metrics._base_attributes))
            for reader_metrics in _live_topic_reader_metrics
        ]


def _observe_topic_reader_credit_balance_bytes() -> List[Tuple[float, Dict[str, Any]]]:
    with _gauge_lock:
        return [
            (reader_metrics._credit_balance_bytes, dict(reader_metrics._base_attributes))
            for reader_metrics in _live_topic_reader_metrics
        ]


def _observe_topic_reader_local_buffer_message_age_max() -> List[Tuple[float, Dict[str, Any]]]:
    now = time.monotonic()
    with _gauge_lock:
        values: List[Tuple[float, Dict[str, Any]]] = []
        for reader_metrics in _live_topic_reader_metrics:
            oldest_received_at = min(
                (cohorts[0][0] for cohorts in reader_metrics._local_buffer_received_at.values() if cohorts),
                default=None,
            )
            age = 0.0 if oldest_received_at is None else max(0.0, now - oldest_received_at)
            values.append((age, dict(reader_metrics._base_attributes)))
        return values


def _observe_topic_reader_partition_session_count() -> List[Tuple[float, Dict[str, Any]]]:
    with _gauge_lock:
        values: List[Tuple[float, Dict[str, Any]]] = []
        for reader_metrics in _live_topic_reader_metrics:
            for topic, count in reader_metrics._partition_session_counts.items():
                attributes = dict(reader_metrics._base_attributes)
                attributes["topic"] = topic
                values.append((count, attributes))
        return values


def _observe_topic_reader_commit_offset_lag_max() -> List[Tuple[float, Dict[str, Any]]]:
    with _gauge_lock:
        values: List[Tuple[float, Dict[str, Any]]] = []
        for reader_metrics in _live_topic_reader_metrics:
            topic_lags: Dict[str, int] = {}
            for topic, requested_offset, acknowledged_offset in reader_metrics._commit_offsets.values():
                topic_lags[topic] = max(topic_lags.get(topic, 0), requested_offset - acknowledged_offset)
            for topic, lag in topic_lags.items():
                attributes = dict(reader_metrics._base_attributes)
                attributes["topic"] = topic
                values.append((max(0, lag), attributes))
        return values


def _observe_topic_writer_buffer_used_bytes() -> List[Tuple[float, Dict[str, Any]]]:
    with _gauge_lock:
        return [
            (
                writer_metrics._buffer.bytes if writer_metrics._buffer is not None else 0,
                dict(writer_metrics._base_attributes),
            )
            for writer_metrics in _live_topic_writer_metrics
        ]


def _observe_topic_writer_buffer_limit_bytes() -> List[Tuple[float, Dict[str, Any]]]:
    with _gauge_lock:
        return [
            (writer_metrics._buffer.max_bytes, dict(writer_metrics._base_attributes))
            for writer_metrics in _live_topic_writer_metrics
            if writer_metrics._buffer is not None and writer_metrics._buffer.max_bytes is not None
        ]


def _observe_topic_writer_sending_oldest_age() -> List[Tuple[float, Dict[str, Any]]]:
    with _gauge_lock:
        now: Optional[float] = None
        values: List[Tuple[float, Dict[str, Any]]] = []
        for writer_metrics in _live_topic_writer_metrics:
            if writer_metrics._pending_messages_accepted_at:
                if now is None:
                    now = time.monotonic()
                age = max(0.0, now - writer_metrics._pending_messages_accepted_at[0][0])
            else:
                age = 0.0
            values.append((age, dict(writer_metrics._base_attributes)))
        return values


_OBSERVABLE_GAUGES = (
    (QUERY_SESSION_COUNT, _observe_session_count),
    (QUERY_SESSION_MAX, _observe_session_max),
    (QUERY_SESSION_MIN, _observe_session_min),
    (TOPIC_READER_CREDIT_BALANCE_BYTES, _observe_topic_reader_credit_balance_bytes),
    (TOPIC_READER_COMMIT_OFFSET_LAG_MAX, _observe_topic_reader_commit_offset_lag_max),
    (TOPIC_READER_LOCAL_BUFFER_MESSAGES, _observe_topic_reader_local_buffer_messages),
    (TOPIC_READER_LOCAL_BUFFER_MESSAGE_AGE_MAX, _observe_topic_reader_local_buffer_message_age_max),
    (TOPIC_READER_PARTITION_SESSION_COUNT, _observe_topic_reader_partition_session_count),
    (TOPIC_WRITER_BUFFER_USED_BYTES, _observe_topic_writer_buffer_used_bytes),
    (TOPIC_WRITER_BUFFER_LIMIT_BYTES, _observe_topic_writer_buffer_limit_bytes),
    (TOPIC_WRITER_SENDING_OLDEST_AGE, _observe_topic_writer_sending_oldest_age),
)

_TRANSPORT_STATUS_CODES = frozenset(
    {
        issues.StatusCode.CONNECTION_LOST,
        issues.StatusCode.CONNECTION_FAILURE,
        issues.StatusCode.DEADLINE_EXCEEDED,
        issues.StatusCode.CLIENT_INTERNAL_ERROR,
        issues.StatusCode.UNIMPLEMENTED,
    }
)


def _guard_gauge_callback(provider: MetricsProvider, generation: int, callback: GaugeCallback) -> GaugeCallback:
    def guarded_callback():
        if _provider is not provider or _provider_generation != generation:
            return ()
        observations = callback()
        if _provider is not provider or _provider_generation != generation:
            return ()
        return observations

    return guarded_callback


def _set_metrics_provider(provider: Optional[MetricsProvider]) -> None:
    global _provider, _provider_generation, _writer_metrics_state

    new_provider = provider if provider is not None else _NOOP_PROVIDER
    with _provider_lock:
        generation = _provider_generation + 1
        if new_provider is not _NOOP_PROVIDER:
            for name, callback in _OBSERVABLE_GAUGES:
                new_provider.observe_gauge(name, _guard_gauge_callback(new_provider, generation, callback))
        _provider = new_provider
        _provider_generation = generation
        _writer_metrics_state = (new_provider, _writer_metrics_generation)


def _reset_metrics_provider() -> None:
    global _provider, _provider_generation, _writer_metrics_generation, _writer_metrics_state

    with _provider_lock:
        _provider = _NOOP_PROVIDER
        _provider_generation += 1
        _writer_metrics_generation += 1
        _writer_metrics_state = (_NOOP_PROVIDER, _writer_metrics_generation)

        # The dictionaries support the low-level record_* helpers. Live pool and session
        # state is intentionally retained by the weak tracker registries.
        with _gauge_lock:
            _session_count_state.clear()
            _session_max_state.clear()
            for writer_metrics in _live_topic_writer_metrics:
                writer_metrics._pending_messages_accepted_at.clear()


def _get_metrics_provider() -> MetricsProvider:
    return _provider


def is_metrics_operation_name(name: str) -> bool:
    return _operation_name(name) in _CLIENT_OPERATION_NAMES


def next_query_session_pool_name() -> str:
    """Return a process-unique default query session pool name for metric labels."""
    return "query-session-pool-%d" % next(_pool_name_counter)


def query_session_pool_name(
    name: Optional[str],
    endpoint: Optional[str] = None,
    database: Optional[str] = None,
) -> str:
    """Return a stable label for the ``ydb.query.session.pool.name`` metric attribute.

    If the user passed an explicit ``name`` to ``QuerySessionPool``, it wins. Otherwise
    the SDK builds a YDB connection string in the canonical ``<endpoint><database>``
    form (e.g. ``grpc://localhost:2136/local``) so that the pool is identifiable in
    dashboards without leaking driver-internal counters. When neither piece of the
    connection string is available, a process-unique counter name is used as a last
    resort.
    """
    if name:
        return name
    endpoint_part = endpoint or ""
    database_part = database or ""
    if database_part and not database_part.startswith("/"):
        database_part = "/" + database_part
    connection_string = endpoint_part + database_part
    if connection_string:
        return connection_string
    return next_query_session_pool_name()


def _metrics_build_info_tokens() -> List[str]:
    """Metrics' contribution to the ``x-ydb-sdk-build-info`` header.

    Returns ``["ydb-sdk-metrics/0.25.0"]`` once a metrics backend is installed,
    otherwise an empty list. Aggregated with other features by
    :func:`ydb.observability.sdk_build_info_tokens`.
    """
    return [METRICS_SDK_BUILD_INFO] if is_metrics_enabled() else []


def _pool_attrs(pool_name: Optional[str]) -> Dict[str, Any]:
    return {"ydb.query.session.pool.name": pool_name or _UNKNOWN_POOL}


def _build_ydb_metrics_attrs(driver_config) -> Dict[str, Any]:
    host, port = split_endpoint(getattr(driver_config, "endpoint", None))
    endpoint = "%s:%d" % (host, port) if port else host
    return {
        "database": getattr(driver_config, "database", None) or "",
        "endpoint": endpoint,
    }


def _operation_name(operation_name: str) -> str:
    return _CLIENT_OPERATION_NAME_BY_INPUT.get(operation_name, operation_name)


def _operation_attrs(operation_name: str, attributes: Dict[str, Any]) -> Dict[str, Any]:
    name = _operation_name(operation_name)
    return {
        "database": attributes.get("database", ""),
        "endpoint": attributes.get("endpoint", ""),
        "operation.name": name,
    }


def _response_status_code(exception: BaseException) -> str:
    status = getattr(exception, "status", None)
    if status is not None:
        return getattr(status, "name", str(status))
    return type(exception).__qualname__


def _session_status_code(exception: BaseException) -> str:
    status = getattr(exception, "status", None)
    if status is not None:
        return getattr(status, "name", str(status))
    return "unknown"


def _error_type(exception: BaseException, session_closed: bool = False) -> str:
    if session_closed:
        return "session_closed"
    status = getattr(exception, "status", None)
    if status in _TRANSPORT_STATUS_CODES or isinstance(exception, issues.ConnectionError):
        return "transport_error"
    if isinstance(exception, issues.Error):
        return "ydb_error"
    return "transport_error"


def _session_error_attributes(
    base_attributes: Dict[str, Any], error: BaseException, is_retriable: bool, session_closed: bool = False
) -> Dict[str, Any]:
    attributes = dict(base_attributes)
    attributes.update(
        {
            "retry_decision": "retry" if is_retriable else "stop",
            "status_code": _session_status_code(error),
            "error.type": _error_type(error, session_closed),
        }
    )
    return attributes


class MetricsOperation:
    """Metric lifecycle object for one user-visible YDB client operation.

    ``MetricsOperation`` mirrors the small span-like interface used by tracing
    so both can be composed by ``create_ydb_span``. It records operation
    duration once, records a failed-operation counter when an exception is
    attached, and accepts only stable operation labels.
    """

    def __init__(
        self,
        name: str,
        attributes: Optional[Dict[str, Any]] = None,
        provider: Optional[MetricsProvider] = None,
    ) -> None:
        self._name = name
        self._attributes = _operation_attrs(name, attributes or {})
        self._provider = provider if provider is not None else _provider
        self._start_time = time.monotonic()
        self._exception: Optional[BaseException] = None
        self._ended = False
        self._end_lock = threading.Lock()

    def set_error(self, exception: BaseException) -> None:
        """Remember the operation exception for the failed-operation metric."""
        self._exception = exception

    def set_attribute(self, key: str, value: Any) -> None:
        """Set a metric label only when it is part of the operation metric contract."""
        if key in _OPERATION_ATTR_KEYS:
            self._attributes[key] = value

    def attach_context(self, end_on_exit=True) -> "_MetricsOperationContext":
        return _MetricsOperationContext(self, end_on_exit)

    def end(self) -> None:
        with self._end_lock:
            if self._ended:
                return
            self._ended = True

        duration = time.monotonic() - self._start_time
        self._provider.record(CLIENT_OPERATION_DURATION, duration, self._attributes)

        if self._exception is not None:
            attrs = dict(self._attributes)
            attrs["status_code"] = _response_status_code(self._exception)
            self._provider.add(CLIENT_OPERATION_FAILED, 1, attrs)

    def __enter__(self) -> "MetricsOperation":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_val is not None:
            self.set_error(exc_val)
        self.end()
        return False


class _NoopMetricsOperation:
    __slots__ = ()

    def set_error(self, exception: BaseException) -> None:
        pass

    def set_attribute(self, key: str, value: Any) -> None:
        pass

    def attach_context(self, end_on_exit=True) -> "_NoopMetricsOperationContext":
        return _NOOP_METRICS_OPERATION_CONTEXT

    def end(self) -> None:
        pass

    def __enter__(self) -> "_NoopMetricsOperation":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        return False


class _NoopMetricsOperationContext:
    def __init__(self, operation: _NoopMetricsOperation) -> None:
        self._operation = operation

    def __enter__(self) -> _NoopMetricsOperation:
        return self._operation

    def __exit__(self, exc_type, exc_val, exc_tb):
        return False


class _MetricsOperationContext:
    """Context manager that optionally leaves ``end()`` to a streaming result iterator."""

    def __init__(self, operation: MetricsOperation, end_on_exit: bool) -> None:
        self._operation = operation
        self._end_on_exit = end_on_exit

    def __enter__(self) -> MetricsOperation:
        return self._operation

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_val is not None:
            self._operation.set_error(exc_val)
            self._operation.end()
        elif self._end_on_exit:
            self._operation.end()
        return False


_NOOP_METRICS_OPERATION = _NoopMetricsOperation()
_NOOP_METRICS_OPERATION_CONTEXT = _NoopMetricsOperationContext(_NOOP_METRICS_OPERATION)


def create_metrics_operation(name: str, attributes: Optional[Dict[str, Any]] = None):
    provider = _provider
    if provider is _NOOP_PROVIDER or _operation_name(name) not in _CLIENT_OPERATION_NAMES:
        return _NOOP_METRICS_OPERATION
    return MetricsOperation(name, attributes, provider)


def record_query_session_count(delta: int, pool_name: Optional[str] = None, state: str = "used") -> None:
    if not is_metrics_enabled():
        return
    attrs = _pool_attrs(pool_name)
    attrs["ydb.query.session.state"] = state
    key = tuple(sorted(attrs.items()))
    with _gauge_lock:
        _session_count_state[key] = _session_count_state.get(key, 0) + delta


def record_query_session_create_time(duration: float, pool_name: Optional[str]) -> None:
    if not is_metrics_enabled():
        return
    _provider.record(QUERY_SESSION_CREATE_TIME, duration, _pool_attrs(pool_name))


def record_query_session_pending_requests(delta: int, pool_name: Optional[str]) -> None:
    if not is_metrics_enabled():
        return
    _provider.add(QUERY_SESSION_PENDING_REQUESTS, delta, _pool_attrs(pool_name))


def record_query_session_timeout(pool_name: Optional[str]) -> None:
    if not is_metrics_enabled():
        return
    _provider.add(QUERY_SESSION_TIMEOUTS, 1, _pool_attrs(pool_name))


def record_query_session_max(value: int, pool_name: Optional[str]) -> None:
    if not is_metrics_enabled():
        return
    key = tuple(sorted(_pool_attrs(pool_name).items()))
    with _gauge_lock:
        _session_max_state[key] = value


def remove_query_session_pool_metrics(pool_name: Optional[str]) -> None:
    if not is_metrics_enabled():
        return
    base = list(_pool_attrs(pool_name).items())
    max_key = tuple(sorted(base))
    idle_key = tuple(sorted(base + [("ydb.query.session.state", "idle")]))
    used_key = tuple(sorted(base + [("ydb.query.session.state", "used")]))
    with _gauge_lock:
        _session_count_state.pop(idle_key, None)
        _session_count_state.pop(used_key, None)
        _session_max_state.pop(max_key, None)


def record_retry_metrics(duration: float, attempts: int) -> None:
    if not is_metrics_enabled():
        return
    _provider.record(RETRY_DURATION, duration)
    _provider.record(RETRY_ATTEMPTS, attempts)


class _NoopContext:
    __slots__ = ()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        return False


_NOOP_CM = _NoopContext()


def _emit_topic_metric(emit: Callable[..., None], name: str, value: float, attributes: Dict[str, Any]) -> None:
    try:
        emit(name, value, attributes)
    except Exception:
        logging.getLogger(__name__).debug("Failed to export topic metric %s", name, exc_info=True)


class TopicWriterMetrics:
    """Metric context shared by every stream of one logical topic writer."""

    __slots__ = (
        "_base_attributes",
        "_buffer",
        "_closed",
        "_name_registration",
        "_pending_messages_accepted_at",
        "__weakref__",
    )

    def __init__(
        self,
        driver,
        topic: str,
        writer_name: str,
        buffer: Optional["WriterBuffer"] = None,
    ) -> None:
        name_registration = _register_topic_writer_name(writer_name)
        try:
            driver_config = getattr(driver, "_driver_config", None)
            self._base_attributes = _build_ydb_metrics_attrs(driver_config)
            self._base_attributes.update(
                {
                    "topic": topic,
                    "writer.name": writer_name,
                }
            )
            self._buffer = buffer
            self._pending_messages_accepted_at: Deque[Tuple[float, int]] = deque()
            self._closed = False
            with _gauge_lock:
                _live_topic_writer_metrics.add(self)
        except BaseException:
            name_registration.close()
            raise
        self._name_registration = name_registration

    @property
    def is_instrumented(self) -> bool:
        return _writer_metrics_state[0] is not _NOOP_PROVIDER

    def record_sending_messages(self, message_count: int) -> None:
        provider = _provider
        if provider is not _NOOP_PROVIDER and message_count > 0:
            _emit_topic_metric(provider.add, TOPIC_WRITER_SENDING_MESSAGES, message_count, dict(self._base_attributes))

    def record_sending_bytes(self, bytes_size: int) -> None:
        provider = _provider
        if provider is not _NOOP_PROVIDER and bytes_size > 0:
            _emit_topic_metric(provider.add, TOPIC_WRITER_SENDING_BYTES, bytes_size, dict(self._base_attributes))

    def record_written_messages(self, message_count: int) -> None:
        provider = _provider
        if provider is not _NOOP_PROVIDER and message_count > 0:
            _emit_topic_metric(provider.add, TOPIC_WRITER_WRITTEN_MESSAGES, message_count, dict(self._base_attributes))

    def record_session_error(self, error: BaseException, is_retriable: bool, *, session_closed: bool = False) -> None:
        provider = _provider
        if provider is not _NOOP_PROVIDER:
            _emit_topic_metric(
                provider.add,
                TOPIC_WRITER_SESSION_ERRORS,
                1,
                _session_error_attributes(self._base_attributes, error, is_retriable, session_closed),
            )

    def capture_buffer_wait_started_at(self) -> Optional[_TimedMetricStart]:
        return _capture_timed_metric_start()

    def record_buffer_wait_duration(self, started_at: Optional[_TimedMetricStart]) -> None:
        if started_at is not None:
            provider, generation, timestamp = started_at
            if generation != _writer_metrics_state[1]:
                return
            _emit_topic_metric(
                provider.record,
                TOPIC_WRITER_BUFFER_WAIT_DURATION,
                max(0.0, time.monotonic() - timestamp),
                dict(self._base_attributes),
            )

    def capture_message_accepted_at(self) -> Optional[_TimedMetricStart]:
        return _capture_timed_metric_start()

    def add_pending_messages(self, accepted_at: Optional[_TimedMetricStart], message_count: int) -> None:
        if accepted_at is None or message_count <= 0:
            return
        _, generation, timestamp = accepted_at
        with _gauge_lock:
            if self._closed or generation != _writer_metrics_state[1]:
                return
            if self._pending_messages_accepted_at and self._pending_messages_accepted_at[-1][0] == timestamp:
                cohort_accepted_at, cohort_count = self._pending_messages_accepted_at.pop()
                self._pending_messages_accepted_at.append((cohort_accepted_at, cohort_count + message_count))
            else:
                self._pending_messages_accepted_at.append((timestamp, message_count))

    def complete_pending_message(self, accepted_at: Optional[_TimedMetricStart]) -> None:
        if accepted_at is None:
            return
        _, generation, _ = accepted_at
        with _gauge_lock:
            if generation != _writer_metrics_state[1] or not self._pending_messages_accepted_at:
                return
            cohort_accepted_at, message_count = self._pending_messages_accepted_at.popleft()
            if message_count > 1:
                self._pending_messages_accepted_at.appendleft((cohort_accepted_at, message_count - 1))

    def clear_pending_messages(self) -> None:
        with _gauge_lock:
            self._pending_messages_accepted_at.clear()

    def capture_message_first_sent_at(self) -> Optional[_TimedMetricStart]:
        return _capture_timed_metric_start()

    def record_message_ack_duration(self, first_sent_at: Optional[_TimedMetricStart]) -> None:
        if first_sent_at is not None:
            provider, generation, timestamp = first_sent_at
            if generation != _writer_metrics_state[1]:
                return
            _emit_topic_metric(
                provider.record,
                TOPIC_WRITER_MESSAGE_ACK_DURATION,
                max(0.0, time.monotonic() - timestamp),
                dict(self._base_attributes),
            )

    def capture_compression_started_at(self) -> Optional[_TimedMetricStart]:
        return _capture_timed_metric_start()

    def capture_compression_provider(self) -> Optional[_MetricProviderContext]:
        provider, generation = _writer_metrics_state
        return None if provider is _NOOP_PROVIDER else (provider, generation)

    def record_compression_duration(
        self,
        started_at: Optional[_TimedMetricStart],
        codec: str,
        error: Optional[BaseException] = None,
    ) -> None:
        self._record_message_duration(TOPIC_WRITER_COMPRESSION_DURATION, started_at, codec, error)

    def record_compression_duration_value(
        self,
        provider_context: Optional[_MetricProviderContext],
        duration: float,
        codec: str,
        error: Optional[BaseException] = None,
    ) -> None:
        if provider_context is None:
            return
        provider, generation = provider_context
        if generation != _writer_metrics_state[1]:
            return
        self._record_message_duration_value(
            TOPIC_WRITER_COMPRESSION_DURATION,
            provider,
            duration,
            codec,
            error,
        )

    def record_message_processing_duration(
        self,
        accepted_at: Optional[_TimedMetricStart],
        codec: str,
        error: Optional[BaseException] = None,
    ) -> None:
        self._record_message_duration(TOPIC_WRITER_MESSAGE_PROCESSING_DURATION, accepted_at, codec, error)

    def _record_message_duration(
        self,
        name: str,
        started_at: Optional[_TimedMetricStart],
        codec: str,
        error: Optional[BaseException],
    ) -> None:
        if started_at is None:
            return
        provider, generation, timestamp = started_at
        if generation != _writer_metrics_state[1]:
            return

        self._record_message_duration_value(
            name,
            provider,
            max(0.0, time.monotonic() - timestamp),
            codec,
            error,
        )

    def _record_message_duration_value(
        self,
        name: str,
        provider: MetricsProvider,
        duration: float,
        codec: str,
        error: Optional[BaseException],
    ) -> None:

        attributes = dict(self._base_attributes)
        attributes.update(
            {
                "codec": codec,
                "outcome": "error" if error is not None else "ok",
            }
        )
        if error is not None:
            attributes["error.type"] = type(error).__qualname__
        _emit_topic_metric(
            provider.record,
            name,
            max(0.0, duration),
            attributes,
        )

    def close(self) -> None:
        with _gauge_lock:
            if self._closed:
                return
            self._closed = True
            self._pending_messages_accepted_at.clear()
            _live_topic_writer_metrics.discard(self)
        self._name_registration.close()


class _NoopTopicWriterMetrics(TopicWriterMetrics):
    __slots__ = ()

    def __init__(self) -> None:
        pass

    @property
    def is_instrumented(self) -> bool:
        return False

    def record_sending_messages(self, message_count: int) -> None:
        pass

    def record_sending_bytes(self, bytes_size: int) -> None:
        pass

    def record_written_messages(self, message_count: int) -> None:
        pass

    def record_session_error(self, error: BaseException, is_retriable: bool, *, session_closed: bool = False) -> None:
        pass

    def capture_buffer_wait_started_at(self) -> Optional[_TimedMetricStart]:
        return None

    def record_buffer_wait_duration(self, started_at: Optional[_TimedMetricStart]) -> None:
        pass

    def capture_message_accepted_at(self) -> Optional[_TimedMetricStart]:
        return None

    def add_pending_messages(self, accepted_at: Optional[_TimedMetricStart], message_count: int) -> None:
        pass

    def complete_pending_message(self, accepted_at: Optional[_TimedMetricStart]) -> None:
        pass

    def clear_pending_messages(self) -> None:
        pass

    def capture_message_first_sent_at(self) -> Optional[_TimedMetricStart]:
        return None

    def record_message_ack_duration(self, first_sent_at: Optional[_TimedMetricStart]) -> None:
        pass

    def capture_compression_started_at(self) -> Optional[_TimedMetricStart]:
        return None

    def capture_compression_provider(self) -> Optional[_MetricProviderContext]:
        return None

    def record_compression_duration(
        self,
        started_at: Optional[_TimedMetricStart],
        codec: str,
        error: Optional[BaseException] = None,
    ) -> None:
        pass

    def record_compression_duration_value(
        self,
        provider_context: Optional[_MetricProviderContext],
        duration: float,
        codec: str,
        error: Optional[BaseException] = None,
    ) -> None:
        pass

    def record_message_processing_duration(
        self,
        accepted_at: Optional[_TimedMetricStart],
        codec: str,
        error: Optional[BaseException] = None,
    ) -> None:
        pass

    def close(self) -> None:
        pass


_NOOP_TOPIC_WRITER_METRICS = _NoopTopicWriterMetrics()


def create_topic_writer_metrics(
    driver,
    topic: str,
    writer_name: Optional[str],
    buffer: Optional["WriterBuffer"] = None,
) -> TopicWriterMetrics:
    """Reserve an explicit writer name and create its dynamic instrumentation."""
    if not writer_name:
        return _NOOP_TOPIC_WRITER_METRICS

    return TopicWriterMetrics(driver, topic, writer_name, buffer)


class TopicReaderMetrics:
    """Metric context shared by every stream of one logical topic reader."""

    tracks_lifecycle = True

    @property
    def events_enabled(self) -> bool:
        return is_metrics_enabled()

    __slots__ = (
        "_base_attributes",
        "_commit_offsets",
        "_credit_balance_bytes",
        "_local_buffer_messages",
        "_local_buffer_received_at",
        "_partition_session_counts",
        "_closed",
        "_name_registration",
        "__weakref__",
    )

    def __init__(
        self,
        driver,
        consumer_name: Optional[str],
        reader_name: str,
        topics: Iterable[str] = (),
    ) -> None:
        name_registration = _register_topic_reader_name(reader_name)
        try:
            driver_config = getattr(driver, "_driver_config", None)
            self._base_attributes = _build_ydb_metrics_attrs(driver_config)
            self._base_attributes["reader.name"] = reader_name
            if consumer_name is not None:
                self._base_attributes["consumer"] = consumer_name
            self._commit_offsets: Dict[Tuple[int, int], Tuple[str, int, int]] = {}
            self._credit_balance_bytes = 0
            self._local_buffer_messages = 0
            self._local_buffer_received_at: Dict[Tuple[int, int], Deque[Tuple[float, int]]] = {}
            self._partition_session_counts: Dict[str, int] = dict.fromkeys(topics, 0)
            self._closed = False
            with _gauge_lock:
                _live_topic_reader_metrics.add(self)
        except BaseException:
            name_registration.close()
            raise
        self._name_registration = name_registration

    @staticmethod
    def _partition_session_key(partition_session: Any) -> Tuple[int, int]:
        return partition_session.reader_stream_id, partition_session.id

    def capture_received_at(self) -> Optional[float]:
        return time.monotonic()

    def record_received_messages(self, batches: Iterable[Any], received_at: Optional[float] = None) -> None:
        messages_by_topic: Dict[str, int] = {}
        messages_by_partition: Dict[Tuple[int, int], int] = {}
        for batch in batches:
            messages = len(batch.messages)
            if messages > 0:
                partition_session = batch._partition_session
                topic = partition_session.topic_path
                messages_by_topic[topic] = messages_by_topic.get(topic, 0) + messages
                key = self._partition_session_key(partition_session)
                messages_by_partition[key] = messages_by_partition.get(key, 0) + messages

        received_messages = sum(messages_by_partition.values())
        if received_messages > 0:
            if received_at is None:
                received_at = time.monotonic()
            with _gauge_lock:
                if not self._closed:
                    self._local_buffer_messages += received_messages
                    for key, messages in messages_by_partition.items():
                        cohorts = self._local_buffer_received_at.setdefault(key, deque())
                        if cohorts and cohorts[-1][0] == received_at:
                            _, previous_messages = cohorts.pop()
                            cohorts.append((received_at, previous_messages + messages))
                        else:
                            cohorts.append((received_at, messages))

        provider = _provider
        if provider is _NOOP_PROVIDER:
            return

        for topic, messages in messages_by_topic.items():
            attributes = dict(self._base_attributes)
            attributes["topic"] = topic
            _emit_topic_metric(provider.add, TOPIC_READER_RECEIVED_MESSAGES, messages, attributes)

    def record_received_bytes(self, bytes_size: int) -> None:
        provider = _provider
        if provider is _NOOP_PROVIDER:
            return

        if bytes_size > 0:
            _emit_topic_metric(provider.add, TOPIC_READER_RECEIVED_BYTES, bytes_size, dict(self._base_attributes))

    def record_delivered_messages(self, message_count: int, topic: str) -> None:
        provider = _provider
        if provider is _NOOP_PROVIDER:
            return

        if message_count > 0:
            attributes = dict(self._base_attributes)
            attributes["topic"] = topic
            _emit_topic_metric(provider.add, TOPIC_READER_DELIVERED_MESSAGES, message_count, attributes)

    def record_compression_duration(
        self,
        duration: float,
        codec: str,
        topic: str,
        error: Optional[BaseException] = None,
    ) -> None:
        self._record_message_duration(TOPIC_READER_COMPRESSION_DURATION, duration, codec, topic, error)

    def record_message_processing_duration(
        self,
        duration: float,
        codec: str,
        topic: str,
        error: Optional[BaseException] = None,
    ) -> None:
        self._record_message_duration(TOPIC_READER_MESSAGE_PROCESSING_DURATION, duration, codec, topic, error)

    def _record_message_duration(
        self,
        name: str,
        duration: float,
        codec: str,
        topic: str,
        error: Optional[BaseException],
    ) -> None:
        provider = _provider
        if provider is _NOOP_PROVIDER:
            return

        attributes = dict(self._base_attributes)
        attributes.update(
            {
                "topic": topic,
                "codec": codec,
                "outcome": "error" if error is not None else "ok",
            }
        )
        if error is not None:
            attributes["error.type"] = type(error).__qualname__
        _emit_topic_metric(provider.record, name, max(0.0, duration), attributes)

    def record_commit_queued(self, message_count: int, topic: str) -> None:
        provider = _provider
        if provider is _NOOP_PROVIDER:
            return

        if message_count > 0:
            attributes = dict(self._base_attributes)
            attributes["topic"] = topic
            _emit_topic_metric(provider.add, TOPIC_READER_COMMIT_QUEUED, message_count, attributes)

    def record_commit_acknowledged(self, message_count: int, topic: str) -> None:
        provider = _provider
        if provider is _NOOP_PROVIDER:
            return

        if message_count > 0:
            attributes = dict(self._base_attributes)
            attributes["topic"] = topic
            _emit_topic_metric(provider.add, TOPIC_READER_COMMIT_ACKNOWLEDGED, message_count, attributes)

    def record_commit_offset_queued(self, partition_session: Any, end_offset: int) -> None:
        key = self._partition_session_key(partition_session)
        with _gauge_lock:
            if self._closed or key not in self._commit_offsets:
                return
            topic, requested_offset, acknowledged_offset = self._commit_offsets[key]
            self._commit_offsets[key] = (
                topic,
                max(requested_offset, end_offset),
                acknowledged_offset,
            )

    def record_commit_offset_acknowledged(self, partition_session: Any, committed_offset: int) -> None:
        key = self._partition_session_key(partition_session)
        with _gauge_lock:
            if self._closed or key not in self._commit_offsets:
                return
            topic, requested_offset, acknowledged_offset = self._commit_offsets[key]
            self._commit_offsets[key] = (
                topic,
                requested_offset,
                max(acknowledged_offset, committed_offset),
            )

    def record_session_error(self, error: BaseException, is_retriable: bool, *, session_closed: bool = False) -> None:
        provider = _provider
        if provider is _NOOP_PROVIDER:
            return
        _emit_topic_metric(
            provider.add,
            TOPIC_READER_SESSION_ERRORS,
            1,
            _session_error_attributes(self._base_attributes, error, is_retriable, session_closed),
        )

    def add_credit_balance_bytes(self, bytes_size: int) -> None:
        with _gauge_lock:
            if not self._closed:
                self._credit_balance_bytes += bytes_size

    def reset_credit_balance_bytes(self, bytes_size: int = 0) -> None:
        with _gauge_lock:
            self._credit_balance_bytes = bytes_size

    def remove_local_buffer_messages(self, message_count: int, partition_session: Any) -> None:
        if message_count <= 0:
            return

        key = self._partition_session_key(partition_session)
        with _gauge_lock:
            if self._closed:
                return

            self._local_buffer_messages = max(0, self._local_buffer_messages - message_count)
            cohorts = self._local_buffer_received_at.get(key)
            messages_to_remove = message_count
            while cohorts and messages_to_remove > 0:
                received_at, messages = cohorts[0]
                if messages <= messages_to_remove:
                    cohorts.popleft()
                    messages_to_remove -= messages
                else:
                    cohorts[0] = (received_at, messages - messages_to_remove)
                    messages_to_remove = 0

            if cohorts is not None and not cohorts:
                self._local_buffer_received_at.pop(key, None)
            if self._local_buffer_messages == 0:
                self._local_buffer_received_at.clear()

    def reset_local_buffer_messages(self) -> None:
        with _gauge_lock:
            self._local_buffer_messages = 0
            self._local_buffer_received_at.clear()

    def add_partition_session(self, topic: str, partition_session: Any = None) -> None:
        with _gauge_lock:
            if self._closed:
                return
            self._partition_session_counts[topic] = self._partition_session_counts.get(topic, 0) + 1
            if partition_session is not None:
                key = self._partition_session_key(partition_session)
                committed_offset = partition_session.committed_offset
                self._commit_offsets[key] = (topic, committed_offset, committed_offset)

    def remove_partition_session(self, topic: str, partition_session: Any = None) -> None:
        with _gauge_lock:
            if self._closed or topic not in self._partition_session_counts:
                return
            self._partition_session_counts[topic] = max(0, self._partition_session_counts[topic] - 1)
            if partition_session is not None:
                self._commit_offsets.pop(self._partition_session_key(partition_session), None)

    def reset_partition_sessions(self) -> None:
        with _gauge_lock:
            for topic in self._partition_session_counts:
                self._partition_session_counts[topic] = 0
            self._commit_offsets.clear()

    def close(self) -> None:
        with _gauge_lock:
            if self._closed:
                return
            self._closed = True
            self._commit_offsets.clear()
            self._credit_balance_bytes = 0
            self._local_buffer_messages = 0
            self._local_buffer_received_at.clear()
            self._partition_session_counts.clear()
            _live_topic_reader_metrics.discard(self)
        self._name_registration.close()


class _NoopTopicReaderMetrics(TopicReaderMetrics):
    tracks_lifecycle = False
    events_enabled = False

    __slots__ = ()

    def __init__(self) -> None:
        pass

    def record_received_messages(self, batches: Iterable[Any], received_at: Optional[float] = None) -> None:
        pass

    def capture_received_at(self) -> Optional[float]:
        return None

    def record_received_bytes(self, bytes_size: int) -> None:
        pass

    def record_delivered_messages(self, message_count: int, topic: str) -> None:
        pass

    def record_compression_duration(
        self,
        duration: float,
        codec: str,
        topic: str,
        error: Optional[BaseException] = None,
    ) -> None:
        pass

    def record_message_processing_duration(
        self,
        duration: float,
        codec: str,
        topic: str,
        error: Optional[BaseException] = None,
    ) -> None:
        pass

    def record_commit_queued(self, message_count: int, topic: str) -> None:
        pass

    def record_commit_acknowledged(self, message_count: int, topic: str) -> None:
        pass

    def record_commit_offset_queued(self, partition_session: Any, end_offset: int) -> None:
        pass

    def record_commit_offset_acknowledged(self, partition_session: Any, committed_offset: int) -> None:
        pass

    def record_session_error(self, error: BaseException, is_retriable: bool, *, session_closed: bool = False) -> None:
        pass

    def add_credit_balance_bytes(self, bytes_size: int) -> None:
        pass

    def reset_credit_balance_bytes(self, bytes_size: int = 0) -> None:
        pass

    def remove_local_buffer_messages(self, message_count: int, partition_session: Any) -> None:
        pass

    def reset_local_buffer_messages(self) -> None:
        pass

    def add_partition_session(self, topic: str, partition_session: Any = None) -> None:
        pass

    def remove_partition_session(self, topic: str, partition_session: Any = None) -> None:
        pass

    def reset_partition_sessions(self) -> None:
        pass

    def close(self) -> None:
        pass


class _NamedNoopTopicReaderMetrics(_NoopTopicReaderMetrics):
    __slots__ = ()

    def __init__(self, reader_name: str) -> None:
        self._name_registration = _register_topic_reader_name(reader_name)

    def close(self) -> None:
        self._name_registration.close()


_NOOP_TOPIC_READER_METRICS = _NoopTopicReaderMetrics()


def create_topic_reader_metrics(
    driver,
    consumer_name: Optional[str],
    reader_name: Optional[str],
    topics: Any = (),
) -> TopicReaderMetrics:
    """Reserve an explicit reader name and instrument it while metrics are active."""
    if not reader_name:
        return _NOOP_TOPIC_READER_METRICS
    if not is_metrics_enabled():
        return _NamedNoopTopicReaderMetrics(reader_name)

    if isinstance(topics, str) or hasattr(topics, "path"):
        topics = (topics,)
    topic_paths = (topic if isinstance(topic, str) else topic.path for topic in topics)
    return TopicReaderMetrics(driver, consumer_name, reader_name, topic_paths)


class SessionMetrics:
    """Per-session query-session-count bookkeeping, kept out of the session's own code.

    Every instrumented :class:`~ydb.query.session.BaseQuerySession` owns one. It
    registers the session as open exactly once and removes it on close; the pool
    updates :attr:`state` and :attr:`pool_name` as the session moves between idle and
    used. Uninstrumented sessions share :data:`_NOOP_SESSION_METRICS` instead.
    """

    __slots__ = ("pool_name", "state", "_counted", "__weakref__")

    def __init__(self) -> None:
        self.pool_name: Optional[str] = None
        self.state: str = "used"
        self._counted = False

    def count_open(self) -> None:
        with _gauge_lock:
            if self._counted:
                return
            self._counted = True
            _live_session_metrics.add(self)

    def count_closed(self, reason: Optional[str] = None) -> None:
        with _gauge_lock:
            if not self._counted:
                return
            self._counted = False
            _live_session_metrics.discard(self)
            pool_name = self.pool_name

        provider = _provider
        if provider is not _NOOP_PROVIDER and reason is not None and pool_name is not None:
            provider.add(
                QUERY_SESSION_CLOSED,
                1,
                {
                    "ydb.query.session.pool.name": pool_name,
                    "reason": reason,
                },
            )

    def bind(self, pool_name: Optional[str]) -> None:
        with _gauge_lock:
            self.pool_name = pool_name
            self.state = "used"

    def transition(self, new_state: str) -> None:
        with _gauge_lock:
            self.state = new_state


class _NoopSessionMetrics(SessionMetrics):
    """Class-level default so sessions built bypassing ``__init__`` (in tests) stay safe."""

    __slots__ = ()

    def count_open(self) -> None:
        pass

    def count_closed(self, reason: Optional[str] = None) -> None:
        pass

    def bind(self, pool_name: Optional[str]) -> None:
        pass

    def transition(self, new_state: str) -> None:
        pass


_NOOP_SESSION_METRICS = _NoopSessionMetrics()


def create_session_metrics() -> SessionMetrics:
    """Return per-session metrics only when metrics are active at creation time."""
    return SessionMetrics() if is_metrics_enabled() else _NOOP_SESSION_METRICS


class _CreateTimer:
    __slots__ = ("_pool_name", "_provider", "_start")

    def __init__(self, pool_name: Optional[str], provider: MetricsProvider) -> None:
        self._pool_name = pool_name
        self._provider = provider
        self._start = 0.0

    def __enter__(self):
        self._start = time.monotonic()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self._provider.record(
            QUERY_SESSION_CREATE_TIME,
            time.monotonic() - self._start,
            _pool_attrs(self._pool_name),
        )
        return False


class _PendingTracker:
    __slots__ = ("_pool_name", "_provider")

    def __init__(self, pool_name: Optional[str], provider: MetricsProvider) -> None:
        self._pool_name = pool_name
        self._provider = provider

    def __enter__(self):
        self._provider.add(QUERY_SESSION_PENDING_REQUESTS, 1, _pool_attrs(self._pool_name))
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self._provider.add(QUERY_SESSION_PENDING_REQUESTS, -1, _pool_attrs(self._pool_name))
        return False


class QuerySessionPoolMetrics:
    """All metric bookkeeping for one query session pool, hidden from the pool code.

    An instrumented pool holds one instance and calls semantically named methods;
    timing and counters live here. Its registration remains live while metrics are
    temporarily disabled so a replacement provider can observe an accurate snapshot.
    """

    def __init__(self, name: Optional[str], driver, size: int) -> None:
        driver_config = getattr(driver, "_driver_config", None)
        self._pool_name = query_session_pool_name(
            name,
            endpoint=getattr(driver_config, "endpoint", None),
            database=getattr(driver_config, "database", None),
        )
        self._size = size
        self._registration_id = next(_pool_metrics_counter)
        self._closed = False
        with _gauge_lock:
            _live_pool_metrics.add(self)

    def attach(self, session) -> None:
        """Bind this pool's label to a freshly created session."""
        if session._session_metrics is _NOOP_SESSION_METRICS:
            session._session_metrics = SessionMetrics()
        session._session_metrics.bind(self._pool_name)

    def measure_create(self):
        """Context manager recording query session creation time (no-op when disabled)."""
        provider = _provider
        return _CreateTimer(self._pool_name, provider) if provider is not _NOOP_PROVIDER else _NOOP_CM

    def track_pending(self):
        """Context manager counting a request waiting for a session (no-op when disabled)."""
        provider = _provider
        return _PendingTracker(self._pool_name, provider) if provider is not _NOOP_PROVIDER else _NOOP_CM

    def on_timeout(self) -> None:
        record_query_session_timeout(self._pool_name)

    def on_acquired(self, session) -> None:
        self._transition(session, "used")

    def on_released(self, session) -> None:
        self._transition(session, "idle")

    def _transition(self, session, new_state: str) -> None:
        session._session_metrics.transition(new_state)

    def close(self) -> None:
        with _gauge_lock:
            if self._closed:
                return
            self._closed = True
            _live_pool_metrics.discard(self)


class _NoopQuerySessionPoolMetrics:
    """Shared pool instrumentation used when metrics are disabled at pool creation."""

    __slots__ = ()

    def attach(self, session) -> None:
        session._session_metrics = _NOOP_SESSION_METRICS

    def measure_create(self):
        return _NOOP_CM

    def track_pending(self):
        return _NOOP_CM

    def on_timeout(self) -> None:
        pass

    def on_acquired(self, session) -> None:
        pass

    def on_released(self, session) -> None:
        pass

    def close(self) -> None:
        pass


_NOOP_QUERY_SESSION_POOL_METRICS = _NoopQuerySessionPoolMetrics()


def create_query_session_pool_metrics(name: Optional[str], driver, size: int):
    """Create pool instrumentation only when metrics are active."""
    if not is_metrics_enabled():
        return _NOOP_QUERY_SESSION_POOL_METRICS
    return QuerySessionPoolMetrics(name, driver, size)


class _RetryMetrics:
    __slots__ = ("_provider", "_start", "_attempts")

    def __init__(self, provider: MetricsProvider) -> None:
        self._provider = provider
        self._start = time.monotonic()
        self._attempts = 0

    def count(self, callee: Callable) -> Callable:
        """Wrap *callee* so each invocation counts as one retry attempt."""
        if inspect.iscoroutinefunction(callee):

            @functools.wraps(callee)
            async def acounted(*args, **kwargs):
                self._attempts += 1
                return await callee(*args, **kwargs)

            return acounted

        @functools.wraps(callee)
        def counted(*args, **kwargs):
            self._attempts += 1
            return callee(*args, **kwargs)

        return counted

    def finish(self) -> None:
        self._provider.record(RETRY_DURATION, time.monotonic() - self._start)
        self._provider.record(RETRY_ATTEMPTS, self._attempts)


def observe_retry_metrics(retry_func: CallableT) -> CallableT:
    """Decorator recording retry duration and attempt count around a retry helper.

    Wraps the retried callee to count attempts and times the whole operation — but only
    while metrics are enabled, so the retry hot path is otherwise left untouched (no
    ``time.monotonic`` calls, no wrappers).
    """
    if inspect.iscoroutinefunction(retry_func):

        @functools.wraps(retry_func)
        async def awrapper(callee, retry_settings=None, *args, **kwargs):
            provider = _provider
            if provider is _NOOP_PROVIDER:
                return await retry_func(callee, retry_settings, *args, **kwargs)
            metrics = _RetryMetrics(provider)
            try:
                return await retry_func(metrics.count(callee), retry_settings, *args, **kwargs)
            finally:
                metrics.finish()

        return cast(CallableT, awrapper)

    @functools.wraps(retry_func)
    def wrapper(callee, retry_settings=None, *args, **kwargs):
        provider = _provider
        if provider is _NOOP_PROVIDER:
            return retry_func(callee, retry_settings, *args, **kwargs)
        metrics = _RetryMetrics(provider)
        try:
            return retry_func(metrics.count(callee), retry_settings, *args, **kwargs)
        finally:
            metrics.finish()

    return cast(CallableT, wrapper)
