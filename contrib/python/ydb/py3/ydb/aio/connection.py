from __future__ import annotations

import logging
import asyncio
import weakref
from typing import Any, Callable, Dict, List, Optional, Tuple, TYPE_CHECKING
import collections
import grpc

from ydb import _apis, _utilities

from ydb.connection import (
    _log_request,
    _log_response,
    _rpc_error_handler,
    _is_disconnect_needed,
    _get_request_timeout,
    _set_server_timeouts,
    _RpcState as RpcState,
    EndpointOptions,
    channel_factory,
    YDB_DATABASE_HEADER,
    YDB_TRACE_ID_HEADER,
    YDB_REQUEST_TYPE_HEADER,
    EndpointKey,
)
from ydb.driver import DriverConfig
from ydb.settings import BaseRequestSettings
from ydb import issues
from ydb.observability import sdk_build_info_tokens
from ydb.observability.tracing import get_trace_metadata

try:
    from ydb.public.api.grpc import ydb_topic_v1_pb2_grpc
except ImportError:
    from contrib.ydb.public.api.grpc import ydb_topic_v1_pb2_grpc


_stubs_list = (
    _apis.TableService.Stub,
    _apis.SchemeService.Stub,
    _apis.DiscoveryService.Stub,
    _apis.CmsService.Stub,
    ydb_topic_v1_pb2_grpc.TopicServiceStub,
)
logger = logging.getLogger(__name__)


async def _construct_metadata(
    driver_config: DriverConfig,
    settings: Optional[BaseRequestSettings],
) -> List[Tuple[str, str]]:
    """
    Translates request settings into RPC metadata
    :param driver_config: A driver config
    :param settings: An instance of BaseRequestSettings
    :return: RPC metadata
    """
    metadata: List[Tuple[str, str]] = []
    if driver_config.database is not None:
        metadata.append((YDB_DATABASE_HEADER, driver_config.database))

    if driver_config.credentials is not None:
        res = driver_config.credentials.auth_metadata()
        if asyncio.iscoroutine(res):
            res = await res
        metadata.extend(res)

    if settings is not None:
        if settings.trace_id is not None:
            metadata.append((YDB_TRACE_ID_HEADER, settings.trace_id))
        if settings.request_type is not None:
            metadata.append((YDB_REQUEST_TYPE_HEADER, settings.request_type))

    additional_sdk_headers = (*sdk_build_info_tokens(), *getattr(driver_config, "_additional_sdk_headers", ()))
    metadata.append(_utilities.x_ydb_sdk_build_info_header(additional_sdk_headers))

    metadata.extend(get_trace_metadata())

    return metadata


class _RpcState(RpcState):
    __slots__ = ("_trailing_metadata",)

    async def response(self, resp):
        if hasattr(resp, "__await__"):  # Check to support async iterators from streams
            response = await resp
            self._trailing_metadata = await resp.trailing_metadata()
            return response
        return resp

    def trailing_metadata(self):
        if self.metadata_kv is None:
            self.metadata_kv = collections.defaultdict(set)
            for key, value in self._trailing_metadata:
                self.metadata_kv[key].add(value)
        return self.metadata_kv

    def future(self, *args, **kwargs):
        raise NotImplementedError


class _SafeAsyncIterator:
    def __init__(self, resp, rpc_state, on_disconnected_callback):
        self.resp = resp
        self.it = resp.__aiter__()
        self.rpc_state = rpc_state
        self.on_disconnected_callback = on_disconnected_callback

    def cancel(self):
        self.resp.cancel()
        return self

    def __aiter__(self):
        return self

    async def __anext__(self):
        try:
            return await self.it.__anext__()
        except asyncio.CancelledError as error:
            if self.rpc_state.channel_retired and self.resp.cancelled():
                raise issues.ConnectionLost("Endpoint removed by discovery") from error
            raise
        except grpc.RpcError as rpc_error:
            ydb_error = _rpc_error_handler(self.rpc_state, rpc_error, use_unavailable=True)
            if _is_disconnect_needed(ydb_error) and not self.rpc_state.channel_retired:
                await self.on_disconnected_callback()
            raise ydb_error

    def __getattr__(self, item):
        return getattr(self.resp, item)


class Connection:
    __slots__ = (
        "endpoint",
        "_channel",
        "_active_calls",
        "_stub_instances",
        "_driver_config",
        "_cleanup_callbacks",
        "__weakref__",
        "closing",
        "_retiring",
        "endpoint_key",
        "node_id",
        "peer_address",
        "peer_port",
        "peer_location",
    )

    def __init__(
        self,
        endpoint: str,
        driver_config: Optional[DriverConfig] = None,
        endpoint_options: Optional[EndpointOptions] = None,
    ) -> None:
        self.endpoint = endpoint
        self.endpoint_key = EndpointKey(self.endpoint, getattr(endpoint_options, "node_id", None))
        self.node_id = getattr(endpoint_options, "node_id", None)
        self.peer_address = getattr(endpoint_options, "address", None)
        self.peer_port = getattr(endpoint_options, "port", None)
        self.peer_location = getattr(endpoint_options, "location", None)
        self._channel = channel_factory(self.endpoint, driver_config, grpc.aio, endpoint_options=endpoint_options)
        self._driver_config = driver_config

        self._stub_instances: Dict[Any, Any] = {}
        self._cleanup_callbacks: List[Callable[["Connection"], None]] = []
        for stub in _stubs_list:
            self._stub_instances[stub] = stub(self._channel)

        self._active_calls: Dict[
            _RpcState, Tuple[Optional[weakref.ReferenceType[grpc.aio.Call]], asyncio.Future[None]]
        ] = {}
        self.closing = False
        self._retiring = False

    def _prepare_stub_instance(self, stub: Any) -> None:
        if stub not in self._stub_instances:
            self._stub_instances[stub] = stub(self._channel)

    async def _prepare_call(
        self, stub: Any, rpc_name: str, request: Any, settings: Optional[BaseRequestSettings]
    ) -> Tuple[_RpcState, float, List[Tuple[str, str]]]:
        timeout, metadata = _get_request_timeout(settings), await _construct_metadata(self._driver_config, settings)  # type: ignore[arg-type]
        _set_server_timeouts(request, settings, timeout)
        if self.closing:
            raise issues.ConnectionLost("Couldn't start call")

        self._prepare_stub_instance(stub)
        rpc_state = _RpcState(self._stub_instances[stub], rpc_name, self.endpoint, self.endpoint_key)
        logger.debug("%s: creating call state", rpc_state)
        _log_request(rpc_state, request)
        return rpc_state, timeout, metadata

    def _track_call(self, rpc_state: _RpcState, call: Any) -> None:
        def done(_call: Any) -> None:
            self._finish_call(rpc_state)

        native = isinstance(call, grpc.aio.Call)
        rpc_state.streaming = native and hasattr(call, "__aiter__")
        ref = weakref.ref(call, done if rpc_state.streaming else None) if native else None
        self._active_calls[rpc_state] = (ref, asyncio.get_running_loop().create_future())
        if rpc_state.streaming:
            call.add_done_callback(done)

    def _finish_call(self, rpc_state: _RpcState) -> None:
        entry = self._active_calls.pop(rpc_state, None)
        if entry is not None:
            entry[1].set_result(None)

    async def __call__(
        self,
        request: Any,
        stub: Any,
        rpc_name: str,
        wrap_result: Optional[Callable[..., Any]] = None,
        settings: Optional[BaseRequestSettings] = None,
        wrap_args: Tuple[Any, ...] = (),
        on_disconnected: Optional[Callable[..., Any]] = None,
    ) -> Any:
        """
        Async method to execute request
        :param request:  A request constructed by client
        :param stub:  A stub instance to wrap channel
        :param rpc_name: A name of RPC to be executed
        :param wrap_result: A callable that intercepts call and wraps received response
        :param settings: An instance of BaseRequestSettings that can be used
        for RPC metadata construction
        :param on_disconnected: A callable to be executed when underlying channel becomes disconnected
        :param wrap_args: And arguments to be passed into wrap_result callable
        :return: A result of computation
        """
        rpc_state, timeout, metadata = await self._prepare_call(stub, rpc_name, request, settings)
        call = None
        try:
            call = rpc_state.rpc(request, timeout=timeout, metadata=metadata)
            self._track_call(rpc_state, call)
            response = await rpc_state.response(call)
            _log_response(rpc_state, response)

            if hasattr(response, "__aiter__"):
                # NOTE(vgvoleg): for stream results we should also be able to handle disconnects
                response = _SafeAsyncIterator(response, rpc_state, on_disconnected)

            return response if wrap_result is None else wrap_result(rpc_state, response, *wrap_args)
        except asyncio.CancelledError as error:
            if rpc_state.channel_retired and call is not None and call.cancelled():
                raise issues.ConnectionLost("Endpoint removed by discovery") from error
            raise
        except grpc.RpcError as rpc_error:
            self._finish_call(rpc_state)
            if on_disconnected and not rpc_state.channel_retired:
                coro = on_disconnected()
                if asyncio.iscoroutine(coro):
                    await coro
                on_disconnected = None
            raise _rpc_error_handler(rpc_state, rpc_error, on_disconnected)
        finally:
            if not rpc_state.streaming:
                self._finish_call(rpc_state)

    async def destroy(self, grace: float = 0) -> None:
        """
        Destroys the underlying gRPC channel
        This method does not cancel tasks, but destroys them.
        :param grace:
        :return: None
        """
        channel, self._channel = self._channel, None
        self._stub_instances.clear()
        if channel is not None and self._retiring:
            for rpc_state, (call_ref, _) in list(self._active_calls.items()):
                call = call_ref() if call_ref is not None else None
                if call is not None and not call.done():
                    rpc_state.channel_retired = True
                    call.cancel()
        if channel is not None and hasattr(channel, "close"):
            await channel.close(grace)

    def add_cleanup_callback(self, callback: Callable[["Connection"], None]) -> None:
        self._cleanup_callbacks.append(callback)

    async def connection_ready(self, ready_timeout: float = 10) -> None:
        """
        Awaits until channel is ready
        :return: None
        """

        await asyncio.wait_for(self._channel.channel_ready(), timeout=ready_timeout)

    async def close(self, grace: float = 30) -> None:
        """
        Closes the underlying gRPC channel
        :param: grace: If a grace period is specified, this method wait until all active
        RPCs are finished, once the grace period is reached the ones that haven't
        been terminated are cancelled. If grace is None, this method will wait until all tasks are finished.
        :return: None
        """
        if self._start_close():
            try:
                pending = [done for state, (_, done) in self._active_calls.items() if not state.streaming]
                if pending:
                    await asyncio.wait(pending, timeout=grace)
            finally:
                await self.destroy()

    def _start_close(self, *, retiring: bool = False) -> bool:
        if self.closing:
            return False
        logger.debug("Closing channel for endpoint %s", self.endpoint)
        self.closing = True
        self._retiring = retiring
        for callback in self._cleanup_callbacks:
            callback(self)
        return True

    def begin_retirement(self) -> bool:
        return self._start_close(retiring=True)

    async def finish_retirement(self, deadline: float) -> None:
        pending = [completion for _, completion in self._active_calls.values()]
        try:
            if pending:
                await asyncio.wait(pending, timeout=max(0, deadline - asyncio.get_running_loop().time()))
        finally:
            await self.destroy()

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.close()
