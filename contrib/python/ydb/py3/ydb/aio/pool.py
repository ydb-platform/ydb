from __future__ import annotations

import asyncio
import logging
import random
import grpc
from typing import Any, Callable, Optional, Tuple, TYPE_CHECKING, cast

from ydb import issues
from ydb.observability.tracing import SpanName, create_ydb_span
from ydb.pool import ConnectionsCache as _ConnectionsCache, IConnectionPool, _discovered_endpoint_maps

from .connection import Connection, EndpointKey

from . import resolver, _utilities

if TYPE_CHECKING:
    from ydb.driver import DriverConfig
    from ydb.settings import BaseRequestSettings

logger = logging.getLogger(__name__)


class ConnectionsCache(_ConnectionsCache):
    def __init__(self, use_all_nodes: bool = False) -> None:
        super().__init__(use_all_nodes)
        self.lock = resolver._FakeLock()  # Mock lock to emulate thread safety
        self._event: asyncio.Event = asyncio.Event()
        self._fast_fail_event: asyncio.Event = asyncio.Event()
        self._fast_fail_error: Optional[Exception] = None
        self._retirement_tasks: dict[asyncio.Task[None], Connection] = {}

    async def get(  # async version with different Connection type
        self,
        preferred_endpoint: Optional[EndpointKey] = None,
        fast_fail: bool = False,
        wait_timeout: float = 10.0,
    ) -> Connection:
        if fast_fail:
            await asyncio.wait_for(self._fast_fail_event.wait(), timeout=wait_timeout)
            if self._fast_fail_error:
                raise self._fast_fail_error
        else:
            await asyncio.wait_for(self._event.wait(), timeout=wait_timeout)

        if preferred_endpoint is not None and preferred_endpoint.node_id in self.connections_by_node_id:
            return self.connections_by_node_id[preferred_endpoint.node_id]  # type: ignore[return-value]

        if preferred_endpoint is not None and preferred_endpoint.endpoint in self.connections:
            return self.connections[preferred_endpoint.endpoint]  # type: ignore[return-value]

        return self._get_balanced_connection()  # type: ignore[return-value]

    def add(self, connection: Optional[Connection], preferred: bool = False) -> bool:  # type: ignore[override]  # async Connection type
        if connection is None:
            return False

        connection.add_cleanup_callback(self.remove)

        if preferred:
            self.preferred[connection.endpoint] = connection  # type: ignore[assignment]

        self.connections_by_node_id[connection.node_id] = connection  # type: ignore[assignment]
        self.connections[connection.endpoint] = connection  # type: ignore[assignment]

        self._event.set()

        if len(self.connections) > 0:
            self.complete_discovery(None)

        return True

    def complete_discovery(self, error: Optional[Exception]) -> None:
        self._fast_fail_error = error
        self._fast_fail_event.set()

    def remove(self, connection: Connection) -> None:  # type: ignore[override]  # async Connection type
        if cast(Any, self.connections_by_node_id.get(connection.node_id)) is connection:
            self.connections_by_node_id.pop(connection.node_id, None)
        for connections in (self.preferred, self.connections, self.outdated):
            if cast(Any, connections.get(connection.endpoint)) is connection:
                connections.pop(connection.endpoint, None)
        if len(self.connections) == 0:
            self._event.clear()
            if not self._fast_fail_error:
                self._fast_fail_event.clear()

    async def cleanup(self) -> None:  # type: ignore[override]  # async override of sync method
        retiring = self._retirement_tasks.copy()
        for task in retiring:
            task.cancel()
        if retiring:
            await asyncio.gather(*retiring, return_exceptions=True)
            await asyncio.gather(*(connection.destroy() for connection in retiring.values()))
        actual_connections = list(self.connections.values())
        for connection in actual_connections:
            await connection.close()

    def retire(self, connection: Connection, grace: float) -> None:  # type: ignore[override]  # async Connection type
        loop = asyncio.get_running_loop()
        deadline = loop.time() + grace
        if not connection.begin_retirement():
            return
        task = loop.create_task(connection.finish_retirement(deadline))
        self._retirement_tasks[task] = connection
        task.add_done_callback(self._retirement_done)

    def _retirement_done(self, task: asyncio.Task[None]) -> None:
        connection = self._retirement_tasks.pop(task)
        if not task.cancelled() and (error := task.exception()) is not None:
            self.logger.error("Failed to close retired channel for endpoint %s", connection.endpoint, exc_info=error)

    async def cleanup_outdated(self) -> "ConnectionsCache":  # type: ignore[override]  # async override of sync method
        outdated_connections = list(self.outdated.values())
        for outdated_connection in outdated_connections:
            await outdated_connection.close()
        return self


class Discovery:
    def __init__(self, store: ConnectionsCache, driver_config: "DriverConfig") -> None:
        self.logger = logger.getChild(self.__class__.__name__)
        self._cache = store
        self._driver_config = driver_config
        self._resolver = resolver.DiscoveryEndpointsResolver(self._driver_config)
        self._ready_timeout = 4
        self._discovery_request_timeout = 2
        self._should_stop = False
        self._wake_up_event: asyncio.Event = asyncio.Event()
        self._max_size = 9
        self._base_emergency_retry_interval = 1
        self._ssl_required = False
        if driver_config.root_certificates is not None or driver_config.secure_channel:
            self._ssl_required = True

    def discovery_debug_details(self) -> str:
        return self._resolver.debug_details()

    def notify_disconnected(self) -> None:
        self._resolver.interrupt()
        self._wake_up_event.set()

    def _emergency_retry_interval(self) -> float:
        return (1 + random.random()) * self._base_emergency_retry_interval

    async def execute_discovery(self) -> bool:
        resolve_details = await self._resolver.resolve()

        if resolve_details is None:
            return False

        endpoint_locations, node_ids = _discovered_endpoint_maps(resolve_details.endpoints)
        for cached_endpoint in self._cache.values():
            if cached_endpoint.node_id not in node_ids.get(cached_endpoint.endpoint, ()):
                self._cache.retire(cast(Connection, cached_endpoint), self._driver_config.grpc_channel_shutdown_timeout)

        local_dc = resolve_details.self_location
        priorities = resolve_details.bridge_priorities(True) if self._driver_config.prefer_primary_pile else None
        restoring_locality = self._cache.set_bridge_priorities(priorities, endpoint_locations, local_dc)

        # Detect local DC using TCP latency if enabled and preferred is meaningful
        if priorities is None and self._driver_config.detect_local_dc and not self._driver_config.use_all_nodes:
            # Use only endpoints that match the SSL requirements for detection
            ssl_filtered_endpoints = [
                endpoint
                for endpoint in resolve_details.endpoints
                if (self._ssl_required and endpoint.ssl) or (not self._ssl_required and not endpoint.ssl)
            ]

            if ssl_filtered_endpoints:
                try:
                    detected_location = await _utilities.detect_local_dc(
                        ssl_filtered_endpoints, max_per_location=3, timeout=self._ready_timeout
                    )
                    if detected_location:
                        local_dc = detected_location
                        if restoring_locality and local_dc != resolve_details.self_location:
                            self._cache.set_local_dc(endpoint_locations, local_dc)
                        self.logger.info(
                            "Detected local DC via TCP latency: %s (server reported: %s)",
                            local_dc,
                            resolve_details.self_location,
                        )
                    else:
                        self.logger.warning(
                            "Failed to detect local DC via TCP latency, using server location: %s",
                            resolve_details.self_location,
                        )
                except Exception as e:
                    self.logger.warning(
                        "Failed to detect local DC via TCP latency, using server location: %s. Error: %s",
                        resolve_details.self_location,
                        e,
                        exc_info=True,
                    )
            else:
                self.logger.warning(
                    "No SSL-compatible endpoints for local DC detection, using server location: %s",
                    resolve_details.self_location,
                )

        for resolved_endpoint in resolve_details.endpoints:
            if self._ssl_required and not resolved_endpoint.ssl:
                continue

            if not self._ssl_required and resolved_endpoint.ssl:
                continue

            preferred = local_dc == resolved_endpoint.location

            for (
                endpoint,
                endpoint_options,
            ) in resolved_endpoint.endpoints_with_options():
                if self._cache.already_exists(endpoint) or not self._cache.connection_slot(endpoint, self._max_size)[0]:
                    continue

                ready_connection = Connection(endpoint, self._driver_config, endpoint_options=endpoint_options)
                try:
                    await ready_connection.connection_ready(ready_timeout=self._ready_timeout)
                except BaseException as error:
                    await ready_connection.close(grace=0)
                    if priorities is not None and isinstance(error, (asyncio.TimeoutError, grpc.RpcError)):
                        continue
                    raise
                allowed, replacement = self._cache.connection_slot(endpoint, self._max_size)
                if allowed:
                    if replacement is not None:
                        self._cache.make_outdated(replacement)
                    self._cache.add(ready_connection, preferred)
                else:
                    await ready_connection.close()

        await self._cache.cleanup_outdated()
        return self._cache.size > 0

    def stop(self) -> None:
        self._resolver.interrupt()
        self._should_stop = True
        self._wake_up_event.set()

    async def run(self) -> None:
        try:
            while not self._should_stop:
                try:
                    successful = await self.execute_discovery()
                except resolver.DiscoveryUnchanged:
                    successful = self._cache.size > 0
                except Exception:
                    successful = False
                if successful:
                    self._cache.complete_discovery(None)
                else:
                    self._resolver.interrupt()
                    self._cache.complete_discovery(issues.ConnectionFailure(str(self.discovery_debug_details())))

                if self._resolver.snapshot_hash:
                    continue
                interval = self._resolver.discovery_interval() if successful else self._emergency_retry_interval()
                try:
                    await asyncio.wait_for(self._wake_up_event.wait(), timeout=interval)
                except asyncio.TimeoutError:
                    pass
                self._wake_up_event.clear()
        finally:
            await self._cache.cleanup()
        self.logger.info("Successfully terminated discovery process")


class ConnectionPool(IConnectionPool):
    def __init__(self, driver_config: "DriverConfig") -> None:
        self._driver_config = driver_config
        self._store = ConnectionsCache(driver_config.use_all_nodes)
        self._grpc_init = Connection(self._driver_config.endpoint, self._driver_config)
        self._stopped = False
        self._stopping = False
        self._discovery: Optional[Discovery] = None
        self._discovery_task: "asyncio.Task[None]"

        if driver_config.disable_discovery:
            # If discovery is disabled, just add the initial endpoint to the store
            async def init_connection() -> None:
                ready_timeout = getattr(self._driver_config, "discovery_request_timeout", 10)
                while not self._stopping:
                    ready_connection = Connection(self._driver_config.endpoint, self._driver_config)
                    try:
                        await ready_connection.connection_ready(ready_timeout=ready_timeout)
                    except asyncio.CancelledError:
                        try:
                            await ready_connection.close()
                        except Exception:
                            logger.debug("Failed to close cancelled initial connection", exc_info=True)
                        raise
                    except Exception:
                        logger.debug("Initial connection attempt failed", exc_info=True)
                        try:
                            await ready_connection.close()
                        except Exception:
                            logger.debug("Failed to close unsuccessful initial connection", exc_info=True)
                        if not self._stopping:
                            await asyncio.sleep(1)
                        continue

                    self._store.add(ready_connection)
                    return

            # Create and schedule the task to initialize the connection
            self._discovery_task = asyncio.get_event_loop().create_task(init_connection())
        else:
            # Start discovery as usual
            self._discovery = Discovery(self._store, self._driver_config)
            self._discovery_task = asyncio.get_event_loop().create_task(self._discovery.run())

    async def stop(self, timeout: int = 10) -> None:  # type: ignore[override]  # async override of sync method
        self._stopping = True
        if self._discovery:
            self._discovery.stop()
        await self._grpc_init.close()
        try:
            await asyncio.wait_for(self._discovery_task, timeout=timeout)
        except asyncio.TimeoutError:
            self._discovery_task.cancel()
            try:
                await self._discovery_task
            except asyncio.CancelledError:
                pass
        if self._discovery is None:
            await self._store.cleanup()
        self._stopped = True

    def _on_disconnected(self, connection: Connection) -> Callable[[], Any]:
        async def __wrapper__() -> None:
            # Without discovery, keep the only channel so gRPC can reconnect.
            if self._discovery:
                await connection.close()
                self._discovery.notify_disconnected()

        return __wrapper__

    def _pessimize_node(self, node_id: int) -> None:
        """Deprioritize the connection attached to the given YDB node."""
        if node_id <= 0:
            return

        connection = cast(Optional[Connection], self._store.get_connection_by_node_id(node_id))
        if connection is not None:
            asyncio.get_running_loop().create_task(self._on_disconnected(connection)())

    async def wait(self, timeout: Optional[float] = 7.0, fail_fast: bool = False) -> None:  # type: ignore[override]  # async override of sync method
        with create_ydb_span(SpanName.DRIVER_INITIALIZE, self._driver_config, kind="internal").attach_context():
            await self._store.get(fast_fail=fail_fast, wait_timeout=timeout if timeout is not None else 7.0)

    def discovery_debug_details(self) -> str:
        if self._discovery:
            return self._discovery.discovery_debug_details()
        return "Discovery is disabled, using only the initial endpoint"

    async def __aenter__(self) -> "ConnectionPool":
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.stop()

    async def __call__(
        self,
        request: Any,
        stub: Any,
        rpc_name: str,
        wrap_result: Optional[Callable[..., Any]] = None,
        settings: Optional["BaseRequestSettings"] = None,
        wrap_args: Tuple[Any, ...] = (),
        preferred_endpoint: Optional[EndpointKey] = None,
        fast_fail: bool = False,
    ) -> Any:
        if self._stopped:
            raise issues.Error("Driver was stopped")
        wait_timeout: float = settings.timeout if settings else 10  # type: ignore[assignment]
        try:
            connection = await self._store.get(preferred_endpoint, fast_fail=fast_fail, wait_timeout=wait_timeout)
        except BaseException:
            if self._discovery:
                self._discovery.notify_disconnected()
            raise

        res = await connection(
            request,
            stub,
            rpc_name,
            wrap_result,
            settings,
            wrap_args,
            self._on_disconnected(connection),
        )

        return res
