# -*- coding: utf-8 -*-
from __future__ import annotations

import contextlib
import logging
import threading
import random
import itertools
import typing
from typing import Callable, Any, ContextManager, Dict, List, Optional, Iterator
from . import connection as conn_impl, driver, issues, settings as settings_impl, _apis

try:
    from ydb.public.api.protos import ydb_discovery_pb2
    from ydb.public.api.protos import ydb_bridge_common_pb2
except ImportError:
    from contrib.ydb.public.api.protos import ydb_discovery_pb2
    from contrib.ydb.public.api.protos import ydb_bridge_common_pb2


logger = logging.getLogger(__name__)


class EndpointInfo(object):
    __slots__ = (
        "address",
        "endpoint",
        "location",
        "port",
        "ssl",
        "ipv4_addrs",
        "ipv6_addrs",
        "ssl_target_name_override",
        "node_id",
        "bridge_pile_name",
    )

    def __init__(self, endpoint_info: ydb_discovery_pb2.EndpointInfo):
        self.address = endpoint_info.address
        self.endpoint = "%s:%s" % (endpoint_info.address, endpoint_info.port)
        self.location = endpoint_info.location
        self.port = endpoint_info.port
        self.ssl = endpoint_info.ssl
        self.ipv4_addrs = tuple(endpoint_info.ip_v4)
        self.ipv6_addrs = tuple(endpoint_info.ip_v6)
        self.ssl_target_name_override = endpoint_info.ssl_target_name_override
        self.node_id = endpoint_info.node_id
        self.bridge_pile_name = endpoint_info.bridge_pile_name

    def endpoints_with_options(self) -> typing.Generator[typing.Tuple[str, conn_impl.EndpointOptions], None, None]:
        ssl_target_name_override = None
        if self.ssl:
            if self.ssl_target_name_override:
                ssl_target_name_override = self.ssl_target_name_override
            elif self.ipv6_addrs or self.ipv4_addrs:
                ssl_target_name_override = self.address

        endpoint_options = conn_impl.EndpointOptions(
            ssl_target_name_override=ssl_target_name_override,
            node_id=self.node_id,
            address=self.address,
            port=self.port,
            location=self.location,
        )

        if self.ipv6_addrs or self.ipv4_addrs:
            for ipv6addr in self.ipv6_addrs:
                yield ("ipv6:[%s]:%s" % (ipv6addr, self.port), endpoint_options)
            for ipv4addr in self.ipv4_addrs:
                yield ("ipv4:%s:%s" % (ipv4addr, self.port), endpoint_options)
        else:
            yield (self.endpoint, endpoint_options)

    def __str__(self):
        return "<Endpoint %s, location %s, ssl: %s>" % (
            self.endpoint,
            self.location,
            self.ssl,
        )

    def __repr__(self):
        return self.__str__()

    def __hash__(self):
        return hash((self.endpoint, self.node_id))

    def __eq__(self, other):
        if not isinstance(other, EndpointInfo):
            return NotImplemented
        return (self.endpoint, self.node_id) == (other.endpoint, other.node_id)


def _list_endpoints_request_factory(
    connection_params: driver.DriverConfig, snapshot_hash: bytes = b""
) -> _apis.ydb_discovery.ListEndpointsRequest:
    request = _apis.ydb_discovery.ListEndpointsRequest()
    request.database = connection_params.database or ""
    request.snapshot_hash = snapshot_hash
    return request


class DiscoveryResult(object):
    def __init__(
        self, self_location: str, endpoints: "list[EndpointInfo]", pile_states: Optional[Dict[str, int]] = None
    ):
        self.self_location = self_location
        self.snapshot_hash = b""
        self.endpoints = endpoints
        self.pile_states = pile_states or {}

    def _pile_priority(self, info: EndpointInfo) -> int:
        state = self.pile_states.get(info.bridge_pile_name)
        if state in (ydb_bridge_common_pb2.PileState.PRIMARY, ydb_bridge_common_pb2.PileState.PROMOTED):
            return 0
        if state == ydb_bridge_common_pb2.PileState.SYNCHRONIZED:
            return 1
        return 2

    def bridge_priorities(self, enabled: bool) -> Optional[Dict[str, int]]:
        if not enabled or not self.pile_states:
            return None
        priorities = {}
        for info in self.endpoints:
            priority = self._pile_priority(info)
            for endpoint, _ in info.endpoints_with_options():
                priorities[endpoint] = priority
        return priorities

    def __str__(self):
        return "DiscoveryResult <self_location: %s, endpoints %s>" % (
            self.self_location,
            self.endpoints,
        )

    def __repr__(self):
        return self.__str__()

    @classmethod
    def from_response(
        cls,
        rpc_state: conn_impl._RpcState,
        response: ydb_discovery_pb2.ListEndpointsResponse,
        use_all_nodes: bool = False,
        prefer_primary_pile: bool = False,
    ) -> DiscoveryResult:
        issues._process_response(response.operation)
        message = _apis.ydb_discovery.ListEndpointsResult()
        response.operation.result.Unpack(message)
        unique_local_set: set[EndpointInfo] = set()
        unique_different_set: set[EndpointInfo] = set()
        for info in message.endpoints:
            if info.location == message.self_location:
                unique_local_set.add(EndpointInfo(info))
            else:
                unique_different_set.add(EndpointInfo(info))

        endpoints = list(unique_local_set) + list(unique_different_set)
        result = cls(message.self_location, endpoints, {pile.pile_name: pile.state for pile in message.pile_states})
        result.snapshot_hash = message.snapshot_hash
        random.shuffle(endpoints)
        if prefer_primary_pile and result.pile_states:
            endpoints.sort(key=result._pile_priority)
        elif not use_all_nodes:
            endpoints.sort(key=lambda info: info.location != message.self_location)
        return result


class DiscoveryUnchanged(Exception):
    """The conditional discovery request reached its deadline."""


class DiscoveryEndpointsResolver(object):
    _lock: ContextManager[Any]  # Can be threading.Lock or _FakeLock in async subclass

    def __init__(self, driver_config: driver.DriverConfig):
        self.logger = logger.getChild(self.__class__.__name__)
        self._driver_config = driver_config
        self.snapshot_hash = b""
        self._base_discovery_interval = 60
        self._generation = 0
        self._cancel_poll: Optional[Callable[[], Any]] = None
        self._ready_timeout = getattr(self._driver_config, "discovery_request_timeout", 10)
        self._lock = threading.Lock()
        self._debug_details_history_size = 20
        self._debug_details_items: List[str] = []
        self._endpoints = []
        self._endpoints.append(driver_config.endpoint)
        self._endpoints.extend(driver_config.endpoints)
        random.shuffle(self._endpoints)
        self._endpoints_iter = itertools.cycle(self._endpoints)

    def discovery_interval(self) -> float:
        return (1 + random.random()) * self._base_discovery_interval

    def _request_settings(self, snapshot_hash: bytes) -> settings_impl.BaseRequestSettings:
        timeout = self.discovery_interval() if snapshot_hash else self._ready_timeout
        return settings_impl.BaseRequestSettings().with_timeout(timeout)

    def interrupt(self) -> None:
        with self._lock:
            self._generation += 1
            self.snapshot_hash = b""
            cancel = self._cancel_poll
            self._cancel_poll = None
        if cancel is not None:
            cancel()

    def _begin_request(self, cancel: Callable[[], Any]) -> tuple[int, bytes]:
        with self._lock:
            if self.snapshot_hash:
                self._cancel_poll = cancel
            return self._generation, self.snapshot_hash

    def _accept_snapshot(self, generation: int, sent: bytes, received: bytes) -> None:
        with self._lock:
            if generation == self._generation:
                self.snapshot_hash = received if received != sent else b""

    def _add_debug_details(self, message: str, *args):
        self.logger.debug(message, *args)
        message = message % args
        with self._lock:
            self._debug_details_items.append(message)
            if len(self._debug_details_items) > self._debug_details_history_size:
                self._debug_details_items.pop()

    def debug_details(self) -> str:
        """
        Returns last resolver errors as a debug string.
        """
        with self._lock:
            return "\n".join(self._debug_details_items)

    def resolve(self) -> Optional[DiscoveryResult]:
        with self.context_resolve() as result:
            return result

    @contextlib.contextmanager
    def context_resolve(self) -> Iterator[Optional[DiscoveryResult]]:
        self.logger.debug("Preparing initial endpoint to resolve endpoints")
        endpoint = next(self._endpoints_iter)
        initial = conn_impl.Connection.ready_factory(endpoint, self._driver_config, ready_timeout=self._ready_timeout)
        if initial is None:
            self._add_debug_details(
                'Failed to establish connection to YDB discovery endpoint: "%s". Check endpoint correctness.' % endpoint
            )
            yield None
            return

        self.logger.debug("Resolving endpoints for database %s", self._driver_config.database)
        generation, sent = self._begin_request(initial.destroy)
        try:
            resolved = initial(
                _list_endpoints_request_factory(self._driver_config, sent),
                _apis.DiscoveryService.Stub,
                _apis.DiscoveryService.ListEndpoints,
                DiscoveryResult.from_response,
                settings=self._request_settings(sent),
                wrap_args=(self._driver_config.use_all_nodes, self._driver_config.prefer_primary_pile),
            )

        except Exception as error:
            if sent and isinstance(error, issues.DeadlineExceed):
                initial.close()
                raise DiscoveryUnchanged from error
            self._add_debug_details("Discovery failed for %s at %s: %s", self._driver_config.database, endpoint, error)
            resolved = None
        finally:
            with self._lock:
                self._cancel_poll = None

        try:
            if resolved is not None:
                self._accept_snapshot(generation, sent, resolved.snapshot_hash)
                self._add_debug_details("Resolved endpoints for %s: %s", self._driver_config.database, resolved)
            yield resolved
        finally:
            initial.close()
