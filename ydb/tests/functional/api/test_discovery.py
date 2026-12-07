# -*- coding: utf-8 -*-
import abc
import six
import time
import logging

import grpc
import pytest
from hamcrest import assert_that, is_, not_

from ydb.public.api.grpc.draft.ydb_database_management_v1_pb2_grpc import DatabaseManagementServiceStub
from ydb.public.api.grpc.ydb_discovery_v1_pb2_grpc import DiscoveryServiceStub
from ydb.public.api.protos import ydb_discovery_pb2 as discovery
from ydb.public.api.protos.draft.ydb_database_management_pb2 import TriggerRediscoveryRequest
from ydb.public.api.protos.ydb_status_codes_pb2 import StatusIds
from ydb.tests.library.harness.kikimr_runner import KiKiMR
from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator
from ydb.tests.library.common import types
from ydb.tests.library.common.wait_for import retry_assertions, wait_for, wait_for_and_assert
from ydb.tests.oss.ydb_sdk_import import ydb


logger = logging.getLogger(__name__)


def wait_until_discovery_includes_all_slot_ports(
    cluster,
    resolver,
    timeout_seconds=30,
    step_seconds=0.5,
    message=None,
):
    """Wait until ListEndpoints returns every tenant slot gRPC port (handles board publish lag)."""
    required = {slot.grpc_port for slot in cluster.slots.values()}
    last_observed = {"ports": None, "debug_details": None}

    def capture_debug_details():
        debug_details_getter = getattr(resolver, "debug_details", None)
        if not callable(debug_details_getter):
            return
        try:
            last_observed["debug_details"] = debug_details_getter()
        except Exception as e:
            last_observed["debug_details"] = "debug_details() failed: %r" % (e,)

    def predicate():
        try:
            resolved = resolver.resolve()
            if resolved is None:
                last_observed["ports"] = None
                return False

            ports = sorted(endpoint.port for endpoint in resolved.endpoints)
            last_observed["ports"] = ports
            return required <= set(ports)
        finally:
            # Capture debug_details after resolve() so the failure message
            # reflects the most recent attempt (resolve() itself appends details).
            capture_debug_details()

    assert_that(
        wait_for(predicate, timeout_seconds=timeout_seconds, step_seconds=step_seconds),
        is_(True),
        message
        or (
            "ListEndpoints should include every tenant slot port; "
            "expected %s, last resolved %s, resolver details %r"
            % (sorted(required), last_observed["ports"], last_observed["debug_details"])
        ),
    )


class TestDiscoveryExtEndpoint(object):
    @classmethod
    def setup_class(cls):
        conf = KikimrConfigGenerator()
        cls.ext_port_1 = conf.port_allocator.get_node_port_allocator(0).ext_port
        cls.ext_port_2 = conf.port_allocator.get_node_port_allocator(1).ext_port
        conf.clone_grpc_as_ext_endpoint(cls.ext_port_1, "extserv1")
        conf.clone_grpc_as_ext_endpoint(cls.ext_port_2, "extserv2")
        cls.cluster = KiKiMR(
            configurator=conf
        )
        cls.cluster.start()
        cls.database_name = '/Root/database'
        cls.logger = logger.getChild(cls.__name__)
        cls.cluster.create_database(
            cls.database_name,
            storage_pool_units_count={
                'hdd': 1
            }
        )
        cls.cluster.register_and_start_slots(cls.database_name, count=2)
        cls.cluster.wait_tenant_up(cls.database_name)

    @classmethod
    def teardown_class(cls):
        if hasattr(cls, 'cluster'):
            cls.cluster.stop()

    def test_scenario(self):
        ext_port_1 = TestDiscoveryExtEndpoint.ext_port_1
        ext_port_2 = TestDiscoveryExtEndpoint.ext_port_2
        driver_config = ydb.DriverConfig(
            "%s:%s" % (self.cluster.nodes[1].host, self.cluster.nodes[1].port), self.database_name)
        resolver = ydb.DiscoveryEndpointsResolver(driver_config)
        driver = ydb.Driver(driver_config)
        driver.wait(timeout=10)

        wait_until_discovery_includes_all_slot_ports(
            self.cluster,
            resolver,
            message="ListEndpoints via default gRPC should include every tenant slot port; missing after wait",
        )

        endpoint_ports = [endpoint.port for endpoint in resolver.resolve().endpoints]
        # Discovery has been performed using default endpoint
        # but ext endpoint marked with label
        # such ext endpoint should not present in discovery
        assert_that(ext_port_1 not in endpoint_ports)
        assert_that(ext_port_2 not in endpoint_ports)

        for slot in self.cluster.slots.values():
            assert_that(slot.grpc_port in endpoint_ports)
            assert_that(slot.grpc_port != ext_port_1)
            assert_that(slot.grpc_port != ext_port_2)

        driver_config = ydb.DriverConfig(
            "%s:%s" % (self.cluster.nodes[1].host, ext_port_1), self.database_name)
        resolver = ydb.DiscoveryEndpointsResolver(driver_config)
        driver = ydb.Driver(driver_config)
        driver.wait(timeout=10)

        endpoint_ports = [endpoint.port for endpoint in resolver.resolve().endpoints]
        # Discovery has been performed using external endpoint with label
        # only endpoint with such label expected
        assert_that(ext_port_1 in endpoint_ports)
        assert_that(ext_port_2 not in endpoint_ports)

        for slot in self.cluster.slots.values():
            assert_that(slot.grpc_port not in endpoint_ports)

        # Just check again to cover discovery cache issue
        driver_config = ydb.DriverConfig(
            "%s:%s" % (self.cluster.nodes[1].host, ext_port_1), self.database_name)
        resolver = ydb.DiscoveryEndpointsResolver(driver_config)
        driver = ydb.Driver(driver_config)
        driver.wait(timeout=10)

        endpoint_ports = [endpoint.port for endpoint in resolver.resolve().endpoints]
        assert_that(ext_port_1 in endpoint_ports)
        assert_that(ext_port_2 not in endpoint_ports)

        for slot in self.cluster.slots.values():
            assert_that(slot.grpc_port not in endpoint_ports)

        # Repeat using other ext endpoint
        driver_config = ydb.DriverConfig(
            "%s:%s" % (self.cluster.nodes[1].host, ext_port_2), self.database_name)
        resolver = ydb.DiscoveryEndpointsResolver(driver_config)
        driver = ydb.Driver(driver_config)
        driver.wait(timeout=10)

        endpoint_ports = [endpoint.port for endpoint in resolver.resolve().endpoints]
        assert_that(ext_port_1 not in endpoint_ports)
        assert_that(ext_port_2 in endpoint_ports)

        for slot in self.cluster.slots.values():
            assert_that(slot.grpc_port not in endpoint_ports)


@six.add_metaclass(abc.ABCMeta)
class AbstractTestDiscoveryFaultInjection(object):
    @classmethod
    def setup_class(cls):
        cls.cluster = KiKiMR()
        cls.cluster.start()
        cls.database_name = '/Root/database'
        cls.logger = logger.getChild(cls.__name__)
        cls.cluster.create_database(
            cls.database_name,
            storage_pool_units_count={
                'hdd': 1
            }
        )
        cls.cluster.register_and_start_slots(cls.database_name, count=2)
        cls.cluster.wait_tenant_up(cls.database_name)

    @classmethod
    def teardown_class(cls):
        if hasattr(cls, 'cluster'):
            cls.cluster.stop()

    @abc.abstractproperty
    def fault_injection_name(self):
        pass

    @abc.abstractmethod
    def inject_fault(self, slot):
        pass

    @abc.abstractmethod
    def extract_fault(self, slot):
        pass

    def test_scenario(self):
        driver_config = ydb.DriverConfig(
            "%s:%s" % (self.cluster.nodes[1].host, self.cluster.nodes[1].port), self.database_name)
        resolver = ydb.DiscoveryEndpointsResolver(driver_config)
        driver = ydb.Driver(driver_config)
        driver.wait(timeout=10)

        wait_until_discovery_includes_all_slot_ports(
            self.cluster,
            resolver,
            message="ListEndpoints should include every tenant slot before fault injection",
        )

        initial_ports = [endpoint.port for endpoint in resolver.resolve().endpoints]
        initial_ports = initial_ports[:1]

        for slot in self.cluster.slots.values():
            if slot.grpc_port in initial_ports:
                self.inject_fault(slot)
                self.logger.info(
                    "Injected fault, slot with gRPC port: %s" % slot.grpc_port
                )

        for _ in range(10):
            try:
                session = driver.table_client.session().create()
            except Exception:
                pass

        self.logger.info("Waiting for slot to move")
        moved = False
        while not moved:
            resolv = resolver.resolve()

            if resolv is None:
                time.sleep(3)
                continue

            for endpoint in resolv.endpoints:
                if endpoint.port not in initial_ports:
                    moved = True

            if not moved:
                self.logger.debug("No additional endpoints for database")
                time.sleep(3)

        driver._discovery_thread.execute_discovery()
        driver._discovery_thread.execute_discovery()
        for slot in self.cluster.slots.values():
            if slot.grpc_port in initial_ports:
                self.extract_fault(slot)
                self.logger.info("Extracted fault, slot with gRPC port: %s" % slot.grpc_port)

        last_recovery_error = {"exception": None}

        def prepare_select_one_succeeds():
            session = None
            try:
                session = driver.table_client.session().create()
                session.prepare('select 1')
                return True
            except Exception as e:
                last_recovery_error["exception"] = e
                return False
            finally:
                if session is not None:
                    try:
                        session.delete()
                    except Exception:
                        pass

        assert_that(
            wait_for(prepare_select_one_succeeds, timeout_seconds=120, step_seconds=1.0),
            is_(True),
            "Database did not recover after fault extraction (prepare select 1); last error: %r"
            % (last_recovery_error["exception"],),
        )

        # ensure zero errors once healthy
        for _ in range(9):
            session = driver.table_client.session().create()
            try:
                session.prepare('select 1')
            finally:
                try:
                    session.delete()
                except Exception:
                    pass


class TestDiscoveryFaultInjectionSlotStop(AbstractTestDiscoveryFaultInjection):
    def inject_fault(self, slot):
        slot.stop()

    def extract_fault(self, slot):
        slot.start()

    @property
    def fault_injection_name(self):
        return 'slot_stop'


class TestMirror3DCDiscovery(object):
    @classmethod
    def setup_class(cls):
        cls.cluster = KiKiMR(KikimrConfigGenerator(
            erasure=types.Erasure.MIRROR_3_DC, use_in_memory_pdisks=False,
            use_self_management=True, use_config_store=True, separate_node_configs=True, simple_config=True,
            extra_grpc_services=["database_management"],
        ))
        # Distconf generates the Board at bootstrap on this cluster.
        cls.cluster.config.yaml_config["feature_flags"] = {"enable_discovery_long_polling": True}
        cls.cluster.start()

    @classmethod
    def teardown_class(cls):
        if hasattr(cls, 'cluster'):
            cls.cluster.stop()

    def test_mirror3dc_discovery_logic(self):
        driver_config = ydb.DriverConfig(
            "%s:%s" % (self.cluster.nodes[1].host, self.cluster.nodes[1].port), '/Root', use_all_nodes=False)
        driver = ydb.Driver(driver_config)
        driver.wait(timeout=10)

        def wait_for_all_connections(stage):
            # Periodic discovery in older SDKs can take up to 120 seconds between rounds.
            wait_for_and_assert(lambda: driver._store.size, is_(9), message=stage, timeout_seconds=180)

        wait_for_all_connections("Initial discovery")

        def ensure_locality(step_name):
            self_location_ports = [self.cluster.nodes[idx].grpc_port for idx in range(1, 10, 3)]
            for iteration_id in range(100):
                connection = driver._store.get()

                self_location = False
                for port in self_location_ports:
                    if str(port) in connection.endpoint:
                        self_location = True

                assert_that(
                    self_location,
                    is_(True),
                    "%s, iteration id %d: expected endpoint with ports %s, but actual is %s" % (
                        step_name,
                        iteration_id,
                        str(self_location_ports),
                        connection.endpoint
                    )
                )

        ensure_locality("Initial discovery")

        for idx in range(1, 10, 3):
            self.cluster.nodes[idx].stop()

        for _ in range(6):
            try:
                driver.table_client.session().create()
            except Exception:
                continue

        for _ in range(100):
            connection = driver._store.get()

            assert_that(
                connection,
                is_(
                    not_(
                        None
                    )
                )
            )

        for idx in range(1, 10, 3):
            self.cluster.nodes[idx].start()

        wait_for_all_connections("Discovery after local nodes restart")

        ensure_locality("Test finish")

    def test_long_poll(self, request):
        nodes = self.cluster.nodes
        ports = {node.grpc_port for node in nodes.values()}
        query = discovery.ListEndpointsRequest(database="/Root")

        def snapshot(reply, expected_ports):
            result = discovery.ListEndpointsResult()
            assert reply.operation.result.Unpack(result), reply.operation
            assert result.snapshot_hash
            assert {ep.port for ep in result.endpoints} == expected_ports
            return result

        with grpc.insecure_channel(nodes[1].endpoint) as local, grpc.insecure_channel(nodes[2].endpoint) as remote:
            first_rpc = DiscoveryServiceStub(local).ListEndpoints
            discover = DiscoveryServiceStub(remote).ListEndpoints
            first = retry_assertions(lambda: snapshot(first_rpc(query, timeout=5), ports))
            peer = retry_assertions(lambda: snapshot(discover(query, timeout=5), ports))
            assert trigger_rediscovery(local, "/Root", "root@builtin") == StatusIds.UNSUPPORTED
            assert first.self_location != peer.self_location
            assert first.snapshot_hash == peer.snapshot_hash
            query.snapshot_hash = first.snapshot_hash
            with pytest.raises(grpc.RpcError) as expired:
                discover(query, timeout=1)
            assert expired.value.code() == grpc.StatusCode.DEADLINE_EXCEEDED

            pending = discover.future(query, timeout=30)
            with pytest.raises(grpc.FutureTimeoutError):
                pending.result(timeout=0.25)
            request.addfinalizer(nodes[3].start)
            nodes[3].stop()
            changed = snapshot(pending.result(), ports - {nodes[3].grpc_port})
            assert changed.snapshot_hash != first.snapshot_hash


def trigger_rediscovery(channel, database, user):
    metadata = [("x-ydb-database", database)]
    if user:
        metadata.append(("x-ydb-auth-ticket", user))
    return DatabaseManagementServiceStub(channel).TriggerRediscovery(
        TriggerRediscoveryRequest(), metadata=metadata, timeout=10).operation.status


def test_serverless_rediscovery(request):
    admin, owner = "root@builtin", "owner@builtin"
    cluster = KiKiMR(KikimrConfigGenerator(
        nodes=3, extra_feature_flags=["enable_discovery_long_polling"],
        extra_grpc_services=["database_management"], default_clusteradmin=admin,
    ))
    request.addfinalizer(cluster.stop)
    cluster.start()
    hostel = cluster.create_hostel_database("/Root/shared", {"hdd": 1}, token=admin)
    slots = cluster.register_and_start_slots(hostel)
    target = cluster.create_serverless_database("/Root/first", hostel, token=admin)
    sibling = cluster.create_serverless_database("/Root/second", hostel, token=admin)
    endpoint = cluster.nodes[1].endpoint
    with ydb.Driver(endpoint=endpoint, database=target, credentials=ydb.AuthTokenCredentials(admin)) as driver:
        driver.wait(timeout=30)
        driver.scheme_client.modify_permissions(target, ydb.ModifyPermissionsSettings().change_owner(owner))

    def park(channel, database):
        rpc = DiscoveryServiceStub(channel).ListEndpoints
        query = discovery.ListEndpointsRequest(database=database)
        result = discovery.ListEndpointsResult()
        assert rpc(query, timeout=5).operation.result.Unpack(result)
        assert result.snapshot_hash and {ep.port for ep in result.endpoints} == {s.grpc_port for s in slots}
        query.snapshot_hash = result.snapshot_hash
        poll = rpc.future(query, timeout=180)
        # A cold watch can request a fresh snapshot until it establishes quorum.
        time.sleep(0.25)
        assert not poll.done(), poll.result().operation
        return poll

    with grpc.insecure_channel(endpoint) as static, grpc.insecure_channel(slots[0].endpoint) as dynamic:
        polls = [retry_assertions(lambda ch=channel: park(ch, target)) for channel in (static, dynamic)]
        other = retry_assertions(lambda: park(dynamic, sibling))
        for user in (None, owner):
            assert trigger_rediscovery(static, sibling, user) == StatusIds.UNAUTHORIZED
        assert trigger_rediscovery(dynamic, target, admin) == StatusIds.UNSUPPORTED
        assert all(not poll.done() for poll in polls)
        assert trigger_rediscovery(static, target, owner) == StatusIds.SUCCESS
        assert all(poll.result(timeout=10).operation.status == StatusIds.ABORTED for poll in polls)
        assert retry_assertions(lambda: park(dynamic, target)).cancel()
        assert not other.done()
        assert trigger_rediscovery(static, sibling, admin) == StatusIds.SUCCESS
        assert other.result(timeout=10).operation.status == StatusIds.ABORTED
