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
from ydb.public.api.protos.draft.ydb_database_management_pb2 import TriggerRediscoveryRequest, TriggerRediscoveryResult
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
            extra_feature_flags=["enable_discovery_long_polling"],
        ))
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


def test_trigger_rediscovery_is_local_to_node_and_database(request):
    admin = "root@builtin"
    owner = "owner@builtin"
    cluster = KiKiMR(KikimrConfigGenerator(
        nodes=1, erasure=types.Erasure.NONE,
        extra_feature_flags=["enable_discovery_long_polling"],
        extra_grpc_services=["database_management"], default_clusteradmin=admin,
        default_user_sid=admin,
    ))
    request.addfinalizer(cluster.stop)
    cluster.start()
    shared = "/Root/shared"
    cluster.create_hostel_database(shared, {"hdd": 1}, token=admin)
    slot, = cluster.register_and_start_slots(shared, count=1)
    cluster.wait_tenant_up(shared, token=admin)
    target = cluster.create_serverless_database("/Root/first", shared, token=admin)
    other = cluster.create_serverless_database("/Root/second", shared, token=admin)
    with ydb.Driver(ydb.DriverConfig(cluster.nodes[1].endpoint, "/Root", auth_token=admin)) as driver:
        driver.wait(timeout=10)
        driver.scheme_client.modify_permissions(other, ydb.ModifyPermissionsSettings().change_owner(owner))

    def snapshot(stub, database, expected_port=slot.grpc_port):
        result = discovery.ListEndpointsResult()
        reply = stub.ListEndpoints(discovery.ListEndpointsRequest(database=database), timeout=5)
        assert reply.operation.result.Unpack(result), reply.operation
        assert {ep.port for ep in result.endpoints} == {expected_port}
        assert result.snapshot_hash
        return result

    def poll(stub, database, expected_port=slot.grpc_port, metadata=()):
        current = retry_assertions(lambda: snapshot(stub, database, expected_port))
        query = discovery.ListEndpointsRequest(database=database, snapshot_hash=current.snapshot_hash)
        return stub.ListEndpoints.future(query, timeout=30, metadata=metadata)

    def trigger(channel, database, user=admin, **operation_params):
        metadata = [("x-ydb-database", database)]
        if user is not None:
            metadata.append(("x-ydb-auth-ticket", user))
        return DatabaseManagementServiceStub(channel).TriggerRediscovery(
            TriggerRediscoveryRequest(operation_params=operation_params), timeout=10, metadata=metadata,
        ).operation

    with grpc.insecure_channel(cluster.nodes[1].endpoint) as static, grpc.insecure_channel(slot.endpoint) as dynamic:
        local = DiscoveryServiceStub(static)
        remote = DiscoveryServiceStub(dynamic)
        local_polls = [poll(local, target), poll(local, target, metadata=(("x-ydb-auth-ticket", admin),))]
        other_db = poll(local, other)
        other_node = poll(remote, target)
        root_on_slot = poll(remote, "/Root", cluster.nodes[1].grpc_port)
        assert trigger(static, target, None).status == StatusIds.UNAUTHORIZED
        assert trigger(static, target, owner).status == StatusIds.UNAUTHORIZED
        assert trigger(dynamic, "/Root", "reader@builtin").status == StatusIds.UNAUTHORIZED
        assert trigger(static, target, cancel_after={"seconds": 1}).status == StatusIds.UNSUPPORTED
        for pending in [*local_polls, other_db, other_node, root_on_slot]:
            with pytest.raises(grpc.FutureTimeoutError):
                pending.result(timeout=0.25)

        completed = trigger(static, target, operation_timeout={"seconds": 10})
        assert completed.status == StatusIds.SUCCESS, completed
        result = TriggerRediscoveryResult()
        assert completed.result.Unpack(result)
        assert result.node_id == 1
        for pending in local_polls:
            assert pending.result(timeout=5).operation.status == StatusIds.ABORTED
        assert trigger(static, target).status == StatusIds.SUCCESS
        snapshot(local, target)
        for pending in [other_db, other_node]:
            with pytest.raises(grpc.FutureTimeoutError):
                pending.result(timeout=0.25)

        assert trigger(dynamic, target).status == StatusIds.SUCCESS
        assert other_node.result(timeout=5).operation.status == StatusIds.ABORTED
        assert trigger(dynamic, "/Root").status == StatusIds.SUCCESS
        assert root_on_slot.result(timeout=5).operation.status == StatusIds.ABORTED
        wait_for_and_assert(lambda: trigger(static, other, owner).status, is_(StatusIds.SUCCESS), timeout_seconds=10)
        assert other_db.result(timeout=5).operation.status == StatusIds.ABORTED
