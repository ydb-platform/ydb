# -*- coding: utf-8 -*-
import base64
import copy
import json
import logging
from contextlib import ExitStack
import yaml
import tempfile
import os
import socket
import requests
from hamcrest import assert_that
import time
import pytest
import functools
import yatest.common

from ydb.tests.library.common.types import Erasure
from ydb.tests.library.common.wait_for import retry_assertions, wait_for
import ydb.tests.library.common.cms as cms
from ydb.tests.library.clients.kikimr_http_client import SwaggerClient
from ydb.tests.library.clients.kikimr_dynconfig_client import DynConfigClient
from ydb.tests.library.harness.kikimr_runner import KiKiMR
from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator
from ydb.tests.library.kv.helpers import create_kv_tablets_and_wait_for_start
from ydb.public.api.protos.ydb_status_codes_pb2 import StatusIds
from ydb.tests.library.harness.util import LogLevels

from test_config_with_metadata import check_replace_config_unknown_fields, fetch_config

import ydb.public.api.protos.ydb_config_pb2 as config
from ydb.tests.oss.ydb_sdk_import import ydb

logger = logging.getLogger(__name__)


def value_for(key, tablet_id):
    return "Value: <key = {key}, tablet_id = {tablet_id}>".format(
        key=key, tablet_id=tablet_id)


def bump_config_version(config_dict):
    config_dict["metadata"]["version"] = config_dict["metadata"].get("version", 0) + 1
    return config_dict["metadata"]["version"]


class DistConfKiKiMRTest(object):
    erasure = Erasure.BLOCK_4_2
    use_config_store = True
    separate_node_configs = True
    nodes_count = 0
    protected_mode = False
    metadata_section = {
        "kind": "MainConfig",
        "version": 0,
        "cluster": "",
    }
    console_node = 3

    @classmethod
    def _setup_cluster(cls, *, pin_bsc_to_console=False):
        if cls.nodes_count == 0:
            cls.nodes_count = 8 if cls.erasure == Erasure.BLOCK_4_2 else 9
        log_configs = {
            'BOARD_LOOKUP': LogLevels.DEBUG,
            'BS_NODE': LogLevels.DEBUG,
            # 'GRPC_SERVER': LogLevels.DEBUG,
            # 'GRPC_PROXY': LogLevels.DEBUG,
            # 'TX_PROXY': LogLevels.DEBUG,
            # 'TICKET_PARSER': LogLevels.DEBUG,
        }
        system_tablets = {
            "console": [
                {
                    "info": {"tablet_id": 72057594037936131},
                    "node": [cls.console_node]
                }
            ],
        }
        if pin_bsc_to_console:
            system_tablets["flat_bs_controller"] = [
                {"info": {"tablet_id": 72057594037932033}, "node": [cls.console_node]}
            ]
        cls.configurator = KikimrConfigGenerator(
            cls.erasure,
            nodes=cls.nodes_count,
            use_in_memory_pdisks=False,
            use_config_store=cls.use_config_store,
            metadata_section=cls.metadata_section,
            separate_node_configs=cls.separate_node_configs,
            simple_config=True,
            use_self_management=True,
            protected_mode=cls.protected_mode,
            extra_grpc_services=['config'],
            additional_log_configs=log_configs,
            system_tablets=system_tablets)

        if cls.protected_mode:
            node_sid = 'dynamic-nodes@cert'
            security = cls.configurator.yaml_config['security_config']
            security['register_dynamic_node_allowed_sids'] = [node_sid]
            # The harness bootstraps the cluster with the certificate before obtaining the root token.
            security['bootstrap_allowed_sids'] = security['bootstrap_allowed_sids'] + [node_sid]
            definitions = cls.configurator.yaml_config['client_certificate_authorization']['client_certificate_definitions']
            definitions[0]['member_groups'] = [node_sid]

        cls.cluster = KiKiMR(configurator=cls.configurator)
        cls.cluster.start()

        if not cls.protected_mode:
            cms.request_increase_ratio_limit(cls.cluster.client)
        host = cls.cluster.nodes[1].host
        grpc_port = cls.cluster.nodes[1].grpc_port
        cls.swagger_client = SwaggerClient(host, cls.cluster.nodes[1].mon_port)
        cls.dynconfig_client = DynConfigClient(host, grpc_port)

    @classmethod
    def _teardown_cluster(cls):
        if hasattr(cls, "cluster") and cls.cluster is not None:
            cls.cluster.stop()
        cls.cluster = None
        cls.swagger_client = None
        cls.dynconfig_client = None

    @classmethod
    def setup_class(cls):
        cls._setup_cluster()

    @classmethod
    def teardown_class(cls):
        cls._teardown_cluster()

    def check_kikimr_is_operational(self, table_path, tablet_ids):
        for partition_id, tablet_id in enumerate(tablet_ids):
            write_resp = self.cluster.kv_client.kv_write(
                table_path, partition_id, "key", value_for("key", tablet_id)
            )
            logger.debug(f"write_resp: {write_resp}")
            assert_that(write_resp.operation.status == StatusIds.SUCCESS)

            read_resp = self.cluster.kv_client.kv_read(
                table_path, partition_id, "key"
            )
            logger.debug(f"read_resp: {read_resp}")
            assert_that(read_resp.operation.status == StatusIds.SUCCESS)


class TestKiKiMRDistConfBasic(DistConfKiKiMRTest):
    @classmethod
    def setup_class(cls):
        pass

    @classmethod
    def teardown_class(cls):
        pass

    @pytest.fixture(autouse=True, scope="function")
    def setup(self, request):
        type(self)._setup_cluster(**getattr(request, "param", {}))
        yield
        type(self)._teardown_cluster()

    def test_cluster_is_operational_with_distconf(self):
        table_path = '/Root/mydb/mytable_with_metadata'
        number_of_tablets = 5
        tablet_ids = create_kv_tablets_and_wait_for_start(
            self.cluster.client,
            self.cluster.kv_client,
            self.swagger_client,
            number_of_tablets,
            table_path,
            timeout_seconds=3
        )
        self.check_kikimr_is_operational(table_path, tablet_ids)

    @pytest.mark.parametrize("target_kind", ["root", "direct"], ids=["root", "direct-bound"])
    def test_replace_static_node_fqdn(self, target_kind):
        target_node_id = None

        def find_target_node():
            nonlocal target_node_id
            for node in self.cluster.nodes.values():
                try:
                    response = requests.get(
                        f"http://{node.host}:{node.mon_port}/actors/nodewarden",
                        params={"page": "distconf", "json": ""},
                        timeout=2,
                    )
                    response.raise_for_status()
                    state = response.json()
                    if state["scepter"] is None:
                        continue
                    if target_kind == "root":
                        target_node_id = state["self_node_id"]
                        return True
                    if state["direct_bound_nodes"]:
                        target_node_id = state["direct_bound_nodes"][0]["node_id"]
                        return True
                except (KeyError, ValueError, requests.RequestException):
                    pass
            return False

        assert_that(wait_for(find_target_node, timeout_seconds=60))
        target_node = self.cluster.nodes[target_node_id]
        observer_node = next(
            node for node_id, node in self.cluster.nodes.items()
            if node_id != target_node_id
        )
        observer_swagger_client = SwaggerClient(observer_node.host, observer_node.mon_port)
        new_fqdn = socket.getfqdn().lower()

        fetched_config = yaml.safe_load(fetch_config(self.cluster.config_client))
        hosts = fetched_config["config"]["hosts"]
        target_host_index = next(
            index for index, host in enumerate(hosts)
            if host["port"] == target_node.ic_port
        )
        target_host = hosts[target_host_index]

        assert_that(target_host["port"] == target_node.ic_port)
        assert_that("node_id" not in target_host)
        assert_that(target_host["host"] != new_fqdn)
        socket.getaddrinfo(new_fqdn, target_node.ic_port)

        pdisk_info = observer_swagger_client.pdisk_info(target_node_id)
        pdisks_before_restart = {
            (pdisk["PDiskId"], pdisk["Path"], pdisk["Guid"])
            for pdisk in pdisk_info["PDiskStateInfo"]
        }
        assert_that(pdisks_before_restart)

        target_host["host"] = new_fqdn
        expected_version = bump_config_version(fetched_config)
        replace_config_response = self.cluster.config_client.replace_config(yaml.dump(fetched_config))
        logger.debug(f"replace_config_response: {replace_config_response}")
        assert_that(replace_config_response.operation.status == StatusIds.SUCCESS)

        def config_is_applied_to_target_node():
            try:
                node_config = target_node.read_node_config()
                node_host = node_config["config"]["hosts"][target_host_index]
                return (
                    node_config["metadata"]["version"] == expected_version
                    and node_host["host"] == new_fqdn
                    and "node_id" not in node_host
                )
            except (KeyError, OSError, TypeError, yaml.YAMLError):
                return False

        assert_that(wait_for(config_is_applied_to_target_node, timeout_seconds=60))

        target_node.stop()
        target_node.enable_node_id_auto_detection()
        target_node.start()

        def node_reconnected_with_new_fqdn():
            try:
                node_info = next(
                    node for node in observer_swagger_client.nodes_info()["Nodes"]
                    if node["NodeId"] == target_node_id
                )
                system_state = node_info["SystemState"]
                return (
                    not node_info.get("Disconnected", False)
                    and system_state["Host"].lower() == new_fqdn
                    and system_state["SystemState"] == "Green"
                )
            except (KeyError, StopIteration):
                return False

        assert_that(wait_for(node_reconnected_with_new_fqdn, timeout_seconds=120))

        def pdisks_reconnected_to_same_node():
            try:
                pdisk_info = observer_swagger_client.pdisk_info(target_node_id)
                pdisks = {
                    (pdisk["PDiskId"], pdisk["Path"], pdisk["Guid"])
                    for pdisk in pdisk_info["PDiskStateInfo"]
                }
                return pdisks == pdisks_before_restart
            except KeyError:
                return False

        assert_that(wait_for(pdisks_reconnected_to_same_node, timeout_seconds=120))

    def test_cluster_expand_with_distconf(self):
        table_path = '/Root/mydb/mytable_with_expand'
        number_of_tablets = 5

        tablet_ids = create_kv_tablets_and_wait_for_start(
            self.cluster.client,
            self.cluster.kv_client,
            self.swagger_client,
            number_of_tablets,
            table_path,
            timeout_seconds=3
        )

        current_node_ids = list(self.cluster.nodes.keys())
        expected_new_node_id = max(current_node_ids) + 1

        node_port_allocator = self.configurator.port_allocator.get_node_port_allocator(expected_new_node_id)

        fetched_config = fetch_config(self.cluster.config_client)
        dumped_fetched_config = yaml.safe_load(fetched_config)
        config_section = dumped_fetched_config["config"]

        # create new pdisk
        tmp_file = tempfile.NamedTemporaryFile(prefix="pdisk{}".format(1), suffix=".data",
                                               dir=None)
        pdisk_path = tmp_file.name

        # add new host config
        host_config_id = len(config_section["host_configs"]) + 1
        config_section["host_configs"].append({
            "drive": [
                {
                    "path": pdisk_path,
                    "type": "ROT"
                }
            ],
            "host_config_id": host_config_id,
        })

        # add new node in hosts
        config_section["hosts"].append({
            "host_config_id": host_config_id,
            "host": "localhost",
            "port": node_port_allocator.ic_port,
        })
        self.configurator.full_config = dumped_fetched_config

        # prepare new node
        new_node = self.cluster.prepare_node(self.configurator)
        new_node.format_pdisk(pdisk_path, self.configurator.static_pdisk_size)
        bump_config_version(dumped_fetched_config)

        # replace config
        replace_config_response = self.cluster.config_client.replace_config(yaml.dump(dumped_fetched_config))
        logger.debug(f"replace_config_response: {replace_config_response}")
        assert_that(replace_config_response.operation.status == StatusIds.SUCCESS)
        time.sleep(5)

        # start new node
        new_node.start()

        self.check_kikimr_is_operational(table_path, tablet_ids)

        time.sleep(5)

        try:
            pdisk_info = self.swagger_client.pdisk_info(new_node.node_id)

            pdisks_list = pdisk_info['PDiskStateInfo']

            found_pdisk_in_viewer = False
            for pdisk_entry in pdisks_list:
                node_id_in_entry = pdisk_entry.get('NodeId')
                path_in_entry = pdisk_entry.get('Path')
                state_in_entry = pdisk_entry.get('State')

                if node_id_in_entry == new_node.node_id and path_in_entry == pdisk_path:
                    logger.info(f"Found matching PDisk in viewer: NodeId={node_id_in_entry}, Path={path_in_entry}, State={state_in_entry}")
                    found_pdisk_in_viewer = True
                    break
        except Exception as e:
            logger.error(f"Viewer API check failed: {e}", exc_info=True)
            if 'pdisk_info' in locals():
                logger.error(f"Viewer API response content: {pdisk_info}")
            raise

    def test_dynamic_node_start_with_seed_nodes(self, request):
        database_path = os.path.join('/', self.cluster.domain_name, 'dyn_seed_db')
        try:
            self.cluster.remove_database(database_path)
        except Exception:
            pass
        self.cluster.create_database(database_path, storage_pool_units_count={'rot': 1}, timeout_seconds=60)

        endpoint = f"{self.cluster.nodes[1].host}:{self.cluster.nodes[1].grpc_port}"
        clients = ExitStack()
        request.addfinalizer(clients.close)
        driver = clients.enter_context(ydb.Driver(ydb.DriverConfig(endpoint, database_path)))
        pool = clients.enter_context(ydb.SessionPool(driver))

        def create_table(num, session):
            session.execute_scheme(
                f"""
                create table `{database_path}/t{num}` (
                    id Uint64,
                    primary key(id)
                );
                """
            )

        initial_slots = self.cluster.register_and_start_slots(database_path, count=1)
        self.cluster.wait_tenant_up(database_path)
        pool.retry_operation_sync(functools.partial(create_table, 1))

        initial_slots[0].stop()

        self.cluster.nodes[self.console_node].stop()

        seed_nodes = [f"grpc://localhost:{node.grpc_port}" for _, node in self.cluster.nodes.items() if node.node_id != self.console_node]
        seed_nodes_file = tempfile.NamedTemporaryFile(mode='w', prefix='seed_nodes_', suffix='.yaml', delete=False)
        try:
            yaml.dump(seed_nodes, seed_nodes_file)
            seed_nodes_file.close()

            # start with seed nodes
            initial_slots[0].set_seed_nodes_file(seed_nodes_file.name)
            initial_slots[0].start()

            pool.retry_operation_sync(functools.partial(create_table, 2))

            def alter_table(num, session):
                session.execute_scheme(
                    f"""
                    alter table `{database_path}/t{num}` add column value Utf8;
                    """
                )

            def describe_table(num, session):
                return session.describe_table(f"{database_path}/t{num}")

            def upsert_table(num, session):
                session.transaction().execute(
                    f"upsert into `{database_path}/t{num}` (id) values (1);",
                    commit_tx=True,
                )

            def select_table(num, session):
                session.transaction().execute(
                    f"select id from `{database_path}/t{num}`;",
                    commit_tx=True,
                )

            for num in [1, 2]:
                pool.retry_operation_sync(functools.partial(alter_table, num))
                desc = pool.retry_operation_sync(functools.partial(describe_table, num))
                assert any(c.name == 'value' for c in desc.columns)
                pool.retry_operation_sync(functools.partial(upsert_table, num))
                pool.retry_operation_sync(functools.partial(select_table, num))
        except Exception:
            assert False, 'Query unexpectedly failed with dynamic slots'
        finally:
            try:
                clients.close()
            finally:
                try:
                    self.cluster.remove_database(database_path)
                except Exception:
                    pass
                if os.path.exists(seed_nodes_file.name):
                    try:
                        os.unlink(seed_nodes_file.name)
                    except Exception:
                        pass

    def test_cluster_expand_with_seed_nodes(self):
        table_path = '/Root/mydb/mytable_with_seed_nodes'
        number_of_tablets = 5

        tablet_ids = create_kv_tablets_and_wait_for_start(
            self.cluster.client,
            self.cluster.kv_client,
            self.swagger_client,
            number_of_tablets,
            table_path,
            timeout_seconds=3
        )

        current_node_ids = list(self.cluster.nodes.keys())
        expected_new_node_id = max(current_node_ids) + 1

        node_port_allocator = self.configurator.port_allocator.get_node_port_allocator(expected_new_node_id)

        fetched_config = fetch_config(self.cluster.config_client)
        dumped_fetched_config = yaml.safe_load(fetched_config)
        config_section = dumped_fetched_config["config"]

        # create new pdisk
        tmp_file = tempfile.NamedTemporaryFile(prefix="pdisk{}".format(1), suffix=".data",
                                               dir=None)
        pdisk_path = tmp_file.name

        # add new host config
        host_config_id = len(config_section["host_configs"]) + 1
        config_section["host_configs"].append({
            "drive": [
                {
                    "path": pdisk_path,
                    "type": "ROT"
                }
            ],
            "host_config_id": host_config_id,
        })

        # add new node in hosts
        hostname = socket.gethostname().lower()
        config_section["hosts"].append({
            "host_config_id": host_config_id,
            "host": hostname,
            "port": node_port_allocator.ic_port,
        })
        self.configurator.full_config = dumped_fetched_config

        # prepare seed nodes file
        seed_nodes = []
        for node_id, node in self.cluster.nodes.items():
            seed_nodes.append(f"grpc://localhost:{node.grpc_port}")

        # create temporary seed nodes file
        seed_nodes_file = tempfile.NamedTemporaryFile(mode='w', prefix="seed_nodes_", suffix=".yaml", delete=False)
        yaml.dump(seed_nodes, seed_nodes_file)
        seed_nodes_file.close()

        # prepare new node
        new_node = self.cluster.prepare_node(self.configurator, seed_nodes_file.name)
        new_node.format_pdisk(pdisk_path, self.configurator.static_pdisk_size)
        bump_config_version(dumped_fetched_config)

        # replace config
        replace_config_response = self.cluster.config_client.replace_config(yaml.dump(dumped_fetched_config))
        logger.debug(f"replace_config_response: {replace_config_response}")
        assert_that(replace_config_response.operation.status == StatusIds.SUCCESS)

        # wait for config to propagate to all nodes
        time.sleep(5)

        # start new node
        new_node.start()

        self.check_kikimr_is_operational(table_path, tablet_ids)

        time.sleep(5)

        try:
            pdisk_info = self.swagger_client.pdisk_info(new_node.node_id)

            pdisks_list = pdisk_info.get('PDiskStateInfo', [])

            found_pdisk_in_viewer = False
            for pdisk_entry in pdisks_list:
                node_id_in_entry = pdisk_entry.get('NodeId')
                path_in_entry = pdisk_entry.get('Path')
                state_in_entry = pdisk_entry.get('State')

                if node_id_in_entry == new_node.node_id and path_in_entry == pdisk_path:
                    logger.info(f"Found matching PDisk in viewer: NodeId={node_id_in_entry}, Path={path_in_entry}, State={state_in_entry}")
                    found_pdisk_in_viewer = True
                    break
        except Exception as e:
            logger.error(f"Viewer API check failed: {e}", exc_info=True)
            if 'pdisk_info' in locals():
                logger.error(f"Viewer API response content: {pdisk_info}")
            raise
        finally:
            if os.path.exists(seed_nodes_file.name):
                os.unlink(seed_nodes_file.name)

    def test_invalid_host_config_id(self):
        fetched_config = fetch_config(self.cluster.config_client)
        dumped_fetched_config = yaml.safe_load(fetched_config)

        # replace config with invalid host config id
        bump_config_version(dumped_fetched_config)
        dumped_fetched_config["config"]["host_configs"][0]["host_config_id"] = 1000
        replace_config_response = self.cluster.config_client.replace_config(yaml.dump(dumped_fetched_config))
        logger.debug(f"replace_config_response: {replace_config_response}")
        assert_that(replace_config_response.operation.status == StatusIds.INTERNAL_ERROR)

    def test_invalid_change_host_config_disk(self):
        fetched_config = fetch_config(self.cluster.config_client)
        dumped_fetched_config = yaml.safe_load(fetched_config)

        # replace config with invalid host config disk path
        dumped_fetched_config["config"]["host_configs"][0]["drive"].append(dumped_fetched_config["config"]["host_configs"][0]["drive"][0])
        bump_config_version(dumped_fetched_config)
        replace_config_response = self.cluster.config_client.replace_config(yaml.dump(dumped_fetched_config))
        logger.debug(f"replace_config_response: {replace_config_response}")
        assert_that(replace_config_response.operation.status == StatusIds.INTERNAL_ERROR)

    def test_invalid_change_static_pdisk(self):
        fetched_config = fetch_config(self.cluster.config_client)
        dumped_fetched_config = yaml.safe_load(fetched_config)

        # replace config with invalid static pdisk path
        dumped_fetched_config["config"]["host_configs"][0]["drive"][0] = {
            "path": "fake_pdisk.dat",
            "type": "ROT"
        }

        bump_config_version(dumped_fetched_config)
        replace_config_response = self.cluster.config_client.replace_config(yaml.dump(dumped_fetched_config))
        logger.debug(f"replace_config_response: {replace_config_response}")
        assert_that(replace_config_response.operation.status == StatusIds.INTERNAL_ERROR)
        assert_that("failed to remove PDisk# 1:1 as it has active VSlots" in replace_config_response.operation.issues[0].message)

    def test_v1_blocked_when_v2_is_enabled(self):
        fetched_config = fetch_config(self.cluster.config_client)
        replace_config_response = self.dynconfig_client.replace_config(fetched_config)
        assert_that(replace_config_response.operation.status == StatusIds.BAD_REQUEST)
        assert_that(replace_config_response.operation.issues[0].message == "Dynamic Config V1 is disabled. Use V2 API.")
        logger.debug(replace_config_response.operation)

    def test_cluster_config_replace_rejects_tenant_database(self):
        database_path = os.path.join('/', self.cluster.domain_name, 'config_tenant')
        self.cluster.create_database(
            database_path,
            storage_pool_units_count={'rot': 1},
            timeout_seconds=60,
        )
        try:
            config_to_replace = yaml.safe_load(fetch_config(self.cluster.config_client))
            bump_config_version(config_to_replace)
            config_to_replace = yaml.dump(config_to_replace)

            domain_response = self.cluster.config_client.replace_config(
                config_to_replace,
                dry_run=True,
                database=os.path.join('/', self.cluster.domain_name),
            )
            assert_that(domain_response.operation.status == StatusIds.SUCCESS)

            tenant_response = self.cluster.config_client.replace_config(
                config_to_replace,
                dry_run=True,
                database=database_path,
            )
            assert_that(tenant_response.operation.status == StatusIds.BAD_REQUEST)
            assert_that(
                tenant_response.operation.issues[0].message
                == "Cluster configuration replacement cannot be performed on a tenant database. "
                   "Specify the domain database or omit the database."
            )

            bootstrap_response = self.cluster.config_client.bootstrap_cluster(
                'test-cluster',
                database=database_path,
            )
            assert_that(bootstrap_response.operation.status == StatusIds.BAD_REQUEST)
            assert_that(
                bootstrap_response.operation.issues[0].message
                == "Cluster bootstrap cannot be performed on a tenant database. "
                   "Specify the domain database or omit the database."
            )
        finally:
            self.cluster.remove_database(database_path)

    @pytest.mark.parametrize('location', ['root', 'nested', 'selector', 'array', 'host_config'])
    def test_replace_config_unknown_fields(self, location):
        check_replace_config_unknown_fields(self.cluster, self.cluster.config_client, location)

    def test_voting_replace_with_half_the_hosts_offline(self):
        client = self.cluster.config_client
        current = yaml.safe_load(fetch_config(client))
        config = current["config"]

        def replace():
            bump_config_version(current)
            operation = client.replace_config(yaml.dump(current)).operation
            assert operation.status == StatusIds.SUCCESS, operation
            assert yaml.safe_load(fetch_config(client)) == current

        config["self_management_config"]["enable_distconf_commit_barrier"] = True
        replace()

        for node_id, host in enumerate(list(config["hosts"]), start=max(self.cluster.nodes) + 1):
            port = self.configurator.port_allocator.get_node_port_allocator(node_id).ic_port
            config["hosts"].append({"host": "localhost", "port": port, "host_config_id": host["host_config_id"]})
        replace()
        config["self_management_config"]["automatic_state_storage_management"] = False
        replace()

    def _distconf_state(self, node):
        response = requests.get(f"http://{node.host}:{node.mon_port}/actors/nodewarden",
                                params={"page": "distconf", "json": ""}, timeout=3)
        response.raise_for_status()
        return response.json()

    def _wait_for_committed_config(self, current, active, expected=None, *, binary=None):
        def ready():
            try:
                statuses = {node.node_id: self._distconf_state(node) for node in active}
                roots = [node_id for node_id, status in statuses.items() if status["scepter"] is not None]
                assert len(roots) == 1, roots
                committed = statuses[roots[0]]["configs"]["committed"]
                assert committed, statuses[roots[0]]["configs"]
                if expected is not None:
                    assert committed == expected, (roots[0], committed, expected)
                for node in active:
                    status = statuses[node.node_id]
                    assert status["configs"]["local_committed"] == committed, (node.node_id, status["configs"], committed)
                    if binary is None or node.binary_path == binary:
                        assert not status["metadata_writes_pending"], f"node {node.node_id} still writing {committed}"
                    version = node.get_config_version()
                    assert version == current["metadata"]["version"], (node.node_id, version, current["metadata"]["version"])
                assert yaml.safe_load(fetch_config(self.cluster.config_client)) == current
                return committed
            except (requests.RequestException, OSError, ValueError) as error:
                raise AssertionError(str(error)) from error

        return retry_assertions(ready, timeout_seconds=90)

    def _replace_config(self, current):
        bump_config_version(current)
        op = self.cluster.config_client.replace_config(yaml.dump(current)).operation
        assert op.status == StatusIds.SUCCESS, op

    def _prepare_replace(self, nodes, *, voting=True):
        current = yaml.safe_load(fetch_config(self.cluster.config_client))
        policy = current["config"]["self_management_config"]
        if voting:
            policy["enable_distconf_commit_barrier"] = True
            self._replace_config(current)
        else:
            assert not policy.get("enable_distconf_commit_barrier")
        policy["automatic_state_storage_management"] = False
        self._replace_config(current)
        self._wait_for_committed_config(current, nodes)
        follower = next(
            n for n in reversed(nodes)
            if n.node_id not in (1, self.console_node) and not self._distconf_state(n)["scepter"]
        )
        return current, follower

    @staticmethod
    def _invalid_distconf_variants(current):
        voting = current["config"]["self_management_config"].get("enable_distconf_commit_barrier", False)
        foreign = {"nameservice_config": {"cluster_uuid": "different"}}
        yield yaml.safe_dump({**current, "config": {**current["config"], **foreign}}), b"cluster UUID"
        for override, reason in [
            (foreign, b"cluster UUID"),
            ({"bridge_config": {"piles": [{"name": "a"}, {"name": "b"}]}}, b"bridge"),
            ({"feature_flags": {"force_distconf_disable": True}}, b"force_distconf_disable"),
            ({"self_management_config": {"enabled": False}}, b"regular Replace"),
            ({"self_management_config": {"enabled": True, "enable_distconf_commit_barrier": not voting}}, b"regular Replace"),
        ]:
            selector = {"description": "static nodes", "selector": {"node_kind": "static"}, "config": override}
            yield yaml.safe_dump({**current, "selector_config": [selector]}), reason

    def _force_replace_cmd(self, node, path):
        return [self.configurator.get_ydb_cli_path(), "--no-discovery", "-e", f"grpc://{node.endpoint}", "-y",
                "admin", "cluster", "config", "replace", "--force", "-f", str(path)]

    @pytest.mark.parametrize("setup", [{"pin_bsc_to_console": True}], indirect=True, ids=["single-bootstrap-node"])
    @pytest.mark.parametrize("voting", [False, True], ids=["legacy", "voting"])
    def test_force_replace_without_bsc_and_console(self, tmp_path, voting):
        nodes = list(self.cluster.nodes.values())
        current, target = self._prepare_replace(nodes, voting=voting)
        old = self.cluster.nodes[self.console_node]
        online = [n for n in nodes if n is not old]
        tablets = current["config"]["system_tablets"]
        moved = [tablets[name][0] for name in ("flat_bs_controller", "console")]
        tablet_ids = {int(t["info"]["tablet_id"]) for t in moved}

        def check_tablets(node):
            try:
                response = requests.get(f"http://{node.host}:{node.mon_port}/viewer/json/tabletinfo",
                                        params={"node_id": ".", "enums": "true"}, timeout=5)
                response.raise_for_status()
                active = {int(t["TabletId"]) for t in response.json().get("TabletStateInfo", [])
                          if t.get("State") == "Active" and not int(t.get("FollowerId", 0))}
                assert tablet_ids <= active, (node.node_id, tablet_ids, active)
            except (requests.RequestException, ValueError) as error:
                raise AssertionError(str(error)) from error

        retry_assertions(lambda: check_tablets(old), timeout_seconds=60)
        old.force_stop()
        before = self._wait_for_committed_config(current, online)
        for tablet in moved:
            assert tablet["node"] == [old.node_id], tablet
            tablet["node"] = [target.node_id]
        bump_config_version(current)
        config = tmp_path / "config.yaml"
        cli = self._force_replace_cmd(target, config)
        for invalid, reason in self._invalid_distconf_variants(current):
            config.write_text(invalid)
            for args in (["--dry-run"], []):
                denied = yatest.common.execute(cli + args, check_exit_code=False, timeout=60)
                assert denied.exit_code != 0 and reason in denied.std_err, denied.std_err

        unknown = {"unknown_field_for_test": True}
        selector = {"description": "static nodes", "selector": {"node_kind": "static"}, "config": unknown}
        for change in ({"config": {**current["config"], **unknown}}, {"selector_config": [selector]}):
            config.write_text(yaml.safe_dump({**current, **change}))
            denied = yatest.common.execute(cli + ["--dry-run"], check_exit_code=False, timeout=60)
            assert denied.exit_code != 0 and b"unknown_field_for_test" in denied.std_err, denied.std_err
            yatest.common.execute(cli + ["--dry-run", "--allow-unknown-fields"], timeout=60)

        selector["config"] = {"log_config": {"entry": {"component": "BS_NODE", "level": 5}}}
        config.write_text(yaml.safe_dump({**current, "selector_config": [selector]}))
        denied = yatest.common.execute(cli + ["--dry-run", "--allow-unknown-fields"], check_exit_code=False, timeout=60)
        assert denied.exit_code != 0 and b"entry is not a map" in denied.std_err.lower(), denied.std_err

        config.write_text(yaml.safe_dump(current))
        yatest.common.execute(cli + ["--dry-run"], timeout=60)
        assert self._distconf_state(target)["configs"]["local_committed"] == before
        yatest.common.execute(cli, timeout=60)
        latest = self._wait_for_committed_config(current, online)
        assert latest["generation"] == before["generation"] + 1
        for node in online:
            assert node.read_node_config()["config"]["system_tablets"] == tablets, node.node_id

        target.stop()
        target.start()
        self._wait_for_committed_config(current, online, latest)
        retry_assertions(lambda: check_tablets(target), timeout_seconds=90)

        current["config"]["self_management_config"]["enable_distconf_commit_barrier"] = not voting
        bump_config_version(current)
        config.write_text(yaml.safe_dump(current))
        denied = yatest.common.execute(cli, check_exit_code=False, timeout=60)
        assert denied.exit_code != 0 and b"regular Replace" in denied.std_err, denied.std_err
        assert self._distconf_state(target)["configs"]["local_committed"] == latest

    @pytest.mark.parametrize("concurrent", [False, True], ids=["quiet", "concurrent"])
    def test_voting_proposed_yaml_on_one_stopped_node(self, tmp_path, concurrent):
        nodes = list(self.cluster.nodes.values())
        current, late = self._prepare_replace(nodes)
        path = self.swagger_client.pdisk_info(late.node_id)["PDiskStateInfo"][0]["Path"]
        online = [n for n in nodes if n is not late]
        late.stop()
        before = self._wait_for_committed_config(current, online)
        cli = [late.binary_path, "admin", "blobstorage", "disk", "metadata"]

        def read():
            return json.loads(yatest.common.execute([*cli, "read", path, "--json"]).std_out)

        original = read()
        base = original["CommittedStorageConfig"]
        assert int(base["Generation"]) == before["generation"]
        assert base64.b64decode(base["Fingerprint"]).hex() == before["fingerprint"].lower()
        candidate = copy.deepcopy(current)
        candidate["config"]["self_management_config"]["automatic_state_storage_management"] = True
        bump_config_version(candidate)
        edited = tmp_path / "proposed.yaml"
        edited.write_text(yaml.safe_dump(candidate))
        source = tmp_path / "source.json"
        write = [*cli, "write", path, "--from-json", str(source), "--proposed-yaml", str(edited)]

        changed = copy.deepcopy(original)
        changed["PromisedBallot"]["Round"] = str(int(changed["PromisedBallot"]["Round"]) + 1)
        source.write_text(json.dumps(changed))
        denied = yatest.common.execute(write, check_exit_code=False)
        assert denied.exit_code != 0 and b"unedited dump" in denied.std_err, denied.std_err
        assert read() == original
        source.write_text(json.dumps(original))
        yatest.common.execute([*write, "--dry-run"])
        assert read() == original
        yatest.common.execute(write)
        staged = read()
        pending = staged.pop("PendingReplacement")
        assert staged == original
        assert pending["ExpectedBase"] == {key: base[key] for key in ("Generation", "Fingerprint")}
        assert pending["CompressedYaml"]

        winner = None
        if concurrent:
            current["config"]["self_management_config"]["automatic_scheme_board_management"] = False
            self._replace_config(current)
            winner = self._wait_for_committed_config(current, online)
        else:
            current = candidate
        late.start()
        latest = self._wait_for_committed_config(current, nodes, winner)
        assert latest["generation"] == before["generation"] + 1
        late.stop()
        record = read()
        assert "PendingReplacement" not in record
        assert base64.b64decode(record["CommittedStorageConfig"]["Fingerprint"]).hex() == latest["fingerprint"].lower()
        late.start()
        self._wait_for_committed_config(current, nodes, latest)
        current["config"]["self_management_config"]["automatic_state_storage_board_management"] = False
        self._replace_config(current)
        assert self._wait_for_committed_config(current, nodes)["generation"] == latest["generation"] + 1

    def test_voting_offline_recovery(self, tmp_path):
        nodes = list(self.cluster.nodes.values())
        disks = {n.node_id: self.swagger_client.pdisk_info(n.node_id)["PDiskStateInfo"][0] for n in nodes}
        paths = [disk["Path"] for disk in disks.values()]
        current, target = self._prepare_replace(nodes)
        policy = current["config"]["self_management_config"]
        console = self.cluster.nodes[self.console_node]
        online = [n for n in nodes if n is not console]
        console.force_stop()
        self._wait_for_committed_config(current, online)
        policy["automatic_state_storage_management"] = True
        bump_config_version(current)
        edited = tmp_path / "fixed.yaml"
        edited.write_text(yaml.safe_dump(current))
        yatest.common.execute(self._force_replace_cmd(target, edited), timeout=60)
        old = self._wait_for_committed_config(current, online)
        for node in online:
            node.force_stop()

        cli = [nodes[0].binary_path, "admin", "blobstorage", "disk", "metadata"]

        def read(path):
            return json.loads(yatest.common.execute([*cli, "read", path, "--json"]).std_out)

        source = tmp_path / "source.json"
        original = read(paths[0])
        new_gen = old["generation"] + 1
        write = ["--from-json", str(source), "--committed-yaml", str(edited)]

        def preview(path):
            return yatest.common.execute([*cli, "write", path, *write, "--dry-run"]).std_out.decode().strip()

        def reject(*args, reason=None):
            result = yatest.common.execute([*cli, "write", paths[0], *write, *args], check_exit_code=False)
            assert result.exit_code != 0
            if reason:
                assert reason in result.std_err, result.std_err
            assert read(paths[0]) == original

        # Reconstruct a snapshot between Accept and publication using two consecutive real checkpoints.
        stale_path = disks[self.console_node]["Path"]
        stale = read(stale_path)
        accepted = {
            **stale,
            "ProposedStorageConfig": original["CommittedStorageConfig"],
            "PromisedBallot": original["PromisedBallot"],
            "AcceptedBallot": original["PromisedBallot"],
        }
        source.write_text(json.dumps(accepted))
        denied = yatest.common.execute([*cli, "write", stale_path, *write, "--dry-run"], check_exit_code=False)
        assert denied.exit_code != 0 and b"next MainConfig YAML version" in denied.std_err, denied.std_err
        bump_config_version(current)
        policy["automatic_state_storage_management"] = False
        edited.write_text(yaml.safe_dump(current))
        prefix = f"Validated generation {new_gen} fingerprint "
        accepted_preview = preview(stale_path)
        assert accepted_preview.startswith(prefix)
        assert read(stale_path) == stale

        source.write_text(json.dumps(original))
        previews = [preview(path) for path in paths]
        summary = previews[0].rsplit(" voter ", 1)[0]
        assert summary.startswith(prefix), summary
        assert previews == [f"{summary} voter {disk['Guid']}" for disk in disks.values()]
        assert read(paths[0]) == original
        reject(reason=b"--confirm-voters")
        manifest = tmp_path / "voters.txt"
        confirm = ["--confirm-voters", str(manifest)]
        # A vote for the same generation with a different parent has a different fingerprint.
        mixed = previews.copy()
        mixed[paths.index(stale_path)] = accepted_preview
        for invalid in (previews[:-1], mixed):
            manifest.write_text("\n".join(invalid) + "\n")
            reject(*confirm, reason=b"--confirm-voters")
        manifest.write_text("\n".join(previews) + "\n")

        current["metadata"]["cluster"] = "foreign"
        edited.write_text(yaml.safe_dump(current))
        reject(*confirm)
        current["metadata"]["cluster"] = self.metadata_section["cluster"]
        policy["enable_distconf_commit_barrier"] = False
        edited.write_text(yaml.safe_dump(current))
        reject(*confirm)
        policy["enable_distconf_commit_barrier"] = True
        for invalid, reason in self._invalid_distconf_variants(current):
            edited.write_text(invalid)
            reject("--dry-run", reason=reason)
            reject(*confirm, reason=reason)
        edited.write_text(yaml.safe_dump(current))
        reject(*confirm, "--clear-proposed")
        reject(*confirm, "--auto-prev")
        changed = json.loads(source.read_text())
        changed["CommittedStorageConfig"]["Generation"] = str(new_gen)
        source.write_text(json.dumps(changed))
        reject(*confirm)
        source.write_text(json.dumps(original))

        for path in [*paths, paths[0]]:
            yatest.common.execute([*cli, "write", path, *write, *confirm])
        restored = read(paths[0])["CommittedStorageConfig"]
        assert int(restored["Generation"]) == new_gen
        assert base64.b64decode(restored["Fingerprint"]).hex() == summary[len(prefix):].lower()
        assert restored["PrevConfig"]["Fingerprint"] == original["CommittedStorageConfig"]["Fingerprint"]
        assert restored["SelfManagementConfig"]["AutomaticStateStorageManagement"] is False
        for path in paths:
            record = read(path)
            assert record["CommittedStorageConfig"] == restored
            if path == paths[0]:
                assert record.get("PromisedBallot") == original.get("PromisedBallot")
            assert not {"ProposedStorageConfig", "AcceptedBallot", "CommitPendingFingerprint"}.intersection(record)

        for node in nodes:
            node.start()
        assert self._wait_for_committed_config(current, nodes)["generation"] == new_gen
        policy["automatic_state_storage_management"] = True
        bump_config_version(current)
        next_yaml = yaml.safe_dump(current)

        def console_ready():
            response = self.cluster.config_client.replace_config(next_yaml, dry_run=True)
            assert response.operation.status == StatusIds.SUCCESS, response.operation

        retry_assertions(console_ready, timeout_seconds=60)
        assert self.cluster.config_client.replace_config(next_yaml).operation.status == StatusIds.SUCCESS
        assert self._wait_for_committed_config(current, nodes)["generation"] == new_gen + 1

    def test_voting_rollback_with_offline_node(self):
        nodes = list(self.cluster.nodes.values())
        binary = nodes[0].binary_path
        previous = yatest.common.get_param("distconf_prior", binary)
        current, late = self._prepare_replace(nodes)
        policy = current["config"]["self_management_config"]
        converged = functools.partial(self._wait_for_committed_config, current, binary=binary)

        def verify_disk(node, expected):
            path = paths[node.node_id]
            result = yatest.common.execute([binary, "admin", "blobstorage", "disk", "metadata", "read", path, "--json"])
            record = json.loads(result.std_out)
            leftovers = {"AcceptedBallot", "PromisedBallot", "CommitPendingFingerprint", "ProposedStorageConfig"}.intersection(record)
            assert not leftovers, (node.node_id, path, leftovers)
            committed = record.get("CommittedStorageConfig", {})
            actual = (int(committed.get("Generation", 0)), base64.b64decode(committed.get("Fingerprint", "")).hex())
            assert actual == (expected["generation"], expected["fingerprint"].lower()), (node.node_id, path, actual, expected)

        online = [n for n in nodes if n is not late]
        paths = {n.node_id: self.swagger_client.pdisk_info(n.node_id)["PDiskStateInfo"][0]["Path"] for n in nodes}
        late.stop()
        del policy["enable_distconf_commit_barrier"]
        self._replace_config(current)
        disabled = converged(online)
        for node in online:
            node.force_stop()
        for node in online:
            verify_disk(node, disabled)
            node.binary_path = previous
            node.start()
        converged(online, disabled)
        policy["automatic_state_storage_management"] = True
        self._replace_config(current)
        expected = converged(online)

        late.start()
        converged(nodes, expected)
        late.stop()
        verify_disk(late, expected)
        late.binary_path = previous
        late.start()
        converged(nodes, expected)
        policy["automatic_state_storage_management"] = False
        self._replace_config(current)
        converged(nodes)

    def test_replace_switches_voting_off_and_on(self):
        client = self.cluster.config_client
        current = yaml.safe_load(fetch_config(client))
        barrier = 'enable_distconf_commit_barrier'
        policy = current['config']['self_management_config']
        assert not policy.get(barrier, False)

        def replace():
            bump_config_version(current)
            operation = client.replace_config(yaml.dump(current)).operation
            assert operation.status == StatusIds.SUCCESS, operation
            assert yaml.safe_load(fetch_config(client)) == current

        policy[barrier] = True
        replace()
        policy['automatic_state_storage_management'] = False
        replace()
        operation = client.replace_config(yaml.dump(current)).operation
        assert operation.status == StatusIds.SUCCESS, operation
        assert yaml.safe_load(fetch_config(client)) == current

        policy[barrier] = False
        replace()
        policy['automatic_state_storage_management'] = True
        replace()
        policy[barrier] = True
        replace()

    def test_dry_run_valid_config_not_applied(self, tmp_path):
        fetched_config = fetch_config(self.cluster.config_client)
        dumped_config = yaml.safe_load(fetched_config)
        original_version = dumped_config['metadata']['version']

        dumped_config['metadata']['version'] = original_version + 1
        if 'host_configs' in dumped_config.get('config', {}):
            for host_config in dumped_config['config']['host_configs']:
                for drive in host_config.get('drive', []):
                    if 'expected_slot_count' in drive:
                        drive['expected_slot_count'] = drive['expected_slot_count'] + 1

        config_path = tmp_path / 'config.yaml'
        config_path.write_text(yaml.dump(dumped_config))
        node = self.cluster.nodes[1]
        command = [self.configurator.get_ydb_cli_path(), '--endpoint', f'grpc://{node.host}:{node.grpc_port}',
                   'admin', 'cluster', 'config', 'replace', '-f', str(config_path)]
        with open(os.devnull, 'rb') as stdin:
            yatest.common.execute(command + ['--dry-run'], stdin=stdin, timeout=30)
            declined = yatest.common.execute(command, stdin=stdin, check_exit_code=False, timeout=30)
        assert declined.exit_code == 1, declined.std_err

        fetched_after_dry_run = fetch_config(self.cluster.config_client)
        fetched_after_dry_run_parsed = yaml.safe_load(fetched_after_dry_run)
        assert_that(fetched_after_dry_run_parsed['metadata']['version'] == original_version)

    def test_dry_run_invalid_config_returns_error(self):
        fetched_config = fetch_config(self.cluster.config_client)
        dumped_config = yaml.safe_load(fetched_config)
        original_version = dumped_config['metadata']['version']

        dumped_config['metadata']['version'] = original_version + 1
        if 'host_configs' in dumped_config.get('config', {}):
            first_host_config = dumped_config['config']['host_configs'][0]
            if 'drive' in first_host_config and len(first_host_config['drive']) > 0:
                first_host_config['drive'].append(first_host_config['drive'][0].copy())

        replace_config_response = self.cluster.config_client.replace_config(
            yaml.dump(dumped_config), dry_run=True)
        logger.debug(f"dry_run invalid config response: {replace_config_response}")
        assert_that(replace_config_response.operation.status == StatusIds.INTERNAL_ERROR)

        fetched_after_dry_run = fetch_config(self.cluster.config_client)
        fetched_after_dry_run_parsed = yaml.safe_load(fetched_after_dry_run)
        assert_that(fetched_after_dry_run_parsed['metadata']['version'] == original_version)

    def test_dry_run_then_real_apply(self):
        fetched_config = fetch_config(self.cluster.config_client)
        dumped_config = yaml.safe_load(fetched_config)
        original_version = dumped_config['metadata']['version']

        dumped_config['metadata']['version'] = original_version + 1

        replace_config_response = self.cluster.config_client.replace_config(
            yaml.dump(dumped_config), dry_run=True)
        logger.debug(f"dry_run replace_config_response: {replace_config_response}")
        assert_that(replace_config_response.operation.status == StatusIds.SUCCESS)

        fetched_after_dry_run = fetch_config(self.cluster.config_client)
        fetched_after_dry_run_parsed = yaml.safe_load(fetched_after_dry_run)
        assert_that(fetched_after_dry_run_parsed['metadata']['version'] == original_version)

        replace_config_response = self.cluster.config_client.replace_config(
            yaml.dump(dumped_config), dry_run=False)
        logger.debug(f"real replace_config_response: {replace_config_response}")
        assert_that(replace_config_response.operation.status == StatusIds.SUCCESS)

        fetched_after_real = fetch_config(self.cluster.config_client)
        fetched_after_real_parsed = yaml.safe_load(fetched_after_real)
        assert_that(fetched_after_real_parsed['metadata']['version'] == original_version + 1)

    def fetch_config_with_storage(self):
        from ydb.tests.library.clients.kikimr_config_client import ConfigClient
        fetch_config_response = self.cluster.config_client.fetch_all_configs(
            transform=ConfigClient.FetchTransform.ADD_BLOB_STORAGE_AND_DOMAINS_CONFIG)
        assert_that(fetch_config_response.operation.status == StatusIds.SUCCESS)

        result = config.FetchConfigResult()
        fetch_config_response.operation.result.Unpack(result)
        return result.config[0].config

    def test_dry_run_disable_distconf_does_not_disable(self):
        fetched_config = self.fetch_config_with_storage()
        dumped_config = yaml.safe_load(fetched_config)
        original_version = dumped_config['metadata']['version']

        assert dumped_config.get('config', {}).get('self_management_config', {}).get('enabled', False) is True, \
            "Distconf should be enabled initially"

        dumped_config['metadata']['version'] = original_version + 1
        dumped_config['config']['self_management_config']['enabled'] = False

        replace_config_response = self.cluster.config_client.replace_config(
            yaml.dump(dumped_config), dry_run=True)
        logger.debug(f"dry_run disable distconf response: {replace_config_response}")
        assert_that(replace_config_response.operation.status == StatusIds.SUCCESS)

        fetched_after_dry_run = fetch_config(self.cluster.config_client)
        fetched_after_dry_run_parsed = yaml.safe_load(fetched_after_dry_run)
        assert_that(fetched_after_dry_run_parsed['metadata']['version'] == original_version)
        assert fetched_after_dry_run_parsed.get('config', {}).get('self_management_config', {}).get('enabled', False) is True, \
            "Distconf should still be enabled after dry_run"


class TestKiKiMRDistConfBlock82(DistConfKiKiMRTest):
    erasure = Erasure.BLOCK_8_2
    nodes_count = 12
    test_cluster_is_operational_with_distconf = TestKiKiMRDistConfBasic.test_cluster_is_operational_with_distconf


class TestDistConfBootstrapValidation:

    @pytest.mark.parametrize('invalid_selector', [False, True])
    def test_bootstrap_selector_validation(self, invalid_selector):
        cfg = KikimrConfigGenerator(
            Erasure.NONE,
            nodes=1,
            use_config_store=True,
            metadata_section={
                'kind': 'MainConfig',
                'version': 0,
                'cluster': ''
            },
            simple_config=True,
            use_self_management=True,
            extra_grpc_services=['config'],
        )

        cfg.yaml_config['unknown_field_for_test'] = True
        cfg.yaml_config.setdefault('feature_flags', {})['unknown_flag_for_test'] = True
        cfg.full_config.setdefault('selector_config', []).append({
            'config': None if invalid_selector else {'unknown_selector_field_for_test': True},
            'description': 'test',
            'selector': {'tenant': 'test'}
        })

        cluster = KiKiMR(configurator=cfg)
        try:
            cluster.prepare()
            cluster.start_node(1)
            node = cluster.nodes[1]
            command = [cfg.get_ydb_cli_path(), '--endpoint', f'grpc://{node.host}:{node.grpc_port}',
                       '-y', 'admin', 'cluster', 'bootstrap', '--uuid', 'test-cluster']

            def assert_bootstrap(extra_args, expected_error=None):
                result = yatest.common.execute(command + extra_args, check_exit_code=False, timeout=30)
                output = (result.std_out + result.std_err).decode('utf-8', errors='replace')
                if expected_error is None:
                    assert result.exit_code == 0, output
                else:
                    assert result.exit_code != 0, output
                    assert expected_error in output, output

            error = 'YAML validation failed' if invalid_selector else 'has forbidden unknown fields'
            retry_assertions(lambda: assert_bootstrap([], error), timeout_seconds=60)
            error = 'YAML validation failed' if invalid_selector else None
            retry_assertions(lambda: assert_bootstrap(['--allow-unknown-fields'], error), timeout_seconds=60)

            if not invalid_selector:
                retry_assertions(lambda: assert_bootstrap([]), timeout_seconds=60)
                stored = yaml.safe_load(fetch_config(cluster.config_client))
                assert stored['config']['unknown_field_for_test'] is True
                assert stored['config']['feature_flags']['unknown_flag_for_test'] is True
                assert stored['selector_config'][0]['config']['unknown_selector_field_for_test'] is True
        finally:
            cluster.stop()


class TestDistConfWithAuth(DistConfKiKiMRTest):
    protected_mode = True

    def test_auth_v2_initialization(self, tmp_path):
        response = self.cluster.config_client.fetch_all_configs()
        assert response.operation.status == StatusIds.UNAUTHORIZED, response.operation

        table_path = '/Root/mydb/mytable_with_auth'
        self.cluster.create_database(
            table_path,
            storage_pool_units_count={
                'rot': 1
            },
            timeout_seconds=60,
            token=self.cluster.root_token
        )

        seed_nodes_file = tmp_path / 'seed_nodes.yaml'
        seed_nodes_file.write_text(yaml.safe_dump([
            f'grpcs://{node.host}:{node.grpc_ssl_port}' for node in self.cluster.nodes.values()
        ]))
        slots = self.cluster.register_and_start_slots(table_path, count=1, seed_nodes_file=str(seed_nodes_file))
        try:
            def assert_seed_config_applied():
                with open(slots[0].stdout_file_name) as output:
                    assert 'Successfully applied dynamic config from seed nodes' in output.read()

            retry_assertions(assert_seed_config_applied, timeout_seconds=60)
            self.cluster.wait_tenant_up(table_path, token=self.cluster.root_token)
        finally:
            self.cluster.unregister_and_stop_slots(slots)
