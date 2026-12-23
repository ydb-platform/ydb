import json
import logging
import os
import signal
import time
import grpc
from concurrent import futures

import ydb
import ydb.coordination

from ydb.public.api.grpc import (
    ydb_discovery_v1_pb2_grpc,
    ydb_federation_discovery_v1_pb2_grpc,
    ydb_rate_limiter_v1_pb2_grpc,
)
from ydb.public.api.protos import ydb_federation_discovery_pb2, ydb_rate_limiter_pb2, ydb_status_codes_pb2
import yatest.common
from yatest.common import process
from library.python import port_manager
from library.python.testing.recipe import set_env

from ydb.public.tools.lib.cmds import _verify_process_command, _wait_for_process_exit
from ydb.tests.library.harness.kikimr_port_allocator import KikimrPortManagerPortAllocator
from ydb.tests.library.harness.kikimr_cluster import kikimr_cluster_factory
from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator
from ydb.tests.library.harness.util import LogLevels
from ydb.tests.library.common.types import Erasure


PRE_INSTALLED_ACCOUNTS = ("prod", "test")

logger = logging.getLogger(__name__)


def _setenv(varname, value):
    os.environ[varname] = value
    try:
        set_env(varname, value)
    except Exception:
        pass


_PQ_CONFIG_TABLES = [
    """
--!syntax_v1
CREATE TABLE IF NOT EXISTS `/Root/PQ/Config/V2/Cluster` (
    name Utf8,
    enabled Bool,
    local Bool,
    balancer Utf8,
    weight Uint64,
    advisable Bool,
    kikimrHost Utf8,
    kikimrMessageBusMaxInFlight Int32,
    kikimrMessageBusMaxMessageSize Int64,
    kikimrPort Int32,
    zookeeperAddress Utf8,
    PRIMARY KEY (name)
)
""",
    """
--!syntax_v1
CREATE TABLE IF NOT EXISTS `/Root/PQ/Config/V2/Versions` (
    name Utf8,
    version Int64,
    PRIMARY KEY (name)
)
""",
]


def _exec_queries(pool, queries):
    for q in queries:
        pool.execute_with_retries(q)


def _write_process_state(path, processes):
    temporary_path = path + ".tmp"
    with open(temporary_path, "w") as stream:
        json.dump({"processes": processes}, stream)
    os.replace(temporary_path, path)


class LogbrokerFederation(object):

    def __init__(
        self,
        ydb_cluster_names=("cluster_a", "cluster_b"),
        MockFederationDiscovery: bool = False,
        process_state_file=None,
        preinstalled_accounts=PRE_INSTALLED_ACCOUNTS,
    ):
        logger.info("Setup federation recipe")
        assert len(ydb_cluster_names) > 0
        self.__preinstalled_accounts = tuple(preinstalled_accounts)
        self.__clusters = {}
        self.__cluster_ports = {}
        self.__port_allocators = {}
        self.__port_manager = port_manager.PortManager()
        self.__cm_pid = None
        self.__cm_command = None
        self.__process_state_file = process_state_file
        self.__cm_stderr_file = None
        self.__cm_endpoint = None
        self.__mock_federation_discovery = MockFederationDiscovery
        self.__discovery_server = None
        self.__discovery_executor = None
        self.__discovery_endpoint = None

        for name in ydb_cluster_names:
            self.__clusters[name] = None
            self.__port_allocators[name] = KikimrPortManagerPortAllocator(self.__port_manager)

    def _save_process_state(self):
        if self.__process_state_file is None:
            return

        processes = []
        for name, cluster in self.__clusters.items():
            if cluster is None:
                continue
            for role, nodes in (("node", cluster.nodes), ("slot", cluster.slots)):
                for node_id, node in nodes.items():
                    if node.daemon is not None:
                        processes.append(
                            {
                                "name": f"{name}/{role}_{node_id}",
                                "pid": node.pid,
                                "command": node.command,
                            }
                        )
        if self.__cm_pid is not None:
            processes.append({"name": "CM", "pid": self.__cm_pid, "command": self.__cm_command})
        _write_process_state(self.__process_state_file, processes)

    @staticmethod
    def stop_from_file(path):
        try:
            with open(path) as stream:
                state = json.load(stream)
        except FileNotFoundError:
            return

        remaining = []
        errors = []
        # Stop CM before the clusters, and dynamic nodes before their static nodes.
        for item in reversed(state["processes"]):
            try:
                pid = item["pid"]
                if not isinstance(pid, int) or pid <= 0:
                    raise ValueError(f"Invalid PID: {pid!r}")
                _verify_process_command(pid, item["command"])
                logger.info("Stopping %s, pid = %s", item["name"], pid)
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                _wait_for_process_exit(pid)
            except Exception as error:
                remaining.append(item)
                errors.append(f"{item['name']}: {error}")
                logger.exception("Failed to stop %s", item["name"])

        if remaining:
            _write_process_state(path, list(reversed(remaining)))
            raise RuntimeError("Failed to stop federation processes: " + "; ".join(errors))
        os.remove(path)

    @property
    def cm_endpoint(self):
        return self.__cm_endpoint

    @property
    def discovery_endpoint(self):
        return self.__discovery_endpoint

    @property
    def ydb_cluster_endpoints(self):
        return {name: f"localhost:{port}" for name, port in self.__cluster_ports.items()}

    def stop_cluster(self, name):
        # Keep static nodes running to preserve in-memory storage.
        cluster = self.__clusters[name]
        for node in list(cluster.slots.values()):
            node.stop()

    def start_cluster(self, name):
        cluster = self.__clusters[name]
        for node in list(cluster.slots.values()):
            node.start()
        # Process startup does not mean that tenant endpoints are discoverable yet.
        # Wait before returning so another scenario can safely reuse this cluster.
        for account in self.__preinstalled_accounts + ("admin",):
            with ydb.Driver(
                endpoint=f"grpc://{self.ydb_cluster_endpoints[name]}",
                database=f"/Root/logbroker-federation/{account}",
                auth_token="root@builtin",
            ) as driver:
                driver.wait(timeout=60, fail_fast=False)

    @staticmethod
    def _forward_to_cm(method, request, context):
        # Keep database/auth metadata and the caller's deadline intact.
        try:
            response, call = method.with_call(
                request,
                metadata=context.invocation_metadata(),
                timeout=context.time_remaining(),
            )
        except grpc.RpcError as error:
            context.set_trailing_metadata(error.trailing_metadata() or ())
            context.abort(error.code(), error.details())
        context.send_initial_metadata(call.initial_metadata() or ())
        context.set_trailing_metadata(call.trailing_metadata() or ())
        return response

    def _start_mock_federation_discovery(self):
        federation = self
        accounts = self.__preinstalled_accounts + ("admin",)

        class DiscoveryService(ydb_discovery_v1_pb2_grpc.DiscoveryServiceServicer):
            def ListEndpoints(self, request, context):
                # Ordinary SDK clients need CM's endpoints before loading metadata.
                with grpc.insecure_channel(federation.cm_endpoint) as channel:
                    stub = ydb_discovery_v1_pb2_grpc.DiscoveryServiceStub(channel)
                    return federation._forward_to_cm(stub.ListEndpoints, request, context)

        class FederationDiscoveryService(ydb_federation_discovery_v1_pb2_grpc.FederationDiscoveryServiceServicer):
            def ListFederationDatabases(self, request, context):
                database = dict(context.invocation_metadata()).get("x-ydb-database", "")
                response = ydb_federation_discovery_pb2.ListFederationDatabasesResponse()
                response.operation.ready = True
                if database not in tuple(f"/logbroker-federation/{account}" for account in accounts):
                    response.operation.status = ydb_status_codes_pb2.StatusIds.BAD_REQUEST
                    response.operation.issues.add(message=f"Unknown federation database: {database!r}")
                    return response

                result = ydb_federation_discovery_pb2.ListFederationDatabasesResult(
                    control_plane_endpoint=federation.cm_endpoint,
                    self_location=next(iter(federation.ydb_cluster_endpoints)),
                )
                for name, endpoint in federation.ydb_cluster_endpoints.items():
                    result.federation_databases.add(
                        name=name,
                        id=name,
                        path=f"/Root{database}",
                        endpoint=endpoint,
                        location=name,
                        status=ydb_federation_discovery_pb2.DatabaseInfo.AVAILABLE,
                        weight=100,
                    )
                response.operation.status = ydb_status_codes_pb2.StatusIds.SUCCESS
                response.operation.result.Pack(result)
                logger.info("Federation discovery for %s: %s", database, result)
                return response

        port = self.__port_manager.get_port()
        self.__discovery_executor = futures.ThreadPoolExecutor(max_workers=4)
        self.__discovery_server = grpc.server(self.__discovery_executor)
        ydb_discovery_v1_pb2_grpc.add_DiscoveryServiceServicer_to_server(DiscoveryService(), self.__discovery_server)
        ydb_federation_discovery_v1_pb2_grpc.add_FederationDiscoveryServiceServicer_to_server(
            FederationDiscoveryService(), self.__discovery_server,
        )
        if not self.__discovery_server.add_insecure_port(f"[::]:{port}"):
            raise RuntimeError(f"Failed to bind federation discovery port {port}")
        self.__discovery_server.start()
        self.__discovery_endpoint = f"localhost:{port}"
        logger.info("Federation discovery listening on port %s", port)

    def _start_single_ydb(self, name):
        logger.info("Start ydb cluster {}".format(name))

        configurator = KikimrConfigGenerator(
            Erasure.NONE,
            binary_paths=None,
            output_path=yatest.common.output_path('ydb_{}'.format(name)),
            enable_pq=True,
            enable_pqcd=True,
            port_allocator=self.__port_allocators[name],
            use_legacy_pq=True,
            additional_log_configs={
                'PQ_MIRRORER': LogLevels.TRACE,
                'KAFKA_PROXY': LogLevels.TRACE,
            },
            http_proxy_config={
                'enabled': True,
                'sqs_topic_enabled': True,
                'ymq_enabled': False,
                'yandex_cloud_service_region': ['ru-central1', 'ru-central-1'],
            },
            extra_feature_flags=[
                "enable_topic_retention_delete_last_blob",
                "enable_insecure_mirror_factory",
                "enable_kafka_transactions",
                "enable_topic_message_level_parallelism",
            ],
            kafka_api_port='auto',
        )
        configurator.yaml_config.setdefault('pqconfig', {})
        configurator.yaml_config['pqconfig']['pqdiscovery_config'] = {
            'lb_user_database_root': '/Root/logbroker-federation'
        }
        configurator.yaml_config['pqconfig']['quoting_config']['enable_quoting'] = True

        cluster = kikimr_cluster_factory(configurator)
        self.__clusters[name] = cluster
        try:
            cluster.start()
        finally:
            self._save_process_state()
        node = list(cluster.nodes.values())[0]
        grpc_port = node.grpc_port
        self.__cluster_ports[name] = grpc_port
        _setenv("{}_port".format(name), str(grpc_port))
        _setenv("{}_http_proxy_port".format(name), str(node.http_proxy_port))
        if node.kafka_api_port is not None:
            _setenv("{}_kafka_static_port".format(name), str(node.kafka_api_port))
        logger.info("YDB cluster {} started on grpc port {}".format(name, grpc_port))
        return cluster, grpc_port

    def _setup_ydb_cluster(self, name, cluster, grpc_port):
        databases_to_create = list(self.__preinstalled_accounts) + ["admin"]
        for account in databases_to_create:
            logger.info("Setup cluster {}, create database: {}".format(name, account))
            cluster.create_database(
                "/Root/logbroker-federation/{}".format(account),
                storage_pool_units_count={'hdd': 1},
            )
            try:
                slots = cluster.register_and_start_slots(
                    "/Root/logbroker-federation/{}".format(account),
                    count=1,
                )
            finally:
                self._save_process_state()

            if account in self.__preinstalled_accounts:
                kafka_port = slots[0].kafka_api_port
                _setenv("{}_{}_kafka_dynamic_port".format(name, account), str(kafka_port))
                logger.info("YDB cluster {} {} slot started on kafka port {}".format(name, account, kafka_port))

        driver_config = ydb.DriverConfig(
            endpoint="localhost:{}".format(grpc_port),
            database="/Root",
        )
        with ydb.Driver(driver_config) as ydb_driver:
            ydb_driver.wait(timeout=5)
            with ydb.QuerySessionPool(ydb_driver, size=1) as pool:
                _exec_queries(pool, _PQ_CONFIG_TABLES)
            session = ydb.retry_operation_sync(lambda: ydb_driver.table_client.session().create())
            session.create_table(
                '/Root/PQ/SourceIdMeta2',
                ydb.TableDescription()
                .with_column(ydb.Column('Hash', ydb.OptionalType(ydb.PrimitiveType.Uint64)))
                .with_column(ydb.Column('SourceId', ydb.OptionalType(ydb.PrimitiveType.Utf8)))
                .with_column(ydb.Column('Topic', ydb.OptionalType(ydb.PrimitiveType.Utf8)))
                .with_column(ydb.Column('Partition', ydb.OptionalType(ydb.PrimitiveType.Uint32)))
                .with_column(ydb.Column('CreateTime', ydb.OptionalType(ydb.PrimitiveType.Uint64)))
                .with_column(ydb.Column('AccessTime', ydb.OptionalType(ydb.PrimitiveType.Uint64)))
                .with_column(ydb.Column('SeqNo', ydb.OptionalType(ydb.PrimitiveType.Uint64)))
                .with_primary_keys('Hash', 'SourceId', 'Topic'),
            )
        logger.info("Setup cluster {} done".format(name))

    def _init_version_table(self, session):
        session.execute_scheme(
            'create table Version ('
            'Key Utf8, '
            'Version Uint64, '
            'primary key(Key)'
            ');'
        )
        tx = session.transaction()
        tx.execute(
            'upsert into Version (Key, Version) values ("main", 0);',
            commit_tx=True,
        )

    def _setup_pqdiscovery(self, cluster_port, cluster_name):
        endpoint = "localhost:{}".format(cluster_port)
        driver_config = ydb.DriverConfig(endpoint=endpoint, database="/Root")
        with ydb.Driver(driver_config) as driver:
            driver.wait(timeout=10)
            with ydb.QuerySessionPool(driver, size=1) as pool:
                for cname in self.__cluster_ports:
                    pool.execute_with_retries("""
                        --!syntax_v1
                        UPSERT INTO `/Root/PQ/Config/V2/Cluster`
                            (name, enabled, local, balancer, weight)
                        VALUES
                            ('{name}', true, {local}, 'localhost', 1000);
                    """.format(name=cname, local="true" if cname == cluster_name else "false"))
                pool.execute_with_retries("""
                    --!syntax_v1
                    UPSERT INTO `/Root/PQ/Config/V2/Versions` (name, version)
                    VALUES ('Cluster', 1);
                """)
        logger.info("pqdiscovery tables set up on cluster={}".format(cluster_name))

    def _create_kesus_nodes(self, cluster_port):
        endpoint = "localhost:{}".format(cluster_port)
        driver_config = ydb.DriverConfig(endpoint=endpoint, database="/Root")
        with ydb.Driver(driver_config) as driver:
            driver.wait(timeout=10)
            scheme_client = ydb.SchemeClient(driver)
            for part in ("/Root/PersQueue", "/Root/PersQueue/System", "/Root/PersQueue/System/Quoters"):
                try:
                    scheme_client.make_directory(part)
                except ydb.SchemeError:
                    pass  # already exists
            for account in ('admin',) + self.__preinstalled_accounts:
                kesus_path = "/Root/PersQueue/System/Quoters/{}".format(account)
                try:
                    driver.coordination_client.create_node(
                        kesus_path,
                        config=ydb.coordination.NodeConfig(
                            attach_consistency_mode=ydb.coordination.ConsistencyMode.UNSET,
                            rate_limiter_counters_mode=ydb.coordination.RateLimiterCountersMode.DETAILED,
                            read_consistency_mode=ydb.coordination.ConsistencyMode.UNSET,
                            self_check_period_millis=0,
                            session_grace_period_millis=0,
                        ),
                    )
                    logger.info("Created Kesus node {} on {}".format(kesus_path, endpoint))
                except ydb.SchemeError:
                    pass  # already exists

        channel = grpc.insecure_channel(endpoint)
        try:
            stub = ydb_rate_limiter_v1_pb2_grpc.RateLimiterServiceStub(channel)
            _large_quota = 1_000_000_000_000.0  # matches WriteQuota/ReadQuota in Quotas table UPSERT
            _resources = [
                ("write-quota", ydb_rate_limiter_pb2.HierarchicalDrrSettings(
                    max_units_per_second=_large_quota,
                )),
                # read-quota: disable prefetch (prefetch_coefficient=-1) as CM does
                ("read-quota", ydb_rate_limiter_pb2.HierarchicalDrrSettings(
                    max_units_per_second=_large_quota,
                    prefetch_coefficient=-1.0,
                )),
            ]
            for account in ('admin',) + self.__preinstalled_accounts:
                kesus_path = "/Root/PersQueue/System/Quoters/{}".format(account)
                account_resources = list(_resources)
                for resource_path, drr in account_resources:
                    req = ydb_rate_limiter_pb2.CreateResourceRequest(
                        coordination_node_path=kesus_path,
                        resource=ydb_rate_limiter_pb2.Resource(
                            resource_path=resource_path,
                            hierarchical_drr=drr,
                        ),
                    )
                    try:
                        resp = stub.CreateResource(req)
                        logger.info("Rate limiter resource {}/{} created, status={}".format(
                            kesus_path, resource_path, resp.operation.status))
                    except grpc.RpcError as e:
                        logger.warning("CreateResource {}/{} failed (may already exist): {}".format(
                            kesus_path, resource_path, e))
        finally:
            channel.close()

    def _wait_for_cm_tables(self, meta_port, init_daemon, timeout=120):
        # Wait for every CM table populated by _pre_init_cm before stopping CM.
        pending = {
            "/Root/AccountTemplates",
            "/Root/TopicTemplates",
            "/Root/ConsumerTemplates",
            "/Root/Accounts",
            "/Root/Clusters",
            "/Root/Quotas",
        }
        deadline = time.monotonic() + timeout
        last_errors = {}
        cm_log = yatest.common.output_path('config_manager_logs/err.log')
        driver_config = ydb.DriverConfig(endpoint="localhost:{}".format(meta_port), database="/Root")
        with ydb.Driver(driver_config) as driver:
            driver.wait(timeout=min(10, timeout))
            while pending:
                if not init_daemon.running:
                    raise RuntimeError("CM exited before creating tables {}; see {}".format(sorted(pending), cm_log))
                for path in sorted(pending):
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise RuntimeError("Timed out waiting for CM tables {}; last errors: {}; see {}".format(
                            sorted(pending), last_errors, cm_log))
                    try:
                        driver.scheme_client.describe_path(
                            path, settings=ydb.BaseRequestSettings().with_timeout(min(5, remaining)))
                    except (ydb.SchemeError, ydb.NotFound, ydb.Unavailable, ydb.Overloaded,
                            ydb.Timeout, ydb.DeadlineExceed, ydb.ConnectionError) as error:
                        last_errors[path] = str(error)
                    else:
                        pending.remove(path)
                        last_errors.pop(path, None)
                if pending:
                    logger.info("Waiting for CM tables: %s", sorted(pending))
                    time.sleep(min(1, max(0, deadline - time.monotonic())))
        logger.info("CM tables are ready")

    def _pre_init_cm(self, meta_port):
        """
        Populate CM and pqdiscovery tables after CM's first run has created them.
        CM will restore in-memory state from these tables on its second run.
        """
        logger.info("Populating CM tables via YQL")
        endpoint = "localhost:{}".format(meta_port)
        now_ms = int(time.time() * 1000)

        driver_config = ydb.DriverConfig(endpoint=endpoint, database="/Root")
        with ydb.Driver(driver_config) as driver:
            driver.wait(timeout=10)
            with ydb.QuerySessionPool(driver, size=1) as pool:
                _exec_queries(pool, _PQ_CONFIG_TABLES)

                pool.execute_with_retries("""
                    --!syntax_v1
                    UPSERT INTO `/Root/AccountTemplates`
                        (Name, TopicPartitionsCountMax, TopicPartitionsCountSum, TopicsCount,
                         TopicTemplatesCount, ConsumersCount, ConsumerTemplatesCount,
                         ClustersCount, AccountsCount, AccountTemplatesCount, PathsCount,
                         MaxMetadataPerEntry, WriteSpeedNotifyThreshold, AbcServiceValidated,
                         FolderId, SwitchedToDatabase, AbcFolderId, MonitoringProjectId,
                         CreationTimeMs, ModificationTimeMs, CreatedBy, ModifiedBy)
                    VALUES
                        ('default', 10, 100, 10, 1, 20, 10, 3, 100, 1, 10, 10,
                         0, false, '', false, '', '',
                         {now_ms}, {now_ms}, 'admin', 'admin');
                """.format(now_ms=now_ms))

                pool.execute_with_retries("""
                    --!syntax_v1
                    UPSERT INTO `/Root/TopicTemplates`
                        (Name, PartitionsCount, RetentionTimeSec, FormatVersion, Codecs,
                         MaxMessageSize, MaxDiskSize, PartitionsPerTablet,
                         AllowUnauthorizedRead, AllowUnauthorizedWrite,
                         MaxPartitionWriteSpeed,
                         ScaleThresholdTime, ScaleUpThresholdPercent, ScaleDownThresholdPercent,
                         ScaleStrategy, PartitionMetricsEnabled, ContentBasedDeduplication,
                         CreationTimeMs, ModificationTimeMs, CreatedBy, ModifiedBy)
                    VALUES
                        ('default', 1, 129600, 0, 'raw, gzip, lzop',
                         12582912, 9223372036854775807, 2,
                         true, true, 2097152,
                         0, 0, 0, 'disabled', false, false,
                         {now_ms}, {now_ms}, 'admin', 'admin');
                """.format(now_ms=now_ms))

                pool.execute_with_retries("""
                    --!syntax_v1
                    UPSERT INTO `/Root/ConsumerTemplates`
                        (Name, Important, FormatVersion, Codecs,
                         MaxDelayThreshold, MaxMessageLags, LimitsMode,
                         MaxReadRules, MaxPartitions, AvailabilityPeriod,
                         PartitionMetricsEnabled, ConsumerType, KeepMessagesOrder,
                         DeadLetterPolicyEnabled, DeadLetterPolicy, MaxProcessingAttempts,
                         DefaultProcessingTimeoutSeconds, DeadLetterQueue,
                         DefaultDelayMessageTimeMs, DefaultReceiveMessageWaitTimeMs,
                         CreationTimeMs, ModificationTimeMs, CreatedBy, ModifiedBy)
                    VALUES
                        ('default', false, 0, 'raw, gzip, lzop',
                         86400000000000, 100000000000000, 'wait',
                         2000, 20000, 0,
                         false, 0, false,
                         false, 0, 0, 0, '',
                         0, 0,
                         {now_ms}, {now_ms}, 'admin', 'admin');
                """.format(now_ms=now_ms))

                for account_name in ('admin',) + self.__preinstalled_accounts:
                    pool.execute_with_retries("""
                        --!syntax_v1
                        UPSERT INTO `/Root/Accounts`
                            (Name, Owner, Parent,
                             TopicPartitionsCountMax, TopicPartitionsCountSum, TopicsCount,
                             TopicTemplatesCount, ConsumersCount, ConsumerTemplatesCount,
                             ClustersCount, AccountsCount, AccountTemplatesCount, PathsCount,
                             MaxMetadataPerEntry, WriteSpeedNotifyThreshold, AbcServiceValidated,
                             FolderId, SwitchedToDatabase, AbcFolderId, MonitoringProjectId,
                             AbcService, AbcId, Responsible, MailingList,
                             CreationTimeMs, ModificationTimeMs, CreatedBy, ModifiedBy)
                        VALUES
                            ('{name}', 'admin', 'default',
                             10, 100, 10, 1, 20, 10, 3, 100, 1, 10, 10,
                             0, false, '', true, '', '',
                             'abc_service', 1, '{name}', '',
                             {now_ms}, {now_ms}, 'admin', 'admin');
                    """.format(name=account_name, now_ms=now_ms))

                cluster_names = list(self.__cluster_ports.keys())
                for cluster_name, cluster_port in self.__cluster_ports.items():
                    balancer = 'localhost:{}'.format(cluster_port)
                    pool.execute_with_retries("""
                        --!syntax_v1
                        UPSERT INTO `/Root/Clusters`
                            (Name, Balancer, ZkProxy, Enabled, ApplyChangesEnabled,
                             WriteSpeedCapacity, ReadSpeedCapacity,
                             KikimrHost, KikimrPort, KikimrMBusInflight, KikimrMBusMaxSize,
                             MirroringEnabled, MirroringMaxDelayThreshold,
                             MirroringMaxMsgLag, MirroringMaxPartsPerFetcher,
                             Weight, YdbLocation,
                             CreationTimeMs, ModificationTimeMs, CreatedBy, ModifiedBy)
                        VALUES
                            ('{name}', '{balancer}', '', true, true,
                             1000000000000000, 1000000000000000,
                             '', 0, 1024, 136314880,
                             false, 499999, 1200, 0, 1000, 'test',
                             {now_ms}, {now_ms}, 'admin', 'admin');
                    """.format(name=cluster_name, balancer=balancer, now_ms=now_ms))

                    is_local = (cluster_name == cluster_names[0])
                    pool.execute_with_retries("""
                        --!syntax_v1
                        UPSERT INTO `/Root/PQ/Config/V2/Cluster`
                            (name, enabled, local, balancer, weight)
                        VALUES
                            ('{name}', true, {local}, '{balancer}', 1000);
                    """.format(
                        name=cluster_name,
                        local='true' if is_local else 'false',
                        balancer='localhost',
                    ))

                all_quota_clusters = list(self.__cluster_ports.keys())
                for account_name in ('admin',) + self.__preinstalled_accounts:
                    for quota_cluster in all_quota_clusters:
                        pool.execute_with_retries("""
                            --!syntax_v1
                            UPSERT INTO `/Root/Quotas`
                                (Path, Cluster,
                                 WriteQuota, WriteQuotaStatic, WriteQuotaRolling, ReadQuota,
                                 CreationTimeMs, ModificationTimeMs, CreatedBy, ModifiedBy)
                            VALUES
                                ('{path}', '{cluster}',
                                 20971520, 0, 10485760, 1099511627776,
                                 {now_ms}, {now_ms}, 'admin', 'admin');
                        """.format(path=account_name, cluster=quota_cluster, now_ms=now_ms))

                pool.execute_with_retries("""
                    --!syntax_v1
                    UPSERT INTO `/Root/PQ/Config/V2/Versions` (name, version)
                    VALUES ('Cluster', 1);
                """)

        logger.info("CM tables pre-initialized")

    def _setup_cm_topics_consumers(self, cluster_ports):
        logger.info("Setting up topics and consumers")

        for cluster_name, cluster_port in cluster_ports.items():
            self._create_kesus_nodes(cluster_port)
            logger.info("Kesus created on cluster={}".format(cluster_name))

        cm_endpoint = self.__cm_endpoint
        assert cm_endpoint, "CM endpoint not set; _start_cm must run first"
        logger.info("Waiting for CM at {}".format(cm_endpoint))
        driver_config = ydb.DriverConfig(
            endpoint=cm_endpoint,
            database="/Root/logbroker-federation/{}".format((self.__preinstalled_accounts or ("admin",))[0]),
        )

        for cluster_name, cluster_port in cluster_ports.items():
            self._setup_pqdiscovery(cluster_port, cluster_name)

        for attempt in range(30):
            try:
                with ydb.Driver(driver_config) as d:
                    d.wait(timeout=5)
                logger.info("CM is ready (attempt {})".format(attempt))
                break
            except Exception as e:
                logger.info("CM not ready yet (attempt {}): {}".format(attempt, e))
                time.sleep(2)
        else:
            raise RuntimeError("CM did not become ready within 60s")

        for account in self.__preinstalled_accounts:
            database = "/logbroker-federation/{}".format(account)
            driver_config = ydb.DriverConfig(endpoint=cm_endpoint, database=database)
            with ydb.Driver(driver_config) as driver:
                driver.wait(timeout=10)
                tc = ydb.TopicClient(driver, ydb.TopicClientSettings())
                for attempt in range(3):
                    try:
                        consumerName = f"/logbroker-federation/{account}/consumer"
                        tc.create_topic("topic", consumers=[consumerName], min_active_partitions=1)
                        logger.info("Created topic for account={} via CM".format(account))
                        break
                    except Exception as e:
                        logger.info("CreateTopic attempt {} for account={} failed: {}".format(
                            attempt, account, e))
                        time.sleep(2)
                else:
                    raise RuntimeError("Failed to create topic for account={}".format(account))

        if self.__preinstalled_accounts:
            time.sleep(3)
        logger.info("Topics and consumers created, pqdiscovery populated")

    def _start_cm(self):
        assert self.__clusters
        logger.info('Starting config-manager')

        cm_logs_dir = yatest.common.output_path('config_manager_logs')
        if not os.path.isdir(cm_logs_dir):
            os.makedirs(cm_logs_dir)

        self.__cm_stderr_file = open(os.path.join(cm_logs_dir, 'err.log'), mode='w+b')

        with open('mirrorer_token', 'w') as f:
            f.write('root@builtin')

        meta_cluster_name = next(iter(self.__clusters))
        meta_cluster = self.__clusters[meta_cluster_name]
        meta_database = meta_cluster.domain_name
        meta_port = self.__cluster_ports[meta_cluster_name]

        os.environ["SERVERLESS_DATABASE_NAME_PREFIX"] = "logbroker-federation"
        os.environ["CREATE_ACCOUNTS_AS_DATABASES"] = "1"
        os.environ["SERVERLESS_DATABASE_PATH_PREFIX"] = meta_database
        os.environ["NO_YDBCP_MODE"] = "1"
        os.environ["MIRROR_AUTOSCALING_ENABLED"] = "true"
        os.environ["AUTOSCALING_ENABLED"] = "true"

        driver_config = ydb.DriverConfig(
            endpoint="localhost:{}".format(meta_port),
            database="/" + meta_database,
        )
        with ydb.Driver(driver_config) as ydb_driver:
            session = ydb.retry_operation_sync(lambda: ydb_driver.table_client.session().create())
            self._init_version_table(session)

        grpc_port = self.__port_manager.get_port()
        http_port = self.__port_manager.get_port()

        cm_endpoint = 'localhost:{}'.format(grpc_port)
        cm_config = (
            '\nProviderProxy {\nInstallations {\nName: "local_cm"\nEndpoint: "' + cm_endpoint + '"\n}\n}\n'
            'General {\nAccountsCountPerAbc: 10000\n}\n'
        )

        with open('cm_config.yaml', 'w') as f:
            f.write(cm_config)

        with open('lb_config_manager_endpoint.txt', 'w') as f:
            f.write(cm_endpoint)

        cm_binary = yatest.common.build_path('ydb/public/tools/federation_recipe/bin/cm-binary-test')

        command = [
            cm_binary,
            "--server", "localhost",
            "--port", str(meta_port),
            "--database", "/" + meta_database,
            "--dir", "/{}".format(meta_database),
            "-P", str(grpc_port),
            "-O", str(http_port),
            "--no-auth", "true",
            "--yt-sender-subject", "12345@tvm",
            "--mirrorer-subject", "root@builtin",
            "--mirrorer-token-file", "mirrorer_token",
            "--max-disabled-clusters", "1",
            "--logging-mode", "stderr",
            "--config", "cm_config.yaml",
        ]

        logger.info("Starting CM (first run) to create tables")
        init_daemon = process.execute(
            command,
            check_exit_code=False,
            cwd=yatest.common.work_path(),
            stderr=self.__cm_stderr_file,
            wait=False,
        )
        self.__cm_pid = init_daemon.process.pid
        self.__cm_command = command
        try:
            self._save_process_state()
            self._wait_for_cm_tables(meta_port, init_daemon)
        finally:
            try:
                os.kill(init_daemon.process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            init_daemon.process.wait(timeout=10)
            self.__cm_pid = None
            self.__cm_command = None
            self._save_process_state()

        self._pre_init_cm(meta_port)

        logger.info("Starting CM (second run) with pre-populated tables")
        retries_count = 5
        while retries_count:
            try:
                daemon = process.execute(
                    command,
                    check_exit_code=True,
                    cwd=yatest.common.work_path(),
                    stderr=self.__cm_stderr_file,
                    wait=False,
                )
                self.__cm_pid = daemon.process.pid
                self.__cm_command = command
                break
            except Exception as e:
                logger.error("Exception when trying to launch CM: {}".format(e))
                time.sleep(5)
                retries_count -= 1
        assert retries_count, "Failed to start CM"
        assert self.__cm_pid is not None
        self._save_process_state()

        self.__cm_endpoint = cm_endpoint

        _setenv("CM_PORT", str(grpc_port))
        logger.info("CM started on port {}".format(grpc_port))

    def _wait_preinstalled_topics_on_clusters(self, timeout_seconds=60, step_seconds=0.5):
        deadline = time.monotonic() + timeout_seconds
        pending = {
            (cluster_name, account)
            for cluster_name in self.__cluster_ports
            for account in self.__preinstalled_accounts
        }
        last_errors = {}
        drivers = {}
        try:
            for cluster_name, account in sorted(pending):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                database = "/Root/logbroker-federation/{}".format(account)
                driver = ydb.Driver(
                    ydb.DriverConfig(
                        endpoint="localhost:{}".format(self.__cluster_ports[cluster_name]),
                        database=database,
                    )
                )
                drivers[(cluster_name, account)] = driver
                try:
                    driver.wait(timeout=min(5.0, remaining))
                except Exception as e:
                    last_errors[(cluster_name, account)] = str(e)

            while pending:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RuntimeError(
                        "Preinstalled topics did not become ready within {}s: pending={} errors={}".format(
                            timeout_seconds, sorted(pending), last_errors
                        )
                    )
                for key in sorted(pending):
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    driver = drivers.get(key)
                    if driver is None:
                        continue
                    cluster_name, account = key
                    try:
                        # TopicClient has no request settings; bound the probe wall.
                        pool = futures.ThreadPoolExecutor(max_workers=1)
                        try:
                            fut = pool.submit(driver.topic_client.describe_topic, "topic")
                            fut.result(timeout=min(5.0, remaining))
                        finally:
                            pool.shutdown(wait=False, cancel_futures=True)
                        pending.remove(key)
                        last_errors.pop(key, None)
                        logger.info(
                            "Preinstalled topic ready on cluster=%s account=%s",
                            cluster_name,
                            account,
                        )
                    except Exception as e:
                        last_errors[key] = str(e)
                if pending:
                    time.sleep(min(step_seconds, max(0.0, deadline - time.monotonic())))
        finally:
            for driver in drivers.values():
                try:
                    driver.stop()
                except Exception:
                    pass

    def start(self, args=None):
        self._save_process_state()
        for name in list(self.__clusters.keys()):
            cluster, port = self._start_single_ydb(name)
            self._setup_ydb_cluster(name, cluster, port)
        self._start_cm()
        self._setup_cm_topics_consumers(self.__cluster_ports)
        self._wait_preinstalled_topics_on_clusters()
        if self.__mock_federation_discovery:
            self._start_mock_federation_discovery()

    def stop(self, args=None):
        if self.__discovery_server is not None:
            self.__discovery_server.stop(grace=0).wait()
            self.__discovery_server = None
        if self.__discovery_executor is not None:
            self.__discovery_executor.shutdown(wait=True)
            self.__discovery_executor = None
        self.__discovery_endpoint = None

        if self.__cm_pid is not None:
            logger.info('Stopping CM, pid = {}'.format(self.__cm_pid))
            try:
                os.kill(self.__cm_pid, signal.SIGKILL)
            except OSError:
                pass

        for name, cluster in self.__clusters.items():
            if cluster is not None:
                logger.info("Stop ydb cluster {}".format(name))
                try:
                    cluster.stop()
                except Exception as e:
                    logger.error("Error stopping cluster {}: {}".format(name, e))
