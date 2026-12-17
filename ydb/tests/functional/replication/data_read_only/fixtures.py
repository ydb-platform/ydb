from contextlib import contextmanager

import grpc
import ydb

from ydb.public.api.grpc import ydb_cms_v1_pb2_grpc, ydb_operation_v1_pb2_grpc, ydb_table_v1_pb2_grpc
from ydb.public.api.protos import ydb_cms_pb2, ydb_operation_pb2, ydb_status_codes_pb2, ydb_table_pb2, ydb_value_pb2
from ydb.tests.library.common.types import Erasure
from ydb.tests.library.common.wait_for import wait_for
from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator
from ydb.tests.library.harness.kikimr_runner import KiKiMR

ADMIN = "root@builtin"
AUTH = (("x-ydb-auth-ticket", ADMIN),)
SOURCE = "/Root/source"
DESTINATION = "/Root/destination"
TIMEOUT = 90
RPC_TIMEOUT = 10
TTL_RUN_INTERVAL = 1
FROZEN_WRITES = "Database is frozen for writes"
NO_RETRIES = ydb.RetrySettings(max_retries=0, max_session_acquire_timeout=RPC_TIMEOUT)


@contextmanager
def database(path, *, ttl_run_interval=None, extra_feature_flags=()):
    config = KikimrConfigGenerator(
        nodes=1,
        erasure=Erasure.NONE,
        default_clusteradmin=ADMIN,
        extra_grpc_services=["replication"],
        extra_feature_flags=[
            "enable_async_replication_schema_changes",
            "enable_topic_replication",
            "enable_insecure_mirror_factory",
            *extra_feature_flags,
        ],
    )
    cluster = KiKiMR(config, cluster_name=path.rsplit("/", 1)[-1])
    cluster.start()
    try:
        endpoint = cluster.nodes[1].endpoint
        if ttl_run_interval is None:
            cluster.create_database(path, storage_pool_units_count={"hdd": 1}, token=ADMIN)
        else:
            with grpc.insecure_channel(endpoint) as channel:
                request = ydb_cms_pb2.CreateDatabaseRequest(path=path)
                request.operation_params.operation_mode = ydb_operation_pb2.OperationParams.ASYNC
                request.resources.storage_units.add(unit_kind="hdd", count=1)
                request.database_quotas.ttl_min_run_internal_seconds = ttl_run_interval
                cms = ydb_cms_v1_pb2_grpc.CmsServiceStub(channel)
                operation = cms.CreateDatabase(request, metadata=AUTH, timeout=RPC_TIMEOUT).operation
                wait_for_cms_operation(channel, operation)
        cluster.register_and_start_slots(path, count=1)
        with ydb.Driver(endpoint=endpoint, database=path, credentials=ydb.AccessTokenCredentials(ADMIN)) as driver:
            driver.wait(timeout=TIMEOUT)
            yield endpoint, driver
    finally:
        cluster.stop()


def query(pool, sql, *, timeout=RPC_TIMEOUT):
    return pool.execute_with_retries(
        sql, retry_settings=NO_RETRIES, settings=ydb.BaseRequestSettings().with_timeout(timeout)
    )


def wait_for_cms_operation(channel, operation):
    operations = ydb_operation_v1_pb2_grpc.OperationServiceStub(channel)

    def finished():
        nonlocal operation
        if not operation.ready:
            assert operation.id, operation
            operation = operations.GetOperation(
                ydb_operation_pb2.GetOperationRequest(id=operation.id), metadata=AUTH, timeout=RPC_TIMEOUT
            ).operation
        return operation.ready

    assert wait_for(finished, timeout_seconds=TIMEOUT), operation
    assert operation.status == ydb_status_codes_pb2.StatusIds.SUCCESS, operation


def set_data_read_only(channel, enabled):
    request = ydb_cms_pb2.AlterDatabaseRequest(path=SOURCE, data_read_only=enabled)
    request.operation_params.operation_mode = ydb_operation_pb2.OperationParams.ASYNC
    cms = ydb_cms_v1_pb2_grpc.CmsServiceStub(channel)
    operation = cms.AlterDatabase(request, metadata=AUTH, timeout=RPC_TIMEOUT).operation
    assert operation.id, operation
    wait_for_cms_operation(channel, operation)


def create_ttl_table(channel, database_path, table_name):
    request = ydb_table_pb2.CreateTableRequest(path=f"{database_path}/{table_name}", primary_key=["id"])
    request.columns.add(name="id").type.type_id = ydb_value_pb2.Type.UINT64
    request.columns.add(name="expires_at").type.type_id = ydb_value_pb2.Type.UINT64
    ttl_settings = request.ttl_settings.value_since_unix_epoch
    ttl_settings.column_name = "expires_at"
    ttl_settings.column_unit = ydb_table_pb2.ValueSinceUnixEpochModeSettings.UNIT_SECONDS
    request.ttl_settings.run_interval_seconds = TTL_RUN_INTERVAL
    table = ydb_table_v1_pb2_grpc.TableServiceStub(channel)
    operation = table.CreateTable(
        request, metadata=AUTH + (("x-ydb-database", database_path),), timeout=RPC_TIMEOUT
    ).operation
    assert operation.ready, operation
    ydb.issues._process_response(operation)
