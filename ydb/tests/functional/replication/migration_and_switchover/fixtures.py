import json
import os
from contextlib import contextmanager
from urllib.parse import urlparse

import grpc
import yaml
import yatest.common
import ydb

from ydb.public.api.grpc import ydb_cms_v1_pb2_grpc, ydb_operation_v1_pb2_grpc, ydb_table_v1_pb2_grpc
from ydb.public.api.grpc.draft import ydb_dynamic_config_v1_pb2_grpc, ydb_replication_v1_pb2_grpc
from ydb.public.api.protos import ydb_cms_pb2, ydb_operation_pb2, ydb_status_codes_pb2, ydb_table_pb2, ydb_value_pb2
from ydb.public.api.protos.draft import ydb_dynamic_config_pb2, ydb_replication_pb2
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
WRITES_DISABLED = "Client data writes are disabled"
NO_RETRIES = ydb.RetrySettings(max_retries=0, max_session_acquire_timeout=RPC_TIMEOUT)


@contextmanager
def database(
    path, *, ttl_run_interval=None, extra_feature_flags=(), extra_grpc_services=(), query_service_config=None
):
    config = KikimrConfigGenerator(
        nodes=1,
        erasure=Erasure.NONE,
        default_clusteradmin=ADMIN,
        extra_grpc_services=["replication", *extra_grpc_services],
        query_service_config=query_service_config,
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
        with grpc.insecure_channel(endpoint) as channel:
            initialize_dynamic_config(channel, config.yaml_config["feature_flags"])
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


def wait_for_cms_operation(channel, operation, *, database_path=None):
    operations = ydb_operation_v1_pb2_grpc.OperationServiceStub(channel)
    metadata = AUTH if database_path is None else AUTH + (("x-ydb-database", database_path),)

    def finished():
        nonlocal operation
        if not operation.ready:
            assert operation.id, operation
            operation = operations.GetOperation(
                ydb_operation_pb2.GetOperationRequest(id=operation.id), metadata=metadata, timeout=RPC_TIMEOUT
            ).operation
        return operation.ready

    assert wait_for(finished, timeout_seconds=TIMEOUT), operation
    assert operation.status == ydb_status_codes_pb2.StatusIds.SUCCESS, operation


def initialize_dynamic_config(channel, feature_flags):
    config = {
        "metadata": {"kind": "MainConfig", "cluster": "", "version": 0},
        "config": {"yaml_config_enabled": True, "feature_flags": feature_flags},
        "allowed_labels": {"tenant": {"type": "string"}},
        "selector_config": [],
    }
    client = ydb_dynamic_config_v1_pb2_grpc.DynamicConfigServiceStub(channel)
    request = ydb_dynamic_config_pb2.SetConfigRequest(config=yaml.safe_dump(config))
    wait_for_cms_operation(channel, client.SetConfig(request, metadata=AUTH, timeout=RPC_TIMEOUT).operation)


def set_client_modifications(channel, path, *, enabled):
    client = ydb_dynamic_config_v1_pb2_grpc.DynamicConfigServiceStub(channel)
    operation = client.GetConfig(
        ydb_dynamic_config_pb2.GetConfigRequest(), metadata=AUTH, timeout=RPC_TIMEOUT
    ).operation
    assert operation.ready and operation.status == ydb_status_codes_pb2.StatusIds.SUCCESS, operation
    result = ydb_dynamic_config_pb2.GetConfigResult()
    assert operation.result.Unpack(result) and len(result.config) == 1, operation
    config = yaml.safe_load(result.config[0])

    # The test clusters each have one tenant. Preserve their startup feature flags.
    description = f"ydbcp database read only {path}"
    selectors = [entry for entry in config["selector_config"] if entry["description"] != description]
    if not enabled:
        selectors.append(
            {
                "description": description,
                "selector": {"tenant": path},
                "config": {
                    "feature_flags": {**config["config"]["feature_flags"], "enable_client_modifications": False},
                    "immediate_controls_config": {
                        "scheme_shard_controls": {"allow_conditional_erase_operations": 0},
                    },
                },
            }
        )
    config["selector_config"] = selectors
    request = ydb_dynamic_config_pb2.ReplaceConfigRequest(config=yaml.safe_dump(config))
    wait_for_cms_operation(channel, client.ReplaceConfig(request, metadata=AUTH, timeout=RPC_TIMEOUT).operation)


def wait_for_write_policy(pool, probe, *, enabled):
    def applied():
        try:
            query(pool, probe)
        except ydb.PreconditionFailed as error:
            assert WRITES_DISABLED in str(error), error
            return not enabled
        return enabled

    assert wait_for(applied, timeout_seconds=TIMEOUT), f"Client writes did not become enabled={enabled}"


def describe_replication(channel, database_path, path):
    client = ydb_replication_v1_pb2_grpc.ReplicationServiceStub(channel)
    operation = client.DescribeReplication(
        ydb_replication_pb2.DescribeReplicationRequest(path=path),
        metadata=AUTH + (("x-ydb-database", database_path),),
        timeout=RPC_TIMEOUT,
    ).operation
    assert operation.ready, operation
    ydb.issues._process_response(operation)
    result = ydb_replication_pb2.DescribeReplicationResult()
    assert operation.result.Unpack(result), operation
    assert result.WhichOneof("state") != "error", result
    return result


def replication_consumers(items, topic_paths):
    for item in items:
        assert item.source_changefeed_name, item
        if item.source_path in topic_paths:
            yield item.source_path, item.source_changefeed_name
        else:
            # Secondary index targets can report the parent index in source_path.
            table_path = SOURCE + item.destination_path.removeprefix(DESTINATION)
            yield f"{table_path}/{item.source_changefeed_name}", "replicationConsumer"


def wait_for_replication_commits(driver, consumers):
    def caught_up(path, consumer):
        description = driver.topic_client.describe_consumer(path, consumer, include_stats=True)
        return bool(description.partitions) and all(
            part.partition_stats is not None
            and part.partition_consumer_stats is not None
            and part.partition_consumer_stats.committed_offset >= part.partition_stats.partition_end
            for part in description.partitions
        )

    pending = list(consumers)
    assert pending, "Replication must have targets before switchover"

    def all_committed():
        pending[:] = [(path, consumer) for path, consumer in pending if not caught_up(path, consumer)]
        return not pending

    assert wait_for(all_committed, timeout_seconds=TIMEOUT), pending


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


def run_s3_operation(endpoint, database_path, operation, bucket, items, *, extra_args=(), check=None):
    def cli(*args):
        return yatest.common.execute(
            [
                yatest.common.binary_path("ydb/apps/ydb/ydb"),
                "--endpoint",
                f"grpc://{endpoint}",
                "--database",
                database_path,
                *args,
            ],
            env={**os.environ, "YDB_TOKEN": ADMIN},
            timeout=TIMEOUT,
        ).stdout

    s3 = urlparse(os.environ["S3_ENDPOINT"])
    item_args = [
        arg for source, destination in items for arg in ("--item", f"Source={source},Destination={destination}")
    ]
    result = json.loads(
        cli(
            operation,
            "s3",
            "--s3-endpoint",
            s3.netloc,
            "--scheme",
            s3.scheme,
            "--bucket",
            bucket,
            "--access-key",
            "test",
            "--secret-key",
            "test",
            "--use-virtual-addressing",
            "false",
            *item_args,
            *extra_args,
            "--format",
            "proto-json-base64",
        )
    )
    operation_id = result["id"]

    def finished():
        nonlocal result
        if check is not None:
            check()
        result = json.loads(cli("operation", "get", operation_id, "--format", "proto-json-base64"))
        return result.get("ready", False)

    assert wait_for(finished, timeout_seconds=TIMEOUT), result
    assert result.get("status") == "SUCCESS", result
    cli("operation", "forget", operation_id)
