import json
import os
from contextlib import contextmanager
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlparse
from urllib.request import Request, urlopen

import grpc
import yaml
import yatest.common
import ydb

from ydb.core.protos import grpc_pb2_grpc, msgbus_pb2
from ydb.public.api.grpc import ydb_operation_v1_pb2_grpc
from ydb.public.api.grpc.draft import ydb_dynamic_config_v1_pb2_grpc, ydb_replication_v1_pb2_grpc
from ydb.public.api.protos import ydb_operation_pb2, ydb_status_codes_pb2
from ydb.public.api.protos.draft import ydb_dynamic_config_pb2, ydb_replication_pb2
from ydb.tests.library.common.msgbus_types import SchemeStatus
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
WRITES_DISABLED = "Client data writes are disabled"
WRITE_FLAG = "EnableClientModifications"
TTL_CONTROL = "SchemeShardControls.AllowConditionalEraseOperations"
REPLICATION_CONSUMER = "replicationConsumer"
DRAIN_COUNTERS = (
    "DataShard/TxInFly",
    "DataShard/TotalProposeQueueSize",
    "DataShard/VolatileTxInFlight",
    "DataShard/ImmediateWriteTxInFly",
    "DataShard/ChangeQueueSize",
)
NO_RETRIES = ydb.RetrySettings(max_retries=0, max_session_acquire_timeout=RPC_TIMEOUT)


@contextmanager
def database(path, *, extra_feature_flags=()):
    config = KikimrConfigGenerator(
        nodes=1,
        erasure=Erasure.NONE,
        default_clusteradmin=ADMIN,
        extra_grpc_services=["replication"],
        extra_feature_flags=[
            "enable_async_replication_schema_changes",
            *extra_feature_flags,
        ],
    )
    cluster = KiKiMR(config, cluster_name=path.rsplit("/", 1)[-1])
    cluster.start()
    try:
        endpoint = cluster.nodes[1].endpoint
        with grpc.insecure_channel(endpoint) as channel:
            initialize_dynamic_config(channel, config.yaml_config["feature_flags"])
        cluster.create_database(path, storage_pool_units_count={"hdd": 1}, token=ADMIN)
        slots = cluster.register_and_start_slots(path, count=1)
        monitor_urls = tuple(f"http://{slot.host}:{slot.mon_port}" for slot in slots)
        with ydb.Driver(endpoint=endpoint, database=path, credentials=ydb.AccessTokenCredentials(ADMIN)) as driver:
            driver.wait(timeout=TIMEOUT)
            yield endpoint, driver, monitor_urls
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


def _read_monitor(monitor_url, route, **params):
    url = f"{monitor_url}{route}"
    if params:
        url += f"?{urlencode(params)}"
    try:
        with urlopen(Request(url, headers={"Authorization": ADMIN}), timeout=RPC_TIMEOUT) as response:
            return response.read().decode("utf-8")
    except HTTPError as error:
        if error.code not in (502, 503, 504):
            raise
    except (URLError, TimeoutError):
        pass
    return None


def set_client_modifications(channel, path, monitor_urls, *, enabled):
    assert monitor_urls, path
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

    observed = {}
    ttl_value = f"name='{TTL_CONTROL}' type='text' value='{int(enabled)}'"

    def applied():
        for monitor_url in monitor_urls:
            reply = _read_monitor(monitor_url, "/viewer/feature_flags", direct="true", features=WRITE_FLAG)
            databases = json.loads(reply).get("Databases", []) if reply else []
            flags = (
                flag
                for database in databases
                if database.get("Name") == path
                for flag in database.get("FeatureFlags", [])
                if flag.get("Name") == WRITE_FLAG
            )
            flag = next(flags, {})
            controls = _read_monitor(monitor_url, "/actors/icb")
            observed[monitor_url] = (flag.get("Current", flag.get("Default")), ttl_value in (controls or ""))
        return all(flag is enabled and ttl_matches for flag, ttl_matches in observed.values())

    assert wait_for(applied, timeout_seconds=TIMEOUT), (path, enabled, ttl_value, observed)


def describe_path(channel, path, *, partitions=False):
    request = msgbus_pb2.TSchemeDescribe(Path=path, SecurityToken=ADMIN)
    request.Options.ReturnPartitioningInfo = partitions
    response = grpc_pb2_grpc.TGRpcServerStub(channel).SchemeDescribe(request, timeout=RPC_TIMEOUT)
    if response.SchemeStatus == SchemeStatus.StatusPathDoesNotExist:
        return None
    assert response.HasField("PathDescription") and response.SchemeStatus == SchemeStatus.StatusSuccess, response
    return response.PathDescription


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


def wait_for_replication_drain(channel, monitor_urls, driver, items):
    # A Viewer request can read tablet counters from any serving node.
    monitor_url = monitor_urls[0]
    shards = {}
    for item in items:
        schema = describe_path(channel, item.source_path, partitions=True)
        assert schema is not None, item
        tablet_ids = {partition.DatashardId for partition in schema.TablePartitions}
        assert tablet_ids and 0 not in tablet_ids and item.source_changefeed_name, item
        shards[item.source_path] = tablet_ids
    assert shards, "Replication must have targets before switchover"

    observed = {}
    clean_samples = 0

    def drained():
        nonlocal clean_samples
        for table in shards:
            reply = _read_monitor(
                monitor_url, "/viewer/json/tabletcounters", path=table, aggregate="false", timeout=RPC_TIMEOUT * 1000
            )
            samples = (json.loads(reply) or {}) if reply else {}
            observed[table] = {}
            for tablet_id, data in samples.items():
                counters = data.get("TabletCounters", {}).get("AppCounters", {}).get("SimpleCounters", [])
                observed[table][int(tablet_id)] = {
                    counter["Name"]: int(counter["Value"])
                    for counter in counters
                    if counter.get("Name") in DRAIN_COUNTERS and "Value" in counter
                }

        all_clean = all(
            observed[table].keys() == tablet_ids
            and all(counters.get(name) == 0 for counters in observed[table].values() for name in DRAIN_COUNTERS)
            for table, tablet_ids in shards.items()
        )
        clean_samples = clean_samples + 1 if all_clean else 0
        # The default poll interval separates the two samples by at least one second.
        return clean_samples >= 2

    assert wait_for(drained, timeout_seconds=TIMEOUT), (shards, observed)

    pending = [f"{item.source_path}/{item.source_changefeed_name}" for item in items]

    def caught_up(path):
        description = driver.topic_client.describe_consumer(path, REPLICATION_CONSUMER, include_stats=True)
        return bool(description.partitions) and all(
            part.partition_stats is not None
            and part.partition_consumer_stats is not None
            and part.partition_consumer_stats.committed_offset >= part.partition_stats.partition_end
            for part in description.partitions
        )

    def all_committed():
        pending[:] = [path for path in pending if not caught_up(path)]
        return not pending

    assert wait_for(all_committed, timeout_seconds=TIMEOUT), pending


def run_s3_operation(endpoint, database_path, operation, bucket, items, *, check=None):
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
