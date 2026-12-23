import copy
import json
import logging
import os
import socket
import tempfile
import time
import yatest.common
import yaml
import ydb
import pytest
import random
import requests
import re

from collections import defaultdict
from contextlib import contextmanager
from typing import List, Dict, Optional, Self

from ydb.public.api.protos.ydb_status_codes_pb2 import StatusIds
from ydb.tests.library.common.wait_for import wait_for
from ydb.tests.library.common.types import Erasure
from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator
from ydb.tests.library.harness.kikimr_runner import KiKiMR
from ydb.tests.tools.datastreams_helpers.control_plane import Endpoint
from ydb.tests.tools.datastreams_helpers.control_plane import create_stream
from ydb.tests.tools.datastreams_helpers.control_plane import create_read_rule
from ydb.tests.tools.datastreams_helpers.data_plane import read_stream
from ydb.tests.tools.datastreams_helpers.test_yds_base import TestYdsBase
from ydb.tests.tools.fq_runner.kikimr_metrics import load_metrics, Sensors
from ydb.tests.tools.fq_runner.kikimr_runner import plain_or_under_sanitizer_wrapper
from ydb.tests.library.harness.util import LogLevels

logger = logging.getLogger(__name__)


def max_json_depth(value):
    if isinstance(value, dict):
        return 1 + max((max_json_depth(v) for v in value.values()), default=0)

    if isinstance(value, list):
        return 1 + max((max_json_depth(item) for item in value), default=0)

    return 0


def set_test_env(request):
    param = getattr(request, "param", {})
    checkpointing_period_ms = param.get("checkpointing_period_ms", "200")
    os.environ["YDB_TEST_DEFAULT_CHECKPOINTING_PERIOD_MS"] = checkpointing_period_ms
    os.environ["YDB_TEST_NODES_MANAGER_CHECK_PERIOD_MS"] = param.get("nodes_manager_check_period_ms", "5000")
    os.environ["YDB_TEST_NODES_MANAGER_START_DELAY_MS"] = param.get("nodes_manager_start_delay_ms", "5000")
    os.environ["YDB_TEST_LEASE_DURATION_SEC"] = param.get("lease_duration_sec", "5")
    os.environ["YDB_TEST_LEASE_CHECK_STARTUP_TIMEOUT_SEC"] = param.get("lease_check_startup_timeout_sec", "1")
    rebalancing_timeout_ms = param.get("rebalancing_timeout_ms", "60000")
    os.environ["YDB_TEST_ROW_DISPATCHER_REBALANCING_TIMEOUT_MS"] = rebalancing_timeout_ms
    os.environ["YDB_TEST_ROW_DISPATCHER_START_SESSION_TIMEOUT_SEC"] = param.get(
        "row_dispatcher_start_session_timeout_sec", "1"
    )


def get_ydb_config(request, enable_fq_connector=None):
    param = getattr(request, "param", {})
    enable_watermarks = param.get("enable_watermarks", True)
    enable_watermarks_advanced = param.get("enable_watermarks_advanced", True)
    enable_shared_reading_in_streaming_queries = param.get("enable_shared_reading_in_streaming_queries", True)
    enable_streaming_queries = param.get("enable_streaming_queries", True)
    enable_streaming_partition_balancing = param.get("use_partition_balancing", True)
    enable_user_attributes_in_topic_query = param.get("enable_user_attributes_in_topic_query", True)
    is_compatibility_tests = param.get("is_compatibility_tests", False)

    enable_external_data_sources = param.get("enable_external_data_sources", True)
    enable_dq_source_stream_lookup_join = param.get("enable_dq_source_stream_lookup_join", True)
    enable_kqp_constraints_transformer = param.get("enable_kqp_constraints_transformer", True)
    enable_dq_source_stream_lookup_join_local_lookups = param.get(
        "enable_dq_source_stream_lookup_join_local_lookups", True
    )
    enable_dq_source_stream_lookup_join_fullscan = param.get("enable_dq_source_stream_lookup_join_fullscan", True)
    enable_dq_source_stream_lookup_join_shuffle_mode = param.get(
        "enable_dq_source_stream_lookup_join_shuffle_mode", True
    )
    enable_streaming_aggregation = param.get("enable_streaming_aggregation", True)

    extra_feature_flags = {
        "enable_streaming_queries_counters",
        "enable_topics_sql_io_operations",
        "enable_streaming_queries_pq_sink_deduplication",
        "enable_external_data_source_auth_method_iam",
        "allow_ydb_requests_without_database",
        "enable_updating_partitions_on_streaming_query_restart",
        "enable_pq_source_rescaling",
    }
    disabled_feature_flags = []

    if param.get("enable_exactly_once_topics_writing", False):
        extra_feature_flags.update({"enable_exactly_once_topics_writing", "enable_topic_deferred_publish"})

    for flag in (
        "enable_streaming_aggregation_advanced",
        "enable_streaming_query_read_from",
        "enable_streaming_query_scheme_operations",
        "enable_streaming_query_state_recompute",
        "enable_shared_reading_structured_json_parsing",
        "enable_updating_partitions_on_streaming_query_restart",
        "enable_dq_source_stream_lookup_join_local_lookups",
        "enable_pq_source_rescaling",
    ):
        if flag in param:
            if param[flag]:
                extra_feature_flags.add(flag)
            else:
                disabled_feature_flags.append(flag)
    if enable_shared_reading_in_streaming_queries:
        extra_feature_flags.add("enable_shared_reading_in_streaming_queries")
    else:
        disabled_feature_flags.append("enable_shared_reading_in_streaming_queries")

    disabled_feature_flags.append("enable_streaming_query_scheme_operations")
    if enable_streaming_queries:
        extra_feature_flags.add("enable_streaming_queries")
    else:
        disabled_feature_flags.append("enable_streaming_queries")

    if enable_dq_source_stream_lookup_join_local_lookups:
        extra_feature_flags.add("enable_dq_source_stream_lookup_join_local_lookups")

    if enable_dq_source_stream_lookup_join_fullscan:
        extra_feature_flags.add("enable_dq_source_stream_lookup_join_fullscan")
    if enable_dq_source_stream_lookup_join_shuffle_mode:
        extra_feature_flags.add("enable_dq_source_stream_lookup_join_shuffle_mode")

    if enable_user_attributes_in_topic_query:
        extra_feature_flags.add("enable_user_attributes_in_topic_query")
    else:
        disabled_feature_flags.append("enable_user_attributes_in_topic_query")
    if enable_kqp_constraints_transformer:
        extra_feature_flags.add("enable_kqp_constraints_transformer")
    else:
        disabled_feature_flags.append("enable_kqp_constraints_transformer")

    iam_emulator_endpoint = os.environ.get("IAM_EMULATOR_ENDPOINT", "localhost:6666")

    if enable_external_data_sources:
        extra_feature_flags.add("enable_external_data_sources")
    else:
        disabled_feature_flags.append("enable_external_data_sources")

    if enable_streaming_aggregation:
        extra_feature_flags.add("enable_streaming_aggregation")
    else:
        disabled_feature_flags.append("enable_streaming_aggregation")

    replication_config = {
        "iam_service_control": {
            "endpoint": iam_emulator_endpoint,
            "service_id": "ydb",
            "microservice_id": "data-plane",
            "resource_type": "resource-manager.cloud",
            "enable_ssl": False,
        },
    }

    config = KikimrConfigGenerator(
        erasure=Erasure.NONE,
        additional_log_configs={
            'GRPC_LIBRARY': LogLevels.CRIT,
            **(param.get("log_levels") or {}),
        },
        pq_client_service_types=["yandex-query"],
        extra_feature_flags=extra_feature_flags,
        disabled_feature_flags=disabled_feature_flags,
        query_service_config={
            "available_external_data_sources": ["ObjectStorage", "Ydb"],
            "enable_match_recognize": True,
        },
        table_service_config={
            "dq_channel_version": 2,
            "enable_watermarks": enable_watermarks,
            "enable_watermarks_advanced": enable_watermarks_advanced,
            "enable_streaming_partition_balancing": enable_streaming_partition_balancing,
            "enable_compile_cache_warmup": False,
            "enable_channel_memory_tracking": False,  # Remove after fix https://github.com/ydb-platform/ydb/issues/46891
            "enable_dq_source_stream_lookup_join": enable_dq_source_stream_lookup_join,
            "query_limits": {
                "result_rows_limit": 20,
            },
        },
        replication_config=replication_config,
        default_clusteradmin="root@builtin",
        use_in_memory_pdisks=False,
    )

    if enable_fq_connector:
        config.yaml_config["query_service_config"]["generic"] = {
            "connector": {
                "use_ssl": False,
                "endpoint": {
                    "host": enable_fq_connector.connector.grpc_host,
                    "port": enable_fq_connector.connector.grpc_port,
                },
            },
        }

    if "auth_config" not in config.yaml_config:
        config.yaml_config["auth_config"] = {}

    if not is_compatibility_tests:
        config.yaml_config["auth_config"]["local_metadata_service"] = {
            "host": os.environ.get("VM_METADATA_EMULATOR_HOST", "localhost"),
            "port": int(os.environ.get("VM_METADATA_EMULATOR_PORT", 80)),
        }

    config.yaml_config["auth_config"]["access_service_endpoint"] = iam_emulator_endpoint
    config.yaml_config["auth_config"]["use_access_service_tls"] = False
    return config


def counter_nodes(cluster: KiKiMR) -> dict:
    # Tests that create a tenant database run streaming queries on dynamic nodes (slots).
    # Compatibility tests use only static nodes, so fall back to them when no slots exist.
    return cluster.slots if cluster.slots else cluster.nodes


def monitoring_endpoint(cluster: KiKiMR, node_id: int) -> str:
    node = counter_nodes(cluster)[node_id]
    return f"http://localhost:{node.mon_port}"


def get_sensors(cluster: KiKiMR, node_id: int, counters: str) -> Sensors:
    url = monitoring_endpoint(cluster, node_id) + "/counters/counters={}/json".format(counters)
    return load_metrics(url)


def get_checkpoint_coordinator_metric(
    cluster: KiKiMR, path: str, metric_name: str, expect_counters_exist: bool = False
) -> int:
    sensor_sum = 0
    found = False
    for node_id in counter_nodes(cluster):
        sensor = get_sensors(cluster, node_id, "kqp").find_sensor(
            {"path": path, "subsystem": "checkpoint_coordinator", "sensor": metric_name}
        )
        if sensor is not None:
            found = True
            sensor_sum += sensor
    assert found or not expect_counters_exist, f"Metric '{metric_name}' not found on path '{path}'"
    return sensor_sum


def get_completed_checkpoints(cluster: KiKiMR, path: str, expect_counters_exist: bool = False) -> int:
    return get_checkpoint_coordinator_metric(
        cluster, path, "CompletedCheckpoints", expect_counters_exist=expect_counters_exist
    )


def wait_completed_checkpoints(
    cluster: KiKiMR,
    path: str,
    timeout: int = plain_or_under_sanitizer_wrapper(120, 150),
    checkpoints_count=2,
    wait_delta: bool = True,
    expect_counters_exist: bool = False,
) -> None:
    if wait_delta:
        current = get_completed_checkpoints(cluster, path, expect_counters_exist=expect_counters_exist)
        checkpoints_count = current + checkpoints_count

    deadline = time.time() + timeout
    while True:
        completed = get_completed_checkpoints(cluster, path, expect_counters_exist=expect_counters_exist)
        if completed >= checkpoints_count:
            break
        assert (
            time.time() < deadline
        ), f"Wait checkpoint failed, actual completed: {completed}, expected {checkpoints_count}"
        time.sleep(plain_or_under_sanitizer_wrapper(0.5, 2))


def wait_zero_checkpoint(cluster: KiKiMR, path: str) -> None:
    # A retried CREATE can return after the query has already completed its first checkpoint.
    wait_completed_checkpoints(
        cluster,
        path,
        timeout=plain_or_under_sanitizer_wrapper(plain=120, sanitized=300),
        checkpoints_count=1,
        wait_delta=False,
    )


class YdbClient:
    WAIT_TIMEOUT: int = 30

    def __fail_retry_callback(self, e):
        self.retry_settings.on_ydb_error_callback(e)
        raise RuntimeError(e)

    def __init__(self, driver: ydb.Driver, owns_driver: bool = False):
        self.owns_driver = owns_driver
        self.driver = driver
        if self.owns_driver:
            self.driver.wait(self.WAIT_TIMEOUT, fail_fast=True)

        self.session_pool = ydb.QuerySessionPool(self.driver)
        self.retry_settings = ydb.RetrySettings(
            on_ydb_error_callback=lambda e: logger.error(f"Query execution failed and may be retried: {e}"),
        )

    @classmethod
    def from_driver_config(
        cls, endpoint: str, database: str, token: str = "root@builtin", enable_discovery: bool = True
    ) -> Self:
        driver_config = ydb.DriverConfig(endpoint, database, auth_token=token, disable_discovery=not enable_discovery)
        driver = ydb.Driver(driver_config)
        return cls(driver, True)

    def stop(self):
        self.session_pool.stop()
        if self.owns_driver:
            self.driver.stop()

    def query(self, statement: str, fail_fast: bool = False, timeout: Optional[float] = None):
        retry_settings = copy.copy(self.retry_settings)
        if fail_fast:
            retry_settings.on_ydb_error_callback = lambda e: self.__fail_retry_callback(e)
        settings = None
        if timeout is not None:
            settings = ydb.BaseRequestSettings().with_timeout(timeout)
        return self.session_pool.execute_with_retries(statement, settings=settings, retry_settings=retry_settings)

    def query_async(self, statement: str, timeout: Optional[float] = None):
        settings = None
        if timeout is not None:
            settings = ydb.BaseRequestSettings().with_timeout(timeout)
        return self.session_pool.execute_with_retries_async(
            statement, settings=settings, retry_settings=self.retry_settings
        )

    def create_external_data_source(
        self, source_name: str, endpoint: str, database: str, shared_reading: bool = False
    ) -> None:
        self.query(f'''
            CREATE EXTERNAL DATA SOURCE `{source_name}` WITH (
                SOURCE_TYPE = 'Ydb',
                LOCATION = '{endpoint}',
                DATABASE_NAME = '{database}',
                {"SHARED_READING = 'TRUE'," if shared_reading else ""}
                AUTH_METHOD = 'NONE'
            );
        ''')

    def topic_write(
        self,
        topic: str,
        messages: list[str | bytes | ydb.TopicWriterMessage],
        timeout: int = plain_or_under_sanitizer_wrapper(120, 150),
        *args,
        **kwargs,
    ) -> None:
        writer = self.driver.topic_client.writer(topic, *args, **kwargs)

        try:
            writer.write_with_ack(messages, timeout=timeout)
        finally:
            writer.close(flush=False, timeout=timeout)

    def topic_read(
        self,
        topic: str,
        consumer: str,
        messages_count: int,
        timeout: Optional[float] = None,
        commit: bool = True,
        *,
        allow_partial: bool = False,
        decode: bool = True,
    ) -> list[str | bytes]:
        """Read payloads and wait for commit acknowledgments.

        With allow_partial, return messages received before the read timeout.
        """
        if timeout is None:
            timeout = plain_or_under_sanitizer_wrapper(30, 300)
        deadline = time.monotonic() + timeout
        messages = []

        with self.driver.topic_client.reader(topic, consumer=consumer) as reader:
            while len(messages) < messages_count:
                remaining = deadline - time.monotonic()
                try:
                    if remaining <= 0:
                        raise TimeoutError(f"Timed out reading {messages_count} messages from {topic}")
                    message = reader.receive_message(timeout=remaining)
                except TimeoutError:
                    if allow_partial:
                        break
                    raise

                if commit:
                    reader.commit_with_ack(message, timeout=max(0, deadline - time.monotonic()))

                data = message.data
                messages.append(data.decode() if decode and isinstance(data, bytes) else data)

        return messages

    def topic_read_until(
        self,
        topic: str,
        consumer: str,
        messages_count: int,
        timeout: int = plain_or_under_sanitizer_wrapper(30, 300),
        commit: bool = True,
    ) -> list[str]:
        deadline = time.monotonic() + timeout

        with self.driver.topic_client.reader(topic, consumer=consumer) as reader:

            def _read_batch() -> list[str]:
                remaining = deadline - time.monotonic()
                batch = reader.receive_batch(timeout=remaining)

                if commit:
                    reader.commit(batch)

                datas = [message.data for message in batch.messages]
                return [data.decode() if isinstance(data, bytes) else str(data) for data in datas]

            result: list[str] = []
            while len(result) < messages_count:
                result.extend(_read_batch())
            return result

    def wait_connection(self, timeout=5):
        self.driver.wait(timeout, fail_fast=True)


_SECTIONS_FOR_CMS = [
    "table_service_config",
    "federated_query_config",
    "log_config",
]


def _replace_config_via_cms(cluster, full_yaml_config, metadata=None):
    """Upload using current CMS metadata, or initial metadata for the first upload."""
    if metadata is None:
        metadata = {
            "kind": "MainConfig",
            "version": 0,
            "cluster": "",
        }
    wrapped = {
        "metadata": metadata,
        "config": full_yaml_config,
    }
    logger.info("Config to be uploaded to CMS:\n%s", yaml.safe_dump(wrapped, default_flow_style=False))
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as tmp:
        yaml.safe_dump(wrapped, tmp)
        tmp_path = tmp.name
    try:
        logger.info("Uploading full config to CMS: %s", tmp_path)
        cluster.replace_config(tmp_path)
        logger.info("Full config uploaded to CMS successfully")
    finally:
        os.unlink(tmp_path)


def _wait_cms_config_applied(cluster: KiKiMR, full_yaml_config, timeout: int = 30, sections=None) -> None:
    check_feature_flags = sections is None or "feature_flags" in sections
    if sections is None:
        sections = _SECTIONS_FOR_CMS
    expected_sections = {section: full_yaml_config.get(section) for section in sections if section != "feature_flags"}
    expected_feature_flags = full_yaml_config.get("feature_flags", {}) if check_feature_flags else {}
    deadline = time.monotonic() + timeout
    attempt = 0

    while time.monotonic() < deadline:
        attempt += 1
        try:
            for node in cluster.slots.values():
                node_endpoint = f"http://{node.host}:{node.mon_port}/actors/configs_dispatcher"
                response = requests.get(
                    node_endpoint,
                    headers={
                        "Authorization": "root@builtin",
                        "Content-Type": "application/json",
                    },
                    timeout=5,
                )
                response.raise_for_status()
                applied_config = yaml.safe_load(json.loads(response.text)["yaml_config"])["config"]
                mismatched_sections = [
                    section for section, value in expected_sections.items() if applied_config.get(section) != value
                ]
                mismatched_sections.extend(
                    f"feature_flags.{flag}"
                    for flag, value in expected_feature_flags.items()
                    if applied_config.get("feature_flags", {}).get(flag) != value
                )
                if mismatched_sections:
                    logger.info(
                        "CMS config has not been applied to node %s yet (attempt %d): mismatched sections: %s",
                        node.host,
                        attempt,
                        ", ".join(mismatched_sections),
                    )
                    break
            else:
                logger.info("CMS config was applied to all dynamic nodes after %d attempts", attempt)
                return
        except (KeyError, TypeError, ValueError, requests.RequestException, yaml.YAMLError) as error:
            logger.info("Failed to check CMS config application (attempt %d): %s", attempt, error)

        time.sleep(0.5)

    logger.error("CMS configuration was not applied to all dynamic nodes within %d seconds", timeout)
    raise AssertionError("CMS configuration was not applied to all dynamic nodes")


def get_streaming_query_diagnostics(context, path: str) -> str:
    try:
        query = f'SELECT Status, Issues FROM `.sys/streaming_queries` WHERE Path = "{path}";'
        if hasattr(context, "kikimr"):
            result_sets = context.kikimr.ydb_client.query(query)
        elif hasattr(context, "ydb_client"):
            result_sets = context.ydb_client.query(query)
        elif hasattr(context, "driver"):
            with ydb.QuerySessionPool(context.driver) as session_pool:
                result_sets = session_pool.execute_with_retries(query)
        else:
            raise AttributeError("Context must provide 'kikimr', 'ydb_client', or 'driver'")
        return (
            "\n".join(
                "Query path: {path}\nStatus: {status}\nIssues:\n{issues}".format(
                    path=path,
                    status=row["Status"],
                    issues=json.dumps(json.loads(row["Issues"]), indent=2, ensure_ascii=False),
                )
                for row in result_sets[0].rows
            )
            if result_sets
            else []
        )
    except Exception as error:
        return f"failed to retrieve Status / Issues: {error}"


class MessageAcceptor:
    class MessageGroup:
        def __init__(self):
            self.messages: List[str] = []
            self.messages_index: Dict[str, int] = {}
            self.unaccepted_count = 0
            self.receive_idx: Optional[int] = None
            self.start_idx = 0

        def accept(self, messages: List[str]):
            for message in messages:
                idx = len(self.messages_index)
                self.messages_index[message] = idx

            self.messages.extend(messages)
            self.unaccepted_count += len(messages)

        def reset(self):
            self.receive_idx = None

        def advance(self, data: str):
            data_idx = self.messages_index[data]

            if self.receive_idx is not None:
                assert self.receive_idx + 1 < len(self.messages), (
                    f"All messages in order group already received, got unexpected message: '{data}' "
                    f"(index {data_idx} / {len(self.messages) - 1}), {self.debug_info()}"
                )
                assert data_idx == self.receive_idx + 1, (
                    f"Expected message '{self.messages[self.receive_idx + 1]}' "
                    f"(index {self.receive_idx + 1} / {len(self.messages) - 1}), "
                    f"but got '{data}' (index {data_idx} / {len(self.messages) - 1}), {self.debug_info()}"
                )
                self.receive_idx += 1
            else:
                if self.unaccepted_count > 0:
                    max_expected_idx = len(self.messages) - self.unaccepted_count
                    assert data_idx <= max_expected_idx, (
                        f"Unexpected message: '{data}' (index {data_idx} / {len(self.messages) - 1}), "
                        f"{data_idx - max_expected_idx} unseen messages were skipped, {self.debug_info()}"
                    )
                assert data_idx >= self.start_idx, (
                    f"Unexpected starting message: '{data}' (index {data_idx} / {len(self.messages) - 1}), "
                    f"previous query start was on newer message {self.messages[self.start_idx]} "
                    f"(index {self.start_idx} / {len(self.messages) - 1}), {self.debug_info()}"
                )
                self.receive_idx = data_idx
                self.start_idx = data_idx

            if data_idx == len(self.messages) - self.unaccepted_count:
                self.unaccepted_count -= 1

        def __len__(self) -> int:
            if self.receive_idx is not None:
                return len(self.messages) - self.receive_idx - 1
            return self.unaccepted_count

        def debug_info(self) -> str:
            return (
                f"full expected messages order: {self.messages}, start_idx: {self.start_idx}, "
                f"receive_idx: {self.receive_idx}, unaccepted_count: {self.unaccepted_count}"
            )

    def __init__(self):
        self.all_messages: Dict[str, int] = {}
        self.groups = defaultdict(MessageAcceptor.MessageGroup)

    def accept(self, messages: List[str], ordered_group: int = 0):
        for message in messages:
            assert message not in self.all_messages, (
                f"All test messages must be unique, got validation set: {self.all_messages} "
                f"(failed after adding duplicated '{message}')"
            )
            self.all_messages[message] = ordered_group

        self.groups[ordered_group].accept(messages)

    # Must be called on query restart, when may occur duplicates
    def reset(self):
        for group in self.groups.values():
            group.reset()

    def advance(self, read_data: List[str]):
        for data in read_data:
            group_id = self.all_messages.get(data)
            assert group_id is not None, f"Unexpected message: {data}, only expected messages are: {self.all_messages}"
            self.groups[group_id].advance(data)

    def debug_info(self) -> str:
        return ";\n".join(f"{idx}: {group.debug_info()}" for idx, group in self.groups.items())

    def __len__(self) -> int:
        return sum(len(group) for group in self.groups.values())


def read_and_check_data(
    context, query_path, acceptor: MessageAcceptor, endpoint, database_path, consumer_name, topic_name
):
    try:
        logger.debug("read data from stream")
        deadline = time.time() + plain_or_under_sanitizer_wrapper(60, 300)

        while len(acceptor) != 0:
            remaining_timeout = deadline - time.time()
            assert remaining_timeout > 0, f"Timed out waiting for expected data: {acceptor.debug_info()}"

            acceptor.advance(
                read_stream(
                    path=topic_name,
                    messages_count=len(acceptor),
                    consumer_name=consumer_name,
                    database=database_path,
                    endpoint=endpoint,
                    timeout=remaining_timeout,
                )
            )
    except AssertionError as error:
        raise AssertionError(f"{error}\n{get_streaming_query_diagnostics(context, query_path)}") from error


class Kikimr:
    def __init__(
        self,
        config: KikimrConfigGenerator,
        main_binary_path: Optional[str] = None,
        stable_binary_path: Optional[str] = None,
        timeout_seconds: int = 240,
        enable_discovery: bool = True,
        tenant_database: str = "/Root/my_tenant",
        is_compatibility_tests: bool = False,
    ):
        if main_binary_path is None:
            main_binary_path = config.get_binary_path(0)
        if stable_binary_path is None:
            stable_binary_path = main_binary_path
        logger.info(yatest.common.execute([main_binary_path, "-V"], wait=True).stdout.decode("utf-8"))

        self.main_binary_path = main_binary_path
        self.stable_binary_path = stable_binary_path

        config.yaml_config["grpc_config"]["max_message_size"] = 136314880
        config.yaml_config["pqconfig"]["max_message_size_bytes"] = 136314880

        full_yaml_config = copy.deepcopy(config.yaml_config)
        self._full_yaml_config = full_yaml_config

        for section in _SECTIONS_FOR_CMS:
            config.yaml_config.pop(section, None)

        # Stable binaries may not recognize current feature flags at startup.
        # Compatibility tests receive all feature flags through CMS instead.
        if is_compatibility_tests:
            config.yaml_config.pop("feature_flags", None)

        # Tenant slots start before the full config reaches CMS. Keep this setting
        # in the bootstrap config so KQP honors it for the first test queries.
        table_service_config = full_yaml_config.get("table_service_config", {})
        if "enable_compile_cache_warmup" in table_service_config:
            config.yaml_config["table_service_config"] = {
                "enable_compile_cache_warmup": table_service_config["enable_compile_cache_warmup"]
            }

        self.cluster = KiKiMR(config)
        self.cluster.start(timeout_seconds=timeout_seconds)

        token = config.default_clusteradmin
        logger.info(f"Creating tenant {tenant_database} with token={token!r}")
        create_deadline = time.time() + 30
        retryable_codes = {
            StatusIds.UNAVAILABLE,
            StatusIds.TIMEOUT,
            StatusIds.UNDETERMINED,
            StatusIds.OVERLOADED,
        }
        while True:
            remaining = create_deadline - time.time()
            if remaining <= 0:
                raise RuntimeError(f"create_database not ready within 30s for {tenant_database}")
            try:
                self.cluster.create_database(
                    tenant_database,
                    storage_pool_units_count={"hdd": 1},
                    token=token,
                    timeout_seconds=max(1, int(remaining)),
                )
                break
            except Exception as e:
                message = str(e)
                message_l = message.lower()
                # create_database raises RuntimeError("... failed: <code>: <reason>")
                code = None
                if "create_database failed:" in message_l:
                    try:
                        code = int(message.split(":", 2)[1].strip().split(",", 1)[0].strip())
                    except (IndexError, ValueError):
                        code = None
                if code == StatusIds.ALREADY_EXISTS or "already exists" in message_l:
                    logger.info("create_database already exists, continuing: %r", e)
                    break
                if code in retryable_codes or any(
                    needle in message_l
                    for needle in ("unavailable", "connection", "timeout", "deadline", "not ready", "transport")
                ):
                    logger.info("create_database not ready yet, retrying: %r", e)
                    time.sleep(0.5)
                    continue
                raise
        self.cluster.register_and_start_slots(database=tenant_database, count=2)
        self.cluster.wait_tenant_up(tenant_database, token=token)

        _replace_config_via_cms(self.cluster, full_yaml_config)
        _wait_cms_config_applied(self.cluster, full_yaml_config)

        self.first_node = random.choice(list(self.cluster.slots.values()))
        self.endpoint = Endpoint(f"{self.first_node.host}:{self.first_node.port}", tenant_database)
        logger.info(f"Creating ydb client to {self.endpoint}, database={self.endpoint.database}")
        self.ydb_client = self._setup_ydb_client(self.endpoint, enable_discovery)

        if os.getenv("YDB_ENDPOINT") is None or os.getenv("YDB_DATABASE") is None:
            self.external_endpoint = None
            self.external_ydb_client = None
        else:
            self.external_endpoint = Endpoint(os.getenv("YDB_ENDPOINT"), os.getenv("YDB_DATABASE"))
            self.external_ydb_client = self._setup_ydb_client(self.external_endpoint, enable_discovery)

    def recreate_driver(self, node_id=None):
        if hasattr(self, "ydb_client"):
            self.ydb_client.stop()
        logger.info(
            "Recreating ydb driver: endpoint=grpc://%s, port=%s, database=%s",
            self.endpoint.endpoint,
            self.endpoint.endpoint.rsplit(":", 1)[-1],
            self.endpoint.database,
        )

        if node_id is None:
            node_id = random.choice(list(self.cluster.slots.keys()))
        node = self.cluster.slots[node_id]
        self.endpoint = Endpoint(f"{node.host}:{node.port}", self.get_database_name())

        self.ydb_client = self._setup_ydb_client(self.endpoint, enable_discovery=False)

    @staticmethod
    def _setup_ydb_client(endpoint: Endpoint, enable_discovery: bool) -> YdbClient:
        return YdbClient.from_driver_config(
            database=endpoint.database, endpoint=f"grpc://{endpoint.endpoint}", enable_discovery=enable_discovery
        )

    def stop(self) -> None:
        if self.external_ydb_client is not None:
            self.external_ydb_client.stop()
        self.ydb_client.stop()
        self.cluster.stop()

    def get_database_name(self) -> str:
        return self.endpoint.database

    def _replace_config(self, full_yaml_config) -> None:
        current_config = self.cluster.fetch_config()
        if not current_config:
            raise RuntimeError("Failed to fetch current CMS config before updating config")
        metadata = yaml.safe_load(current_config)["metadata"]
        _replace_config_via_cms(self.cluster, full_yaml_config, metadata=metadata)
        # Keep the uploaded config even if waiting fails, so teardown can restore it.
        self._full_yaml_config = full_yaml_config

    @contextmanager
    def preserve_config(self):
        """Restore changes made through this helper when leaving the context."""
        original_config = copy.deepcopy(self._full_yaml_config)
        try:
            yield
        finally:
            if self._full_yaml_config != original_config:
                changed_sections = [
                    name
                    for name in original_config.keys() | self._full_yaml_config.keys()
                    if original_config.get(name) != self._full_yaml_config.get(name)
                ]
                original_flags = original_config.get("feature_flags", {})
                current_flags = self._full_yaml_config.get("feature_flags", {})
                flags_to_restore = {
                    name: original_flags.get(name)
                    for name in original_flags.keys() | current_flags.keys()
                    if original_flags.get(name) != current_flags.get(name)
                }
                self._replace_config(original_config)
                _wait_cms_config_applied(self.cluster, original_config, sections=changed_sections)
                self._wait_feature_flags_applied(flags_to_restore)

    def set_config(self, sections: dict, timeout_seconds: int = 60) -> None:
        """Update fields in CMS sections and wait for their application on tenant nodes."""
        if not sections:
            return
        if not self.cluster.slots:
            raise ValueError("No dynamic nodes to check config on")

        full_yaml_config = copy.deepcopy(self._full_yaml_config)
        for section, fields in sections.items():
            full_yaml_config.setdefault(section, {}).update(copy.deepcopy(fields))
        self._replace_config(full_yaml_config)
        _wait_cms_config_applied(self.cluster, full_yaml_config, timeout=timeout_seconds, sections=sections)
        self._wait_feature_flags_applied(sections.get("feature_flags", {}), timeout_seconds)

    def set_log_levels(self, levels: Dict[str, int], timeout_seconds: int = 60) -> None:
        """Update component log levels without discarding other logging settings."""
        if not levels:
            return
        entries = {
            entry["component"]: copy.deepcopy(entry)
            for entry in self._full_yaml_config.get("log_config", {}).get("entry", [])
        }
        for component, level in levels.items():
            entries.setdefault(component, {"component": component})["level"] = level
        self.set_config({"log_config": {"entry": list(entries.values())}}, timeout_seconds)

    def set_feature_flags(self, flags: Dict[str, bool], timeout_seconds: int = 60) -> None:
        """Update runtime boolean feature flags by snake_case name and wait for all tenant nodes."""
        if not flags:
            return
        if any(not isinstance(value, bool) for value in flags.values()):
            raise TypeError("Feature flag values must be bool")
        if not self.cluster.slots:
            raise ValueError("No dynamic nodes to check feature flags on")

        self.set_config({"feature_flags": flags}, timeout_seconds)

    def _wait_feature_flags_applied(self, flags: Dict[str, Optional[bool]], timeout_seconds: int = 60) -> None:
        """Wait for runtime values; None means the protobuf default after removing an override."""
        if not flags:
            return
        if not self.cluster.slots:
            raise ValueError("No dynamic nodes to check feature flags on")

        deadline = time.monotonic() + timeout_seconds
        observed = {}
        while True:
            observed.clear()
            pending_nodes = set(self.cluster.slots)
            for node_id, node in self.cluster.slots.items():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                try:
                    response = requests.get(
                        f"http://{node.host}:{node.mon_port}/viewer/feature_flags",
                        params={"database": self.get_database_name(), "direct": "true"},
                        headers={"Authorization": "root@builtin"},
                        timeout=min(5, remaining),
                        allow_redirects=False,
                    )
                    response.raise_for_status()
                    runtime_flags = {
                        flag["Name"].lower(): flag
                        for database in response.json().get("Databases", [])
                        if database["Name"] == self.get_database_name()
                        for flag in database.get("FeatureFlags", [])
                    }
                    node_flags = {}
                    expected_flags = {}
                    for name, value in flags.items():
                        # Viewer uses protobuf names (including acronyms); YAML uses snake_case.
                        flag = runtime_flags[name.replace("_", "").lower()]
                        default = flag.get("Default", False)
                        node_flags[name] = flag.get("Current", default)
                        expected_flags[name] = default if value is None else value
                    observed[node_id] = node_flags
                    if node_flags == expected_flags:
                        pending_nodes.remove(node_id)
                except (KeyError, TypeError, ValueError, requests.RequestException) as error:
                    observed[node_id] = str(error)

            if not pending_nodes:
                logger.info("Feature flags applied on all dynamic nodes: %s", flags)
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise AssertionError(
                    f"Feature flags {flags!r} were not applied on all dynamic nodes within {timeout_seconds}s; "
                    f"last observed values: {observed!r}"
                )
            time.sleep(min(0.2, remaining))

    def wait_for_readiness(self, timeout: int = 60) -> None:
        """Spin until the cluster accepts queries (verified via the stable node)."""
        deadline = time.time() + timeout
        last_exc = None
        while time.time() < deadline:
            try:
                self.ydb_client.wait_connection(timeout=5)
                self.ydb_client.query("SELECT 42;", fail_fast=True, timeout=5)
                return
            except Exception as exc:
                last_exc = exc
                logger.warning("Readiness check failed: %r", exc)
                time.sleep(2)
        raise TimeoutError(f"Cluster not ready after {timeout}s") from last_exc

    def wait_for_node_readiness(self, node_id: int, timeout: int = 60) -> None:
        node = self.cluster.slots[node_id]

        def is_port_ready():
            try:
                with socket.create_connection((node.host, node.port), timeout=1):
                    return True
            except OSError:
                return False

        if not wait_for(is_port_ready, timeout_seconds=timeout):
            raise TimeoutError(f"Node {node_id} did not open gRPC port {node.port} after {timeout}s")
        self.recreate_driver(node_id)
        self.wait_for_readiness(timeout)

    def rolling(self):
        rolling_slot_id = 1
        logger.info(f"rolling update: step 1 — switching slot {rolling_slot_id} to stable version")
        rolling_node = self.cluster.slots[rolling_slot_id]
        rolling_node.stop()
        rolling_node.binary_path = self.stable_binary_path
        rolling_node.set_log_file_prefix("logfile_stable_")
        rolling_node.start()
        self.wait_for_node_readiness(rolling_slot_id)
        logger.info("rolling update: step 1 complete")
        yield

        rolling_slot_id = 2
        logger.info(f"rolling update: step2  — switching slot {rolling_slot_id} to stable version")
        rolling_node = self.cluster.slots[rolling_slot_id]
        rolling_node.stop()
        rolling_node.binary_path = self.stable_binary_path
        rolling_node.set_log_file_prefix("logfile_stable_")
        rolling_node.start()
        self.wait_for_node_readiness(rolling_slot_id)
        logger.info("rolling update: step 2 complete")
        yield

        logger.info("rolling update: step 3 — switching slots back to main version")
        for rolling_node in self.cluster.slots.values():
            rolling_node.stop()

        for rolling_node in self.cluster.slots.values():
            rolling_node.binary_path = self.main_binary_path
            rolling_node.set_log_file_prefix("logfile_main_restored_")

        for rolling_node in self.cluster.slots.values():
            rolling_node.start()
        self.wait_for_node_readiness(next(iter(self.cluster.slots)))
        logger.info("rolling update: step 3 complete")
        yield

    def wait_kqp_node_count(self, expected_count: int, timeout_seconds: int = 60) -> None:
        node_counts = {}

        def resources_updated() -> bool:
            node_counts.clear()
            for node_id in counter_nodes(self.cluster):
                try:
                    response = requests.get(
                        monitoring_endpoint(self.cluster, node_id) + "/actors/kqp_resource_manager",
                        headers={"Authorization": "root@builtin"},
                        timeout=5,
                    )
                    response.raise_for_status()
                except requests.RequestException as error:
                    node_counts[node_id] = str(error)
                    continue
                # Read the published snapshot used by the planner. The
                # RM/NodeNumberInSnapshot counter changes before it is published.
                match = re.search(r"Nodes count: (\d+)", response.text)
                node_counts[node_id] = int(match.group(1)) if match else 0
            logger.info("KQP resource snapshot node counts: %s (expected %s)", node_counts, expected_count)
            return bool(node_counts) and all(count == expected_count for count in node_counts.values())

        assert wait_for(
            resources_updated, timeout_seconds=timeout_seconds, step_seconds=0.5, multiply=1
        ), f"Expected {expected_count} nodes in every KQP resource snapshot, got {node_counts}"


class StreamingTestBase(TestYdsBase):
    def get_endpoint(self, kikimr: Kikimr, local_topics: bool) -> Endpoint:
        return kikimr.endpoint if local_topics else kikimr.external_endpoint

    def set_cloud_id(self, kikimr: Kikimr, cloud_id: str = "test-cloud-id") -> None:
        """Set the cloud_id user attribute on the root of the database under test.

        DescribeResourceId describes the database path itself and looks for the
        cloud_id attribute there, so we must use ESchemeOpAlterUserAttributes
        rather than ALTER TABLE which only supports table-level settings.

        The database is the tenant created by the kikimr fixture (/Root/my_tenant),
        not /Root, so the attribute has to be set on the tenant path: an attribute
        on /Root is never read by DescribeResourceId and leaves resource_id empty,
        which silently degrades the IAM token to no-auth.
        """
        database = kikimr.get_database_name().rstrip("/")
        working_dir, _, name = database.rpartition("/")
        kikimr.cluster.client.add_attr(working_dir or "/", name, {"cloud_id": cloud_id}, token="root@builtin")

    def get_ydb_client(self, kikimr: Kikimr, local_topics: bool) -> YdbClient:
        return kikimr.ydb_client if local_topics else kikimr.external_ydb_client

    def get_query_state(self, kikimr: Kikimr, query_name: str):
        path = f"{kikimr.get_database_name()}/{query_name}"
        result_sets = kikimr.ydb_client.query(
            f"""
            SELECT Status, RetryCount, Issues
            FROM `.sys/streaming_queries`
            WHERE Path = "{path}";
        """,
            timeout=10,
        )
        assert len(result_sets) == 1, result_sets
        assert len(result_sets[0].rows) == 1, result_sets[0].rows
        return result_sets[0].rows[0]

    def create_source(self, kikimr: Kikimr, source_name: str, shared: bool = False, endpoint: Endpoint = None) -> None:
        if endpoint is None:
            endpoint = self.get_endpoint(kikimr, local_topics=False)
        kikimr.ydb_client.create_external_data_source(source_name, endpoint.endpoint, endpoint.database, shared)

    def wait_completed_checkpoints(
        self,
        kikimr: Kikimr,
        query_name: str,
        timeout: int = plain_or_under_sanitizer_wrapper(120, 150),
        checkpoints_count=2,
    ) -> None:

        path = f"{kikimr.get_database_name()}/{query_name}"
        try:
            wait_completed_checkpoints(
                kikimr.cluster, path, timeout=timeout, checkpoints_count=checkpoints_count, wait_delta=True
            )
        except AssertionError as error:
            raise AssertionError(f"{error}\n{get_streaming_query_diagnostics(kikimr, path)}") from error

    def get_actor_count(self, kikimr: Kikimr, node_id: int, activity: str) -> int:
        result = get_sensors(kikimr.cluster, node_id, "utils").find_sensor(
            {"activity": activity, "sensor": "ActorsAliveByActivity", "execpool": "User"}
        )
        return result if result is not None else 0

    def restart_node(self, kikimr: Kikimr, node_id: int) -> None:
        """Restart a specific node in the cluster."""
        node = kikimr.cluster.slots[node_id]
        logger.info(f"Restarting node {node_id}")
        node.stop()
        node.set_log_file_prefix("logfile_restarted_")
        node.start()

    def restart_streaming_node(self, kikimr: Kikimr) -> int:
        """Find and restart the node hosting the streaming query reader.
        Returns the restarted node ID."""

        def _find_node():
            for node_id in kikimr.cluster.slots:
                if any(
                    self.get_actor_count(kikimr, node_id, actor_name)
                    for actor_name in ("DQ_MESSAGE_STREAM_READ_ACTOR", "DQ_PQ_READ_ACTOR")
                ):
                    return node_id
            return None

        wait_for(
            lambda: _find_node() is not None,
            timeout_seconds=30,
            step_seconds=1,
        )
        restart_node_id = _find_node()
        assert restart_node_id is not None, "No node found with a streaming query reader"
        self.restart_node(kikimr, restart_node_id)
        return restart_node_id

    def get_streaming_query_metric(
        self, kikimr: Kikimr, query_name: str, metric_name: str, expect_counters_exist: bool = False
    ) -> int:
        path = f"{kikimr.endpoint.database.rstrip('/')}/{query_name}"
        sum = 0
        found = False

        for node_id in counter_nodes(kikimr.cluster):
            sensor = get_sensors(kikimr.cluster, node_id, "kqp").find_sensor(
                {"path": path, "subsystem": "streaming_queries", "sensor": metric_name}
            )
            if sensor is not None:
                found = True
                sum += sensor
        assert found or not expect_counters_exist
        return sum

    def get_schemeshard_counter(self, kikimr: Kikimr, counter_name: str) -> int:
        total = 0
        for node_id in counter_nodes(kikimr.cluster):
            sensor = get_sensors(kikimr.cluster, node_id, "tablets").find_sensor(
                {"type": "SchemeShard", "category": "app", "sensor": counter_name}
            )
            if sensor is not None:
                total += sensor
        return total

    def wait_schemeshard_counter(
        self,
        kikimr: Kikimr,
        counter_name: str,
        expected_value: int,
        timeout: int = plain_or_under_sanitizer_wrapper(60, 90),
    ) -> None:
        deadline = time.time() + timeout
        while True:
            value = self.get_schemeshard_counter(kikimr, counter_name)
            if value == expected_value:
                break
            assert (
                time.time() < deadline
            ), f"wait_schemeshard_counter failed: {counter_name}={value}, expected {expected_value}"
            time.sleep(plain_or_under_sanitizer_wrapper(0.5, 2))

    def wait_streaming_query_metric(
        self,
        kikimr: Kikimr,
        query_name: str,
        metric_name: str,
        timeout: int = plain_or_under_sanitizer_wrapper(120, 150),
        expected_value: int = 1,
    ) -> None:
        deadline = time.time() + timeout
        while True:
            value = self.get_streaming_query_metric(kikimr, query_name, metric_name)
            if value >= expected_value:
                break
            assert time.time() < deadline, "Wait streaming query metric failed, actual value: " + str(value)
            time.sleep(plain_or_under_sanitizer_wrapper(0.5, 2))

    def get_input_name(
        self, kikimr, name, local_topics, entity_name, partitions_count=1, shared=False
    ) -> tuple[str, YdbClient]:
        """Create the input topic and return its SQL name and the existing topic client."""
        if local_topics and shared:
            pytest.skip("Shared reading is not supported for local topics: YQ-5036")

        endpoint = self.get_endpoint(kikimr, local_topics)
        source_name = entity_name(name)
        self.init_topics(source_name, create_output=False, partitions_count=partitions_count, endpoint=endpoint)
        if not local_topics:
            self.create_source(kikimr, source_name, shared=shared)

        topic_client = self.get_ydb_client(kikimr, local_topics)

        if local_topics:
            return f"`{self.input_topic}`", topic_client
        else:
            return f"`{source_name}`.`{self.input_topic}`", topic_client

    def get_io_names(
        self, kikimr, name, local_topics, entity_name, partitions_count=1, shared=False, endpoint=None
    ) -> tuple[str, str, YdbClient]:
        """Create topics and return their SQL names and the existing topic client."""
        if local_topics and shared:
            pytest.skip("Shared reading is not supported for local topics: YQ-5036")

        if endpoint is None:
            endpoint = self.get_endpoint(kikimr, local_topics)
        source_name = entity_name(name)
        self.init_topics(source_name, create_output=True, partitions_count=partitions_count, endpoint=endpoint)
        self.create_source(kikimr, source_name, shared=shared, endpoint=endpoint)

        topic_client = self.get_ydb_client(kikimr, local_topics)

        if local_topics:
            return f"`{self.input_topic}`", f"`{self.output_topic}`", topic_client
        else:
            return f"`{source_name}`.`{self.input_topic}`", f"`{source_name}`.`{self.output_topic}`", topic_client

    def get_write_topics(self, kikimr, name, local_topics, entity_name, topics_count=1, partitions_count=1):
        """Create an external data source + ``topics_count`` write-target topics, each with a read rule
        for ``self.consumer_name``. ``partitions_count=1`` keeps message order deterministic.

        Returns ``(endpoint, refs, paths)``: ``refs`` are the SQL names to INSERT into (direct topic when
        ``local_topics``, ``source``.``topic`` otherwise), ``paths`` are topic paths to read back with
        ``self.get_ydb_client(kikimr, local_topics).topic_read(path, self.consumer_name, count)``.
        """
        endpoint = self.get_endpoint(kikimr, local_topics)
        source_name = entity_name(name)
        self.create_source(kikimr, source_name, endpoint=endpoint)
        self.consumer_name = f"{source_name}_consumer"

        refs, paths = [], []
        for i in range(topics_count):
            path = f"{source_name}_topic{i}"
            create_stream(path, partitions_count=partitions_count, default_endpoint=endpoint)
            create_read_rule(path, self.consumer_name, default_endpoint=endpoint)
            paths.append(path)
            refs.append(f"`{path}`" if local_topics else f"`{source_name}`.`{path}`")
        return endpoint, refs, paths

    def get_write_topic(self, kikimr, name, local_topics, entity_name, partitions_count=1):
        """Single-topic convenience wrapper. Returns ``(endpoint, ref, path)``."""
        endpoint, refs, paths = self.get_write_topics(
            kikimr, name, local_topics, entity_name, topics_count=1, partitions_count=partitions_count
        )
        return endpoint, refs[0], paths[0]

    def roll(self, kikimr):
        all_nodes = [(id, n, "slot") for id, n in kikimr.cluster.slots.items()]

        # from old to new
        yield
        for node_id, node, role in all_nodes:
            logger.info(f"upgrading {role} {node_id}")
            node.stop()
            node.start()
            kikimr.recreate_driver()
            yield
