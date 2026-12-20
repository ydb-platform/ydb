# -*- coding: utf-8 -*-
import json
import os
import time
import uuid
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen

import boto3
import grpc
import pytest
import yatest.common

from ydb.export import ExportClient, ExportToS3Settings
from ydb.import_client import ImportClient, ImportFromS3Settings
from ydb.public.api.protos.ydb_export_pb2 import ExportToS3Settings as ExportSettingsProto
from ydb.tests.library.clients.kikimr_http_client import DEFAULT_HIVE_ID, SwaggerClient
from ydb.tests.library.common.types import Erasure, TabletStates, TabletTypes
from ydb.tests.library.common.protobuf_ss import SchemeDescribeRequest
from ydb.tests.library.compatibility.fixtures import (
    MixedClusterFixture,
    RestartToAnotherVersionFixture,
    all_binary_combinations_ids_restart,
    all_binary_combinations_restart,
    all_binary_combinations_rolling,
    current_binary_path,
    current_binary_version,
    init_stable_binary_path,
    init_stable_name,
    inter_stable_binary_path,
    inter_stable_name,
    prepare_feature_flags,
)
from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator
from ydb.tests.library.harness.kikimr_runner import KiKiMR
from ydb.tests.oss.ydb_sdk_import import ydb


CHECKSUM_FLAGS = {
    "enable_backup_table_checksum": True,
    "enable_checksum_table": True,
    "enable_snapshots_locking": True,
}
EXPECTED_ROWS = [(1, "one"), (9223372036854775808, None), (18446744073709551615, "three")]
RPC_TIMEOUT_SECONDS = 60
OPERATION_TIMEOUT_SECONDS = 300
LEGACY_BINARY_PATHS = [inter_stable_binary_path, init_stable_binary_path]
LEGACY_NAMES = [inter_stable_name, init_stable_name]
FORWARD_RESTART_IDS = [
    all_binary_combinations_ids_restart[all_binary_combinations_restart.index(pair)]
    for pair in all_binary_combinations_rolling
]


class TableChecksumCompatibilityBase:
    @pytest.fixture
    def s3_bucket(self, base_setup):
        if min(self.versions) < (25, 1):
            pytest.skip("S3 backup compatibility requires version 25-1 or newer")

        self.s3 = boto3.client(
            "s3",
            endpoint_url=os.environ["S3_ENDPOINT"],
            aws_access_key_id="minio",
            aws_secret_access_key="minio123",
            region_name="us-east-1",
        )
        self.bucket = f"table-checksum-compatibility-{uuid.uuid4().hex}"
        self.s3.create_bucket(Bucket=self.bucket)

    @staticmethod
    def _create_table(driver, path):
        with ydb.SessionPool(driver, size=1) as pool:
            with pool.checkout() as session:
                session.execute_scheme(
                    f"CREATE TABLE `{path}` (key Uint64 NOT NULL, value Utf8, PRIMARY KEY (key)) "
                    "WITH (UNIFORM_PARTITIONS = 3);"
                )
                session.transaction().execute(
                    f"UPSERT INTO `{path}` (key, value) VALUES "
                    '(1ul, "one"u), (9223372036854775808ul, NULL), (18446744073709551615ul, "three"u);',
                    commit_tx=True,
                )

    @staticmethod
    def _assert_rows(driver, path):
        with ydb.SessionPool(driver, size=1) as pool:
            with pool.checkout() as session:
                result = session.transaction().execute(
                    f"SELECT key, value FROM `{path}` ORDER BY key;", commit_tx=True
                )
        assert [(row.key, row.value) for row in result[0].rows] == EXPECTED_ROWS

    def _s3_settings(self, settings_type):
        return (
            settings_type()
            .with_endpoint(urlsplit(os.environ["S3_ENDPOINT"]).netloc)
            .with_scheme(ExportSettingsProto.HTTP)
            .with_bucket(self.bucket)
            .with_access_key("minio")
            .with_secret_key("minio123")
            .with_timeout(RPC_TIMEOUT_SECONDS)
        )

    @staticmethod
    def _wait_operation(operation, get_operation):
        deadline = time.monotonic() + OPERATION_TIMEOUT_SECONDS
        last_error = None
        while operation.progress.name != "DONE":
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            settings = ydb.BaseRequestSettings().with_timeout(min(RPC_TIMEOUT_SECONDS, remaining))
            try:
                operation = get_operation(operation.id, settings=settings)
            except (ydb.issues.ConnectionError, ydb.issues.Unavailable, ydb.issues.Overloaded) as error:
                last_error = error
            if operation.progress.name != "DONE":
                time.sleep(min(0.2, max(0, deadline - time.monotonic())))
        assert operation.progress.name == "DONE", f"{operation}; last polling error: {last_error}"

    def _export(self, driver, source, prefix):
        client = ExportClient(driver)
        settings = self._s3_settings(ExportToS3Settings).with_source_and_destination(source, prefix)
        self._wait_operation(client.export_to_s3(settings), client.get_export_to_s3_operation)

    def _import(self, prefix, destination):
        client = ImportClient(self.driver)
        settings = self._s3_settings(ImportFromS3Settings).with_source_and_destination(prefix, destination)
        # Leave skip_checksum_validation at its default false value.
        self._wait_operation(client.import_from_s3(settings), client.get_import_from_s3_operation)
        self._assert_rows(self.driver, destination)

    def _metadata(self, prefix):
        return self.s3.get_object(Bucket=self.bucket, Key=f"{prefix}/metadata.json")["Body"].read()

    def _checksum(self, prefix):
        if not json.loads(self._metadata(prefix)).get("table_checksum_enabled"):
            return None
        key = f"{prefix}/table_checksum.json"
        return json.loads(self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read())

    def _assert_legacy_backup(self, prefix):
        metadata = self._metadata(prefix)
        document = json.loads(metadata)
        assert not document.get("table_checksum_enabled")
        assert "table_checksum" not in document
        with pytest.raises(self.s3.exceptions.NoSuchKey):
            self.s3.get_object(Bucket=self.bucket, Key=f"{prefix}/table_checksum.json")
        return metadata

    @staticmethod
    def _checksum_feature_flags(node):
        names = {flag: "".join(part.capitalize() for part in flag.split("_")) for flag in CHECKSUM_FLAGS}
        query = urlencode({"direct": "true", "features": ",".join(names.values())})
        url = f"http://{node.host}:{node.mon_port}/viewer/json/feature_flags?{query}"
        with urlopen(url, timeout=RPC_TIMEOUT_SECONDS) as response:
            databases = json.load(response)["Databases"]
        reported = {
            flag["Name"]: flag.get("Current", flag.get("Default"))
            for db in databases
            for flag in db.get("FeatureFlags", [])
        }
        return {flag: reported[name] for flag, name in names.items() if name in reported}

    def _supported_checksum_flags(self, node):
        reported = self._checksum_feature_flags(node)
        return {flag: value for flag, value in CHECKSUM_FLAGS.items() if flag in reported}

    def _execute_scheme_query(self, query, settings):
        # Use the same Table Service path as backup setup, without Query Service workload pools.
        with ydb.SessionPool(self.driver, size=1) as pool:
            with pool.checkout() as session:
                session.execute_scheme(query, settings=settings)

    def _wait_for_readiness(self, *, probe_data=False):
        if getattr(self, "recreate_driver", False):
            self.stop_driver()
            self.driver = self.create_driver()

        settings = (
            ydb.BaseRequestSettings().with_timeout(30).with_operation_timeout(30).with_cancel_after(30)
        )
        table = f"test_readiness_{uuid.uuid4().hex}"
        deadline = time.monotonic() + 120
        created = False
        while True:
            try:
                if not created:
                    self._execute_scheme_query(
                        f"CREATE TABLE IF NOT EXISTS `{table}` (id Int64 NOT NULL, PRIMARY KEY (id))", settings
                    )
                    created = True
                if probe_data:
                    with ydb.SessionPool(self.driver, size=1) as pool:
                        with pool.checkout() as session:
                            session.transaction().execute(
                                f"UPSERT INTO `{table}` (id) VALUES (1)", commit_tx=True, settings=settings
                            )
                            result = session.transaction().execute(
                                f"SELECT id FROM `{table}` WHERE id = 1", commit_tx=True, settings=settings
                            )
                            assert result[0].rows
                self._execute_scheme_query(f"DROP TABLE IF EXISTS `{table}`", settings)
                return
            except ydb.issues.Error:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise
                time.sleep(min(2, remaining))


class CurrentBackupCompatibilityBase(TableChecksumCompatibilityBase, MixedClusterFixture):
    recreate_driver = True
    scheme_shard_node = 1

    @pytest.fixture
    def setup(self, s3_bucket):
        if self.versions[-1][0] == float("inf"):
            pytest.skip("An older released binary is required")
        yield from self.setup_cluster(
            output_path=os.path.join(yatest.common.test_output_path(), "checksum_importer"),
            separate_node_configs=True,
            use_in_memory_pdisks=False,
            system_tablets={
                "default_node": [1],
                "flat_tx_coordinator": [{"node": [1]}],
                "tx_allocator": [{"node": [1]}],
                "tx_mediator": [{"node": [1]}],
                "flat_schemeshard": [{
                    "node": [self.scheme_shard_node],
                    "info": {"tablet_id": TabletTypes.FLAT_SCHEMESHARD.tablet_id_for(0)},
                }],
            },
            extra_feature_flags=["enable_checksums_export"],
        )

    @pytest.fixture
    def current_backup(self, s3_bucket):
        source_build = current_binary_version[0] == float("inf")
        extra_flags = ["enable_checksums_export"]
        if source_build:
            extra_flags.extend(CHECKSUM_FLAGS)
        flags, disabled = prepare_feature_flags(extra_flags, [])
        config = KikimrConfigGenerator(
            binary_paths=[current_binary_path],
            nodes=1,
            erasure=Erasure.NONE,
            use_in_memory_pdisks=source_build,
            output_path=os.path.join(yatest.common.test_output_path(), "checksum_exporter"),
            extra_feature_flags=flags,
            disabled_feature_flags=disabled,
        )
        cluster = KiKiMR(config, cluster_name="checksum_exporter")
        cluster.start()
        try:
            if not source_build:
                supported = self._supported_checksum_flags(cluster.nodes[1])
                missing = CHECKSUM_FLAGS.keys() - supported.keys()
                if missing:
                    pytest.skip(
                        f"Configured target {current_binary_version} lacks flags for table checksum export: {sorted(missing)}"
                    )
                config.yaml_config["feature_flags"].update(supported)
                cluster.update_configurator_and_restart(config)
            with ydb.Driver(endpoint=cluster.nodes[1].endpoint, database="/Root") as driver:
                driver.wait(timeout=60, fail_fast=True)
                self._create_table(driver, "/Root/ChecksumSource")
                self._export(driver, "/Root/ChecksumSource", "current")
        finally:
            cluster.stop()
        self.current_metadata = self._metadata("current")
        self.current_checksum = self._checksum("current")
        if not source_build and self.current_checksum is None:
            pytest.skip(
                f"Configured target {current_binary_version} did not publish table_checksum.json with checksum flags enabled"
            )
        assert "table_checksum" not in json.loads(self.current_metadata)
        assert self.current_checksum is not None, "The target backup must publish a table checksum"
        assert self.current_checksum["version"] == 1
        assert isinstance(self.current_checksum["algorithm"], str) and self.current_checksum["algorithm"]
        assert self.current_checksum["count"] == str(len(EXPECTED_ROWS))
        hash_value = self.current_checksum["hash"]
        assert isinstance(hash_value, str) and hash_value and len(hash_value) % 2 == 0
        assert all(char in "0123456789ABCDEF" for char in hash_value)

    def _enable_current_nodes(self, *, table_checksums=True):
        self.stop_driver()
        for node in self.cluster.nodes.values():
            if node.binary_path != current_binary_path:
                continue
            config = node.read_node_config()
            flags = (
                CHECKSUM_FLAGS.copy() if current_binary_version[0] == float("inf") else self._supported_checksum_flags(node)
            )
            if "enable_backup_table_checksum" in flags:
                flags["enable_backup_table_checksum"] = table_checksums
            config.setdefault("feature_flags", {}).update(flags)
            node.stop()
            self.cluster.overwrite_configs(config, node_ids=[node.node_id])
            node.start()
            with grpc.insecure_channel(node.endpoint) as channel:
                grpc.channel_ready_future(channel).result(timeout=120)
        self._wait_for_readiness()

    def _check_current_backup_import(self):
        assert {node.binary_path for node in self.cluster.nodes.values()} == set(self.all_binary_paths)
        assert self._metadata("current") == self.current_metadata
        self._import("current", "/Root/FromCurrent")
        assert self._metadata("current") == self.current_metadata


@pytest.mark.parametrize("base_setup", [[path] for path in LEGACY_BINARY_PATHS], ids=LEGACY_NAMES, indirect=True)
class TestOldBinaryTableChecksumMetadata(CurrentBackupCompatibilityBase):
    def test_old_binary_ignores_table_checksum(self, current_backup, setup):
        assert json.loads(self.current_metadata)["table_checksum_enabled"] is True
        key = "current/table_checksum.json"
        self.s3.delete_object(Bucket=self.bucket, Key=key)
        with pytest.raises(self.s3.exceptions.NoSuchKey):
            self.s3.get_object(Bucket=self.bucket, Key=key)

        self._check_current_backup_import()


@pytest.mark.parametrize(
    "base_setup", [[current_binary_path, path] for path in LEGACY_BINARY_PATHS], ids=LEGACY_NAMES, indirect=True
)
class MixedTableChecksumCompatibilityBase(CurrentBackupCompatibilityBase):
    def _hive_request(self, **params):
        node = self.cluster.nodes[1]
        query = urlencode({"TabletID": DEFAULT_HIVE_ID, **params})
        url = f"http://{node.host}:{node.mon_port}/tablets/app?{query}"
        with urlopen(Request(url, method="POST"), timeout=120) as response:
            assert response.status == 200
            payload = response.read().strip()
        # Older Hive monitoring handlers return HTML or empty acknowledgements.
        if payload.startswith(b"{"):
            result = json.loads(payload)
            assert result["status"] not in (False, "error"), result

    def _place_datashards(self, target):
        for node in self.cluster.nodes.values():
            params = {"resettype": int(TabletTypes.FLAT_DATASHARD)} if node == target else {
                "changetype": int(TabletTypes.FLAT_DATASHARD), "maxcount": 0,
            }
            self._hive_request(page="TabletAvailability", node=node.node_id, **params)

    def _table_shards(self, path):
        request = SchemeDescribeRequest(path).with_partition_info().protobuf
        description = self.cluster.client.send(request, "SchemeDescribe")
        tablets = {int(partition.DatashardId) for partition in description.PathDescription.TablePartitions}
        assert tablets, description
        return tablets

    def _wait_datashards(self, target, tablets):
        deadline = time.monotonic() + OPERATION_TIMEOUT_SECONDS
        placements = {}
        while time.monotonic() < deadline:
            placements = {tablet: node for tablet, node in self._datashards().items() if tablet in tablets}
            if set(placements) == tablets and all(node == target.node_id for node in placements.values()):
                return
            time.sleep(0.2)
        pytest.fail(f"Expected DataShards {sorted(tablets)} on node {target.node_id}, observed {placements}")

    def _datashards(self):
        node = self.cluster.nodes[1]
        description = SwaggerClient(node.host, node.mon_port).tablet_info("DataShard")
        return {
            int(tablet["TabletId"]): int(tablet["NodeId"])
            for tablet in description.get("TabletStateInfo", [])
            if tablet.get("FollowerId", 0) == 0 and tablet["State"] == TabletStates.Active
        }


class TestMixedBinaryTableChecksumMetadata(MixedTableChecksumCompatibilityBase):
    def test_mixed_cluster_import_and_export(self, current_backup, setup):
        self._enable_current_nodes()
        worker = next(node for node in self.cluster.nodes.values() if node.binary_path == current_binary_path)
        self._place_datashards(worker)
        self._check_current_backup_import()
        self._wait_datashards(worker, self._table_shards("/Root/FromCurrent"))

        self._create_table(self.driver, "/Root/MixedSource")
        self._export(self.driver, "/Root/MixedSource", "mixed")
        metadata = self._metadata("mixed")
        checksum = self._checksum("mixed")
        if checksum is not None:
            assert checksum == self.current_checksum
        self._import("mixed", "/Root/FromMixed")
        assert self._metadata("mixed") == metadata


class TestCurrentSchemeShardWithLegacyDataShards(MixedTableChecksumCompatibilityBase):
    scheme_shard_node = 2

    def test_mixed_cluster_uses_legacy_backup_protocol(self, setup):
        self._enable_current_nodes(table_checksums=False)
        assert self.cluster.nodes[self.scheme_shard_node].binary_path == current_binary_path
        worker = next(node for node in self.cluster.nodes.values() if node.binary_path != current_binary_path)
        self._place_datashards(worker)

        source = "/Root/LegacyDataShardExport"
        self._create_table(self.driver, source)
        self._wait_datashards(worker, self._table_shards(source))
        self._export(self.driver, source, "legacy_datashard")
        self._assert_legacy_backup("legacy_datashard")
        self._import("legacy_datashard", "/Root/FromLegacyDataShard")

    def test_import_rejects_missing_restore_digest(self, current_backup, setup):
        self._enable_current_nodes()
        assert self.cluster.nodes[self.scheme_shard_node].binary_path == current_binary_path
        worker = next(node for node in self.cluster.nodes.values() if node.binary_path != current_binary_path)
        self._place_datashards(worker)

        destination = "/Root/FromCurrent"
        with pytest.raises(ydb.issues.Cancelled, match="did not provide a table digest"):
            self._import("current", destination)

        self._wait_datashards(worker, self._table_shards(destination))
        self._assert_rows(self.driver, destination)


class TestExportMetadataPublicationCompatibility(MixedTableChecksumCompatibilityBase):
    scheme_shard_node = 2

    def test_old_schemeshard_reads_completed_checksum_export(self, current_backup, setup):
        self._enable_current_nodes()
        owner = self.cluster.nodes[self.scheme_shard_node]
        assert owner.binary_path == current_binary_path
        worker = next(node for node in self.cluster.nodes.values() if node.binary_path == current_binary_path)
        self._place_datashards(worker)
        source = "/Root/ExportItemMetadata"
        self._create_table(self.driver, source)

        client = ExportClient(self.driver)
        settings = self._s3_settings(ExportToS3Settings).with_source_and_destination(source, "before_downgrade")
        operation = client.export_to_s3(settings)
        self._wait_operation(operation, client.get_export_to_s3_operation)
        metadata = self._metadata("before_downgrade")
        assert self._checksum("before_downgrade") == self.current_checksum

        config = owner.read_node_config()
        for flag in CHECKSUM_FLAGS:
            config["feature_flags"].pop(flag, None)
        self.stop_driver()
        owner.stop()
        self.cluster.overwrite_configs(config, node_ids=[owner.node_id])
        owner.binary_path = self.all_binary_paths[1]
        owner.set_log_file_prefix("logfile_downgraded_")
        owner.start()
        with grpc.insecure_channel(owner.endpoint) as channel:
            grpc.channel_ready_future(channel).result(timeout=120)
        self._wait_for_readiness()

        client = ExportClient(self.driver)
        saved = client.get_export_to_s3_operation(
            operation.id, settings=ydb.BaseRequestSettings().with_timeout(RPC_TIMEOUT_SECONDS)
        )
        assert saved.progress.name == "DONE", str(saved)
        assert self._metadata("before_downgrade") == metadata
        self._export(self.driver, source, "after_downgrade")
        assert self._checksum("after_downgrade") is None


@pytest.mark.parametrize("base_setup", all_binary_combinations_rolling, ids=FORWARD_RESTART_IDS, indirect=True)
class TestLegacyBackupChecksumRestart(TableChecksumCompatibilityBase, RestartToAnotherVersionFixture):
    @pytest.fixture(autouse=True)
    def setup(self, s3_bucket):
        if self.versions[0] >= self.versions[1]:
            pytest.skip("Only check forward compatibility")
        yield from self.setup_cluster(extra_feature_flags=["enable_checksums_export"])

    def test_import_legacy_backup_after_upgrade(self):
        source = "/Root/LegacyChecksumSource"
        self._create_table(self.driver, source)
        self._export(self.driver, source, "legacy")
        metadata = self._assert_legacy_backup("legacy")

        source_build = self.versions[1][0] == float("inf")
        if source_build:
            self.config.yaml_config["feature_flags"].update(CHECKSUM_FLAGS)
        self.change_cluster_version()

        validation_flag = "enable_backup_table_checksum"
        if not source_build:
            # Startup YAML must only contain flags this archived binary recognizes.
            flags = self._supported_checksum_flags(self.cluster.nodes[1])
            if validation_flag not in flags:
                pytest.skip(f"Configured import version {self.versions[1]} lacks EnableBackupTableChecksum")
            self.config.yaml_config["feature_flags"].update(flags)
            self.stop_driver()
            self.cluster.update_configurator_and_restart(self.config)
            self.driver = self.create_driver()
            self._wait_for_readiness(probe_data=True)

        for node in self.cluster.nodes.values():
            assert self._checksum_feature_flags(node).get(validation_flag) is True, (
                f"EnableBackupTableChecksum must be enabled on node {node.node_id} before import"
            )
        self._import("legacy", "/Root/FromLegacyChecksumSource")
        assert self._metadata("legacy") == metadata
