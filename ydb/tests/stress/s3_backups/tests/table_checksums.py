import yatest.common

import pytest

from ydb.tests.library.stress.fixtures import StressFixture


class TableChecksumStress(StressFixture):
    @pytest.fixture(autouse=True)
    def setup(self):
        yield from self.setup_cluster(
            use_in_memory_pdisks=True,
            extra_feature_flags={
                "enable_backup_table_checksum": True,
                "enable_checksum_table": True,
                "enable_checksums_export": True,
                "enable_fs_backups": True,
                "enable_export_auto_dropping": True,
                "enable_snapshots_locking": True,
                "enable_data_shard_snapshot_locking": True,
            },
        )

    def run_concurrent_exports_imports(self, storage):
        output_dir = yatest.common.test_output_path("checksum_backups")
        cmd = [
            yatest.common.binary_path("ydb/tests/stress/s3_backups/table_checksums/table_checksums"),
            "--endpoint", self.endpoint,
            "--database", self.database,
            "--duration", yatest.common.get_param("stress_default_duration", default="120"),
            "--storage", storage,
            "--output-dir", output_dir,
        ]
        if storage == "fs":
            cmd.extend(["--fs-path", output_dir])
        yatest.common.execute(cmd)
