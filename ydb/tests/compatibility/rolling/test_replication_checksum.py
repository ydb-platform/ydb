import pytest

from ydb.tests.library.common.types import Erasure
from ydb.tests.library.compatibility.fixtures import RollingUpgradeAndDowngradeFixture
from ydb.tests.library.replication.checksum import FEATURE_FLAGS, HASH_LENGTHS, ReplicationTarget, create_replication
from ydb.tests.oss.ydb_sdk_import import ydb


class TestReplicationChecksumRolling(RollingUpgradeAndDowngradeFixture):
    @pytest.fixture(autouse=True)
    def setup(self):
        if min(self.versions) < (26, 4):
            pytest.skip("Publishing and comparing replication checksums requires 26.4 or newer on both sides")
        yield from self.setup_cluster(nodes=3, erasure=Erasure.NONE, extra_feature_flags=FEATURE_FLAGS,
                                      extra_grpc_services=["replication"])

    def test_checksums_during_rolling_upgrade_and_downgrade(self):
        source = "/Root/checksum_source"
        destination = "/Root/checksum_destination"
        replication = "/Root/checksum_replication"
        with ydb.QuerySessionPool(self.driver) as pool:
            pool.execute_with_retries(f"CREATE TABLE `{source}` (id Uint64, value Utf8, PRIMARY KEY (id))")
            create_replication(pool, replication, self.endpoint, self.database_path, [(source, destination)])

        algorithms = list(HASH_LENGTHS)
        history = []
        for stage, _ in enumerate(self.roll()):
            # The fixture replaces its driver on each node restart.
            target = ReplicationTarget(self.driver, replication, source, destination)
            target.wait_ready(self.driver)
            assert list(target.status().last_results) == history
            with ydb.QuerySessionPool(self.driver) as pool:
                pool.execute_with_retries(
                    f"UPSERT INTO `{source}` (id, value) VALUES ({stage}, 'stage-{stage}')",
                    retry_settings=ydb.RetrySettings(idempotent=True),
                )
                result = target.check(pool, algorithms[stage % len(algorithms)])
                assert result.source.row_count == stage + 1
                history.insert(0, result)
            assert list(target.status().last_results) == history

        assert len(history) == 2 * len(self.cluster.nodes) + 1
