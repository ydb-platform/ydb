import pytest

from ydb.tests.library.common.types import Erasure
from ydb.tests.library.compatibility.fixtures import RollingUpgradeAndDowngradeFixture
from ydb.tests.olap.common.move_data import MOVE_DATA_CONFIG, MoveDataScenario


class TestMoveData(RollingUpgradeAndDowngradeFixture):
    @pytest.fixture(autouse=True)
    def setup(self):
        if min(self.versions) < (26, 4):
            pytest.skip("ColumnShard MoveData requires 26.4 or newer on both sides of the roll")
        yield from self.setup_cluster(
            tenant_db="move_data",
            nodes=3,
            erasure=Erasure.NONE,
            table_service_config={"enable_olap_sink": True},
            **MOVE_DATA_CONFIG,
        )

    def test_move_data_during_roll(self):
        scenario = MoveDataScenario(self.cluster, self.database_path)
        scenario.prepare(self.driver)
        scenario.start_shrink()
        scenario.wait_for_move_data()

        for _ in self.roll():
            scenario.write_and_read(self.driver)

        scenario.wait_for_shrink(self.driver, timeout_seconds=600)
        scenario.grow()
        scenario.assert_rows(self.driver)
