import pytest

from ydb.tests.library.common.types import Erasure
from ydb.tests.library.compatibility.fixtures import (
    RollingUpgradeAndDowngradeFixture,
    current_binary_path,
    inter_stable_binary_path,
)
from ydb.tests.olap.common.move_data import MOVE_DATA_CONFIG, MoveDataScenario


@pytest.mark.parametrize(
    "base_setup",
    [[inter_stable_binary_path, current_binary_path]],
    indirect=True,
    ids=["stable_to_current_and_back"],
)
class TestMoveData(RollingUpgradeAndDowngradeFixture):
    @pytest.fixture(autouse=True)
    def setup(self):
        if self.versions[1] < (27, 1):
            pytest.skip("ColumnShard MoveData requires an upgrade target of 27.1 or newer")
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
        # 26.4 accepts the flag but has no ColumnShard MoveData handler.
        nodes = [*self.cluster.nodes.values(), *self.cluster.slots.values()]
        shrunk = False
        for _ in self.roll():
            if not shrunk and all(node.binary_path == current_binary_path for node in nodes):
                scenario.shrink(self.driver, timeout_seconds=600)
                scenario.grow()
                shrunk = True
            scenario.assert_rows(self.driver)
        assert shrunk
