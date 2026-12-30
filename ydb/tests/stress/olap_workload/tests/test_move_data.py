import pytest

from ydb.tests.library.common.types import Erasure
from ydb.tests.library.fixtures import ydb_database_ctx
from ydb.tests.library.stress.fixtures import StressFixture
from ydb.tests.olap.common.move_data import MOVE_DATA_CONFIG, MoveDataScenario
from ydb.tests.oss.ydb_sdk_import import ydb


class TestOlapWorkloadMoveData(StressFixture):
    @pytest.fixture(autouse=True)
    def setup(self):
        yield from self.setup_cluster(erasure=Erasure.NONE, **MOVE_DATA_CONFIG)

    def test_move_data(self):
        with ydb_database_ctx(self.cluster, "/Root/olap_move_data") as database:
            with ydb.Driver(endpoint=self.endpoint, database=database) as driver:
                driver.wait(timeout=60)
                scenario = MoveDataScenario(self.cluster, database)
                scenario.prepare(driver)
                scenario.shrink(driver)
                scenario.grow()
                scenario.assert_rows(driver)
