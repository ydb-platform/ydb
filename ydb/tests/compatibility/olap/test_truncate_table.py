import pytest

from ydb.tests.library.common.types import Erasure
from ydb.tests.library.compatibility.fixtures import RestartToAnotherVersionFixture
from ydb.tests.oss.ydb_sdk_import import ydb


class TestTruncateColumnTable(RestartToAnotherVersionFixture):
    @pytest.fixture(autouse=True)
    def setup(self):
        if min(self.versions) < (26, 4, 1):
            pytest.skip("Column table truncate requires 26.4.1 or later")

        yield from self.setup_cluster(
            nodes=1, erasure=Erasure.NONE, extra_feature_flags=["enable_truncate_column_table"]
        )

    @staticmethod
    def _read_ids(pool):
        result, = pool.execute_with_retries("SELECT id FROM events")
        return [row.id for row in result.rows]

    def test_truncate_survives_version_change(self):
        with ydb.QuerySessionPool(self.driver) as pool:
            pool.execute_with_retries("CREATE TABLE events (id Uint64 NOT NULL, PRIMARY KEY (id)) WITH (STORE = COLUMN)")
            pool.execute_with_retries("UPSERT INTO events (id) VALUES (1)")
            assert self._read_ids(pool) == [1]

            pool.execute_with_retries("TRUNCATE TABLE events")
            pool.execute_with_retries("UPSERT INTO events (id) VALUES (2)")
            assert self._read_ids(pool) == [2]

        self.change_cluster_version()

        with ydb.QuerySessionPool(self.driver) as pool:
            assert self._read_ids(pool) == [2]
