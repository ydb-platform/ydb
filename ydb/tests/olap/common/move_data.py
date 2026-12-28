from ydb.tests.library.common.wait_for import wait_for
from ydb.tests.olap.common.cut_history import CUT_HISTORY_FLAGS, HIVE_CONFIG
from ydb.tests.oss.ydb_sdk_import import ydb


MOVE_DATA_CONFIG = {
    "extra_feature_flags": ["enable_columnshard_move_data", *CUT_HISTORY_FLAGS],
    "hive_config": {
        **HIVE_CONFIG,
        "cut_history_allow_list": "",
        "storage_pool_fresh_period": 0,
        "storage_select_strategy": "HIVE_STORAGE_SELECT_STRATEGY_ROUND_ROBIN",
    },
    "column_shard_config": {"max_read_staleness_ms": 2000, "gcinterval_ms": 1000},
}


class MoveDataScenario:
    """Evacuate one of three storage groups in a dedicated tenant."""

    def __init__(self, cluster, database):
        self.cluster = cluster
        self.database = database
        self.rows = [(i, f"payload_{i}") for i in range(200)]

    def _allocated_units(self):
        status = self.cluster.get_database_status(self.database)
        return sum(unit.count for unit in status.allocated_resources.storage_units if unit.unit_kind == "hdd")

    def grow(self, units=1):
        self.cluster.alter_database(self.database, storage_units_to_add={"hdd": units})
        assert wait_for(lambda: self._allocated_units() == 3, timeout_seconds=120), "pool did not grow"

    def prepare(self, driver):
        self.grow(units=2)
        with ydb.QuerySessionPool(driver) as pool:
            pool.execute_with_retries("""
                CREATE TABLE move_data (
                    id Uint64 NOT NULL,
                    payload Utf8,
                    PRIMARY KEY (id)
                ) PARTITION BY HASH(id)
                WITH (STORE = COLUMN, PARTITION_COUNT = 4)
            """)
            values = ",".join(f'({key}, "{value}")' for key, value in self.rows)
            pool.execute_with_retries(f"UPSERT INTO move_data (id, payload) VALUES {values}")
        self.assert_rows(driver)

    def write_and_read(self, driver):
        key = len(self.rows)
        payload = f"payload_{key}"
        with ydb.QuerySessionPool(driver) as pool:
            pool.execute_with_retries(
                f'UPSERT INTO move_data (id, payload) VALUES ({key}, "{payload}")',
                retry_settings=ydb.RetrySettings(idempotent=True),
            )
        self.rows.append((key, payload))
        self.assert_rows(driver)

    def assert_rows(self, driver):
        with ydb.QuerySessionPool(driver) as pool:
            result = pool.execute_with_retries(
                "SELECT id, payload FROM move_data ORDER BY id",
                retry_settings=ydb.RetrySettings(idempotent=True),
            )
        assert [(row.id, row.payload) for row in result[0].rows] == self.rows

    def _finished_moves(self):
        return sum(
            value
            for slot in self.cluster.slots.values()
            for _, value in slot.monitor.fetch().get_by_name("Deriviative/MoveData/Finished/Count")
        )

    def shrink(self, driver, timeout_seconds=180):
        before = self._finished_moves()
        self.cluster.alter_database(self.database, storage_units_to_remove={"hdd": 1})

        def shrunk():
            self.write_and_read(driver)
            return self._allocated_units() == 2

        assert wait_for(shrunk, timeout_seconds=timeout_seconds, max_step_seconds=1), "pool did not shrink"
        assert wait_for(lambda: self._finished_moves() > before, timeout_seconds=30), "no ColumnShard finished MoveData"
