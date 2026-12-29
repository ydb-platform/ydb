from functools import partial

import ydb

from ydb.tests.stress.common.common import WorkloadBase, idempotent_retry_settings


class WorkloadTruncateColumnTable(WorkloadBase):
    BATCH_SIZE = 256

    def __init__(self, client, prefix, stop):
        super().__init__(client, prefix, "truncate_column_table", stop)
        self.table = self.get_table_path("table")
        self.started_up_to = [-1, -1]
        self.completed_up_to = self.started_up_to.copy()
        self.truncated_up_to = self.completed_up_to.copy()
        self.first_required_id = [0] * len(self.started_up_to)
        self.checks = 0
        self.disabled = False

    def _pre_start(self):
        self.client.query(f"""
            CREATE TABLE IF NOT EXISTS `{self.table}` (
                writer_id Uint64 NOT NULL,
                id Uint64 NOT NULL,
                PRIMARY KEY (writer_id, id)
            ) PARTITION BY HASH(id) WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 4)
        """, is_ddl=True, retry_settings=idempotent_retry_settings())
        try:
            self._truncate(log_error=False)
        except ydb.issues.PreconditionFailed as error:
            if "TRUNCATE TABLE is not supported for column tables" not in str(error):
                raise
        except ydb.issues.GenericError as error:
            if "path is not a table" not in str(error):
                raise
        else:
            return True

        self.disabled = True
        return False

    def _truncate(self, log_error=True):
        completed_before_truncate = self.completed_up_to.copy()
        self.client.query(
            f"TRUNCATE TABLE `{self.table}`", is_ddl=True,
            retry_settings=idempotent_retry_settings(), operation_name="truncate_column_table", log_error=log_error,
        )
        # A batch overlapping TRUNCATE may commit on either side of it.
        self.truncated_up_to = completed_before_truncate
        self.first_required_id = [last + 1 for last in self.started_up_to]

    def _write_loop(self, writer):
        rows_type = ydb.ListType(
            ydb.StructType().add_member("writer_id", ydb.PrimitiveType.Uint64).add_member("id", ydb.PrimitiveType.Uint64)
        )
        retries = idempotent_retry_settings()
        query = f"""
            DECLARE $rows AS List<Struct<writer_id: Uint64, id: Uint64>>;
            UPSERT INTO `{self.table}` SELECT * FROM AS_TABLE($rows);
        """
        while not self.is_stop_requested():
            start = self.completed_up_to[writer] + 1
            rows = [{"writer_id": writer, "id": start + i} for i in range(self.BATCH_SIZE)]
            self.started_up_to[writer] = start + self.BATCH_SIZE - 1
            self.client.query(query, is_ddl=False, parameters={"$rows": (rows, rows_type)}, retry_settings=retries)
            self.completed_up_to[writer] = self.started_up_to[writer]

    def _read(self, tx):
        with tx.execute(f"""
            SELECT writer_id, MIN(id) AS first_id, MAX(id) AS last_id, COUNT(*) AS cnt
            FROM `{self.table}` GROUP BY writer_id
        """) as results:
            return {row.writer_id: (row.first_id, row.last_id, row.cnt) for result in results for row in result.rows}

    def _check_rows(self, rows, completed_before_read):
        for writer, (first, last, count) in rows.items():
            if first <= self.truncated_up_to[writer]:
                raise AssertionError(
                    f"{self.table}: writer {writer} has {count} rows in [{first}, {last}] "
                    f"after truncating all ids through {self.truncated_up_to[writer]}"
                )
            # Each writer commits consecutive batches in order. TRUNCATE can only remove a prefix.
            if first % self.BATCH_SIZE or count % self.BATCH_SIZE or count != last - first + 1:
                raise AssertionError(
                    f"{self.table}: expected consecutive batches of {self.BATCH_SIZE} rows for writer {writer}, "
                    f"got {count} rows in [{first}, {last}]"
                )

        for writer, required_last in enumerate(completed_before_read):
            required_first = self.first_required_id[writer]
            if required_first > required_last:
                continue
            actual = rows.get(writer)
            if actual is None or actual[0] > required_first or actual[1] < required_last:
                raise AssertionError(
                    f"{self.table}: writer {writer} missing committed rows in [{required_first}, {required_last}], "
                    f"got (min, max, count) = {actual}"
                )

    def _check_truncate(self, tx, completed_before_read):
        before = self._read(tx)
        self._check_rows(before, completed_before_read)
        self._truncate()
        completed_before_read = self.completed_up_to.copy()
        fresh = self.client.session_pool.retry_tx_sync(self._read, ydb.QuerySnapshotReadOnly())
        self._check_rows(fresh, completed_before_read)
        after = self._read(tx)
        if before != after:
            raise AssertionError(f"{self.table}: snapshot changed across TRUNCATE from {before} to {after}")

    def _truncate_loop(self):
        while not self.stop.wait(1):
            self.client.session_pool.retry_tx_sync(
                self._check_truncate, ydb.QuerySnapshotReadOnly(), completed_before_read=self.completed_up_to.copy()
            )
            self.checks += 1

    def get_workload_thread_funcs(self):
        return [partial(self._write_loop, writer) for writer in range(len(self.started_up_to))] + [self._truncate_loop]

    def get_stat(self):
        if self.disabled:
            return "Skipped: column table truncate is unavailable"
        written = sum(last + 1 for last in self.completed_up_to)
        return f"Rows written: {written}, Truncates checked: {self.checks}"
