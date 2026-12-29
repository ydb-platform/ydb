# -*- coding: utf-8 -*-
from functools import partial
import logging
import threading

import ydb

from ydb.tests.stress.common.common import WorkloadBase, run_thread_workloads

from ydb.tests.stress.oltp_workload.workload.type.fulltext_index import WorkloadFulltextIndex
from ydb.tests.stress.oltp_workload.workload.type.vector_index import WorkloadVectorIndex
from ydb.tests.stress.oltp_workload.workload.type.json_index import WorkloadJsonIndex
from ydb.tests.stress.oltp_workload.workload.type.index_ttl import WorkloadIndexTtl
from ydb.tests.stress.oltp_workload.workload.type.insert_delete_all_types import WorkloadInsertDeleteAllTypes
from ydb.tests.stress.oltp_workload.workload.type.select_partition import WorkloadSelectPartition
from ydb.tests.stress.oltp_workload.workload.type.secondary_index import WorkloadSecondaryIndex
from ydb.tests.stress.oltp_workload.workload.type.bloom_filter_index import WorkloadBloomFilterIndex
from ydb.tests.stress.oltp_workload.workload.type.tli import WorkloadTli
from ydb.tests.stress.oltp_workload.workload.type.combined_indexes import WorkloadCombinedIndexes
from ydb.tests.stress.oltp_workload.workload.type.generated_columns import exercise_generated_column

ydb.interceptor.monkey_patch_event_handler()


class WorkloadRunner:
    def __init__(self, client, path, duration, seed=None, secondary_index_config=None):
        self.client = client
        self.name = path
        self.tables_prefix = "/".join([self.client.database, self.name])
        self.duration = duration
        self.seed = seed
        self.secondary_index_config = secondary_index_config
        self._workloads = []
        ydb.interceptor.monkey_patch_event_handler()

    def __enter__(self):
        self._cleanup()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        # A timed-out SDK call may still be using the same schema. The next
        # run cleans the prefix on entry after the failed run has exited.
        if any(workload.is_alive() for workload in self._workloads):
            logging.warning("Deferring cleanup of %s because workers are still running", self.tables_prefix)
            return
        try:
            # A failed bounded DROP must not be retried by recursive cleanup.
            # The next run removes any leftovers on entry.
            for workload in self._workloads:
                if isinstance(workload, WorkloadSecondaryIndex):
                    print(workload.get_summary(), flush=True)
                    workload.drop_remaining_tables()
            self._cleanup()
        except Exception:
            if exc_type is None:
                raise
            # Keep the original workload failure visible to the caller.
            logging.exception("Cleanup of %s also failed", self.tables_prefix)

    def _cleanup(self):
        print(f"Cleaning up {self.tables_prefix}...")
        deleted = self.client.remove_recursively(self.tables_prefix)
        print(f"Cleaning up {self.tables_prefix}... done, {deleted} tables deleted")

    def completed_expression_tables(self):
        return {
            workload.name: workload.completed
            for workload in self._workloads
            if isinstance(workload, _WorkloadExpressionColumn)
        }

    def run(
        self, enabled_workloads=None, disabled_workloads=None, *, stop_requested=None, include_expression_columns=False
    ):
        stop = threading.Event()
        workloads = [
            WorkloadInsertDeleteAllTypes(self.client, self.name, stop),
            WorkloadFulltextIndex(self.client, self.name, stop, seed=self.seed),
            WorkloadVectorIndex(self.client, self.name, stop),
            WorkloadJsonIndex(self.client, self.name, stop, seed=self.seed),
            WorkloadSelectPartition(self.client, self.name, stop),
            WorkloadSecondaryIndex(self.client, self.name, stop, config=self.secondary_index_config, seed=self.seed),
            WorkloadBloomFilterIndex(self.client, self.name, stop),
            WorkloadTli(self.client, self.name, stop),
            WorkloadCombinedIndexes(self.client, self.name, stop, seed=self.seed),
            WorkloadIndexTtl(self.client, self.name, stop),
        ]
        if include_expression_columns or enabled_workloads is not None:
            scenarios = {
                "expression_defaults": partial(_exercise_expression_defaults, add_column=False),
                "create_generated_stored": partial(exercise_generated_column, column_type="STORED", add_column=False),
                "create_generated_virtual": partial(exercise_generated_column, column_type="VIRTUAL", add_column=False),
                "add_generated_virtual": partial(exercise_generated_column, column_type="VIRTUAL", add_column=True),
            }
            if enabled_workloads is not None:
                # The backfill cases require explicit selection until ADD COLUMN support lands.
                scenarios.update({
                    "add_expression_default": partial(_exercise_expression_defaults, add_column=True),
                    "add_generated_stored": partial(exercise_generated_column, column_type="STORED", add_column=True),
                })
            workloads.extend(
                _WorkloadExpressionColumn(self.client, self.name, name, stop, exercise)
                for name, exercise in scenarios.items()
            )

        if enabled_workloads is not None:
            workloads = [w for w in workloads if w.name in enabled_workloads]
        if disabled_workloads is not None:
            workloads = [w for w in workloads if w.name not in disabled_workloads]

        print(
            f"Starting workloads duration={self.duration}s seed={self.seed!r} "
            f"names={[w.name for w in workloads]}"
        )

        self._workloads = workloads
        if stop_requested is not None:
            # Wake the main thread even while it is waiting for the next statistics update.
            threading.Thread(target=self._watch_stop, args=(stop, stop_requested), daemon=True).start()
        run_thread_workloads(workloads, stop, self.duration, stop_requested=stop_requested)

    @staticmethod
    def _watch_stop(stop, stop_requested):
        while not stop.wait(0.2):
            if stop_requested():
                stop.set()
                return


def _exercise_expression_defaults(client, table, add_column):
    table = f"`{table}`"
    batch_size = 8
    phase_size = 4 * batch_size
    value_range = 1 << 60

    def read_rows(columns):
        return client.query(f"SELECT {columns} FROM {table} ORDER BY key;", is_ddl=False)[0].rows

    altered_column = "" if add_column else f"altered_value Uint64 DEFAULT (RandomNumber(2) % {value_range}ul),"
    client.query(f"""
        CREATE TABLE {table} (
            key Int32 NOT NULL,
            created_value Uint64 DEFAULT (RandomNumber(1) % {value_range}ul),
            {altered_column}
            PRIMARY KEY (key)
        ) WITH (PARTITION_AT_KEYS = (16, 48));
    """, is_ddl=True)

    values = ", ".join(f"($start + {offset})" for offset in range(batch_size))
    insert = f"DECLARE $start AS Int32; INSERT INTO {table} (key) VALUES {values};"

    def insert_batches(start, stop):
        for key in range(start, stop, batch_size):
            client.query(insert, is_ddl=False, parameters={"$start": ydb.TypedValue(key, ydb.PrimitiveType.Int32)})

    def check_defaults(rows, column, minimum):
        values = [row[column] for row in rows]
        draws = values[::batch_size]
        assert all(draw in range(minimum, minimum + value_range) for draw in draws), (column, draws)
        # A constant dependency shares one draw within a statement. Across
        # four executions a frozen 60-bit default is distinguishable from fresh draws.
        assert values == [draw for draw in draws for _ in range(batch_size)], (column, values)
        assert len(set(draws)) > 1, (column, draws)

    insert_batches(0, phase_size)
    columns = "key, created_value, altered_value"
    original_rows = read_rows("key, created_value" if add_column else columns)
    assert [row.key for row in original_rows] == list(range(phase_size))
    check_defaults(original_rows, "created_value", 0)
    if not add_column:
        check_defaults(original_rows, "altered_value", 0)

    expression = f"(RandomNumber(2) % {value_range}ul + {value_range}ul)"
    if add_column:
        client.query(f"ALTER TABLE {table} ADD COLUMN altered_value Uint64 DEFAULT {expression};", is_ddl=True)
    else:
        client.query(f"ALTER TABLE {table} ALTER COLUMN altered_value SET DEFAULT {expression};", is_ddl=True)

    end = 2 * phase_size
    insert_batches(phase_size, end)
    client.query(f"""
        INSERT INTO {table} (key, created_value, altered_value)
        VALUES ({end}, 10ul, 20ul), ({end + 1}, NULL, NULL);
    """, is_ddl=False)
    rows = read_rows(columns)
    assert [row.key for row in rows] == list(range(end + 2))
    existing = rows[:phase_size]
    new = rows[phase_size:end]
    assert [row.created_value for row in existing] == [row.created_value for row in original_rows]
    if add_column:
        assert all(row.altered_value in range(value_range, 2 * value_range) for row in existing)
    else:
        assert [row.altered_value for row in existing] == [row.altered_value for row in original_rows]
    check_defaults(new, "created_value", 0)
    check_defaults(new, "altered_value", value_range)
    assert [(row.created_value, row.altered_value) for row in rows[end:]] == [(10, 20), (None, None)]


class _WorkloadExpressionColumn(WorkloadBase):
    def __init__(self, client, prefix, name, stop, exercise):
        super().__init__(client, prefix, name, stop)
        self.exercise = exercise
        self.completed = 0

    def get_stat(self):
        return f"Tables checked: {self.completed}"

    def get_workload_thread_funcs(self):
        return [self._loop]

    def _loop(self):
        while self.completed == 0 or not self.is_stop_requested():
            path = self.get_table_path(f"table_{self.completed}")
            self.exercise(self.client, path)
            self.client.drop_table(path)
            self.completed += 1
