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

    def read_rows(columns):
        return client.query(f"SELECT {columns} FROM {table} ORDER BY key;", is_ddl=False)[0].rows

    altered_column = "" if add_column else "altered_value Uint64,"
    client.query(f"""
        CREATE TABLE {table} (
            key Int32 NOT NULL,
            created_value Uint64 DEFAULT (RandomNumber(1) % 100ul + 100ul),
            {altered_column}
            PRIMARY KEY (key)
        ) WITH (PARTITION_AT_KEYS = (16, 48));
    """, is_ddl=True)

    def insert_batch(start, stop):
        values = ", ".join(f"({key})" for key in range(start, stop))
        client.query(f"INSERT INTO {table} (key) VALUES {values};", is_ddl=False)

    insert_batch(0, 32)
    original_rows = read_rows("key, created_value")
    assert [row.key for row in original_rows] == list(range(32))
    assert all(100 <= row.created_value < 200 for row in original_rows)

    expression = "(RandomNumber(2) % 100ul + 200ul)"
    if add_column:
        client.query(f"ALTER TABLE {table} ADD COLUMN altered_value Uint64 DEFAULT {expression};", is_ddl=True)
    else:
        client.query(f"ALTER TABLE {table} ALTER COLUMN altered_value SET DEFAULT {expression};", is_ddl=True)

    insert_batch(32, 64)
    client.query(f"""
        INSERT INTO {table} (key, created_value, altered_value)
        VALUES (64, 10ul, 20ul), (65, NULL, NULL);
    """, is_ddl=False)
    rows = read_rows("key, created_value, altered_value")
    assert [row.key for row in rows] == list(range(66))
    assert [row.created_value for row in rows[:32]] == [row.created_value for row in original_rows]
    assert all(100 <= row.created_value < 200 for row in rows[32:64])
    if not add_column:
        assert all(row.altered_value is None for row in rows[:32])
    assert all(200 <= row.altered_value < 300 for row in rows[0 if add_column else 32:64])
    assert [(row.created_value, row.altered_value) for row in rows[64:]] == [(10, 20), (None, None)]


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
