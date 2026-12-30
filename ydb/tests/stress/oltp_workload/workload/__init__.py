# -*- coding: utf-8 -*-
import logging
import threading

import ydb

from ydb.tests.stress.common.common import run_thread_workloads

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

    def run(self, enabled_workloads=None, disabled_workloads=None, *, stop_requested=None):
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
