# -*- coding: utf-8 -*-
import threading
import time
import traceback
from types import SimpleNamespace

import pytest

from ydb.tests.stress.common.instrumented_pools import InstrumentedQuerySessionPool
from ydb.tests.stress.simple_queue.workload import EventKind, Workload, WorkloadStats, WorkloadWorker, YdbQueue
from ydb.tests.library.stress.fixtures import StressFixture


class TestYdbWorkload(StressFixture):
    @pytest.fixture(autouse=True, scope="function")
    def setup(self):
        yield from self.setup_cluster(
            extra_feature_flags=[
                "enable_add_colums_with_defaults",
                "enable_table_cache_modes",
                "enable_set_drop_default_value",
                "enable_forced_compactions",
            ],
            table_service_config={
                "allow_olap_data_query": True,
                "enable_batch_updates": True,
            }
        )

    def _dead_nodes(self):
        return [node_id for node_id, node in self.cluster.nodes.items() if not node.is_alive()]

    def test_write_after_drop_default(self):
        stats = WorkloadStats(*EventKind.list())
        with InstrumentedQuerySessionPool(self.driver, size=1) as pool:
            queue = YdbQueue(0, self.database, stats, self.driver, pool, "row", False, blob_min_size=8)
            queue._add_column(nullable=False, with_default=True)
            queue.set_default()
            queue._add_column(nullable=True, with_default=True)
            queue.drop_default()
            queue.drop_default()
            queue.write()
            assert stats.by_events_stats[EventKind.ADD_COLUMN_DEFAULT]["Success"].get() == 2
            assert stats.by_events_stats[EventKind.SET_DEFAULT]["Success"].get() == 1
            assert stats.by_events_stats[EventKind.DROP_DEFAULT]["Success"].get() == 1
            result = pool.execute_with_retries(f"SELECT COUNT(*) AS n FROM `{queue.table_name}`")
            assert result[0].rows[0].n == 1

    def test_write_after_queue_rotation(self):
        stats = WorkloadStats(*EventKind.list())
        with InstrumentedQuerySessionPool(self.driver, size=1) as pool:
            workload = SimpleNamespace(
                database=self.database, driver=self.driver, pool=pool, mode="row",
                duration=60, stop_event=threading.Event(), workload_stats=stats,
            )
            worker = WorkloadWorker(workload, blob_min_size=8)
            queue = worker.ydb_queues[0]
            operations = worker.loop()
            for operation in operations:
                if operation == queue.write:
                    break
                operation()

            old_table = queue.table_name
            new_table = old_table + "_next"
            queue.prepare_new_queue(new_table)
            pool.execute_with_retries(f"DROP TABLE `{old_table}`")

            queue.write()
            assert queue.table_name == old_table
            first_operation = next(operations)
            assert first_operation == queue.list_working_dir
            first_operation()
            assert queue.table_name == new_table
            queue.write()

            assert stats.by_events_stats[EventKind.WRITE]["Scheme_error"].get() == 1
            assert stats.by_events_stats[EventKind.WRITE]["Success"].get() == 1
            result = pool.execute_with_retries(f"SELECT COUNT(*) AS n FROM `{new_table}`")
            assert result[0].rows[0].n == 1

    @pytest.mark.parametrize('mode', ['row', 'column'])
    def test(self, mode: str):
        duration = int(self.base_duration)
        errors = []

        stop_event = threading.Event()

        def run_workload():
            try:
                with Workload(self.endpoint, self.database, duration, mode, stop_event=stop_event) as workload:
                    workload.start()
            except Exception:
                errors.append(traceback.format_exc())

        thread = threading.Thread(target=run_workload, name="workload", daemon=True)
        thread.start()
        deadline = time.time() + duration + 300
        cluster_dead = []
        try:
            while time.time() < deadline and thread.is_alive():
                cluster_dead = self._dead_nodes()
                if cluster_dead:
                    break
                time.sleep(2)
        finally:
            stop_event.set()
            thread.join(timeout=120)

        if not cluster_dead:
            cluster_dead = self._dead_nodes()

        problems = []
        if cluster_dead:
            problems.append("cluster node(s) died during '{}' workload (VERIFY/crash?): nodes={}".format(mode, cluster_dead))
        if thread.is_alive():
            problems.append("workload thread did not finish (hang?)")
        if errors:
            problems.append("workload thread(s) failed:\n" + "\n\n".join(errors))
        assert not problems, "\n\n".join(problems)
