# -*- coding: utf-8 -*-
from concurrent.futures import ThreadPoolExecutor
import threading
import time
import traceback

import pytest

from ydb.tests.stress.common.instrumented_pools import InstrumentedQuerySessionPool
from ydb.tests.stress.simple_queue.workload import Workload, exercise_expression_defaults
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


class TestExpressionDefaults(StressFixture):
    @pytest.fixture(autouse=True)
    def setup(self):
        yield from self.setup_cluster(
            extra_feature_flags=["enable_default_from_expression", "enable_set_drop_default_value"],
            table_service_config={
                "enable_index_stream_write": True,
                "enable_compile_time_defaults": True,
            },
        )

    @pytest.mark.parametrize(
        "add_column",
        [
            pytest.param(False, id="set-default"),
            pytest.param(
                True, id="add-default",
                marks=pytest.mark.skip(reason="ADD COLUMN with an expression default is tracked in #64105"),
            ),
        ],
    )
    def test_expression_defaults(self, add_column):
        deadline = time.monotonic() + int(self.base_duration)

        with InstrumentedQuerySessionPool(self.driver, size=4) as pool:
            def run(worker):
                iteration = 0
                while iteration == 0 or time.monotonic() < deadline:
                    table = f"`{self.database}/expression_defaults_{worker}_{iteration}`"
                    exercise_expression_defaults(pool, table, add_column)
                    iteration += 1

            with ThreadPoolExecutor(max_workers=4) as workers:
                list(workers.map(run, range(4)))

        assert all(node.is_alive() for node in self.cluster.nodes.values())
