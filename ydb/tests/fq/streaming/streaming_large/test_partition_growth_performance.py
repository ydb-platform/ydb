import json
import time

import pytest
import yatest.common

from ydb.tests.fq.streaming_common.common import StreamingTestBase
from ydb.tests.library.common.wait_for import wait_for
from ydb.tests.stress.streaming.workload.partition_growth import PartitionGrowthTraffic


class TestPartitionGrowthPerformance(StreamingTestBase):
    @pytest.mark.parametrize("local_topics", [True, False])
    @pytest.mark.parametrize("kikimr", [{"enable_pq_source_rescaling": False}], indirect=True)
    def test_partition_growth_performance(self, kikimr, entity_name, local_topics):
        """Measure automatic recovery against a topic with its final partition count."""
        report = {"local_topics": local_topics, "cases": {}}
        try:
            for case, initial_count in (("control", 100), ("growth", 1)):
                name = entity_name(f"partition_growth_performance_{case}")
                # Keep the sink identical in the control and growth cases.
                inp, out, _ = self.get_io_names(kikimr, name, local_topics, entity_name, partitions_count=1)
                topic_client = self.get_ydb_client(kikimr, local_topics).driver.topic_client
                if initial_count > 1:
                    topic_client.alter_topic(self.input_topic, set_min_active_partitions=initial_count)
                phases = []
                report["cases"][case] = phases
                kikimr.ydb_client.query(f'''
                    CREATE STREAMING QUERY `{name}` AS DO BEGIN
                        PRAGMA ydb.MaxTasksPerStage = "1";
                        INSERT INTO {out} SELECT Data FROM {inp};
                    END DO;
                ''')
                try:
                    self.wait_completed_checkpoints(kikimr, name)
                    self.wait_streaming_query_metric(kikimr, name, "streaming.query.tasks.count")
                    tasks_before = self.get_streaming_query_metric(
                        kikimr, name, "streaming.query.tasks.count", expect_counters_exist=True
                    )
                    assert tasks_before > 0, "Streaming task counters are not ready"
                    with PartitionGrowthTraffic(
                        topic_client, self.input_topic, [self.output_topic], self.consumer_name, initial_count
                    ) as traffic:
                        traffic.wait_for_partitions(initial_count)
                        for count in (1, 20, 100):
                            recovery_seconds = 0
                            if case == "growth" and count > 1:
                                started = time.monotonic()
                                topic_client.alter_topic(self.input_topic, set_min_active_partitions=count)
                                traffic.set_partitions_count(count)
                                traffic.wait_for_partitions(count)
                                recovery_seconds = time.monotonic() - started
                            phase = {
                                "partitions": count if case == "growth" else initial_count,
                                "recovery_seconds": recovery_seconds,
                                "output": traffic.sample(seconds=5)[self.output_topic],
                            }
                            phases.append(phase)
                            self.wait_completed_checkpoints(kikimr, name)
                            assert wait_for(
                                lambda: self.get_streaming_query_metric(kikimr, name, "streaming.query.tasks.count")
                                == tasks_before,
                                timeout_seconds=60,
                                step_seconds=0.5,
                            ), "The number of tasks changed after refreshing partitions"
                        started = time.monotonic()
                        traffic.finish()
                        phases[-1]["drain_seconds"] = time.monotonic() - started
                    report["cases"][case][-1]["duplicate_messages"] = traffic.duplicates[self.output_topic]
                finally:
                    kikimr.ydb_client.query(f"DROP STREAMING QUERY `{name}`;")

            control = report["cases"]["control"][-1]["output"]["messages_per_second"]
            growth = report["cases"]["growth"][-1]["output"]["messages_per_second"]
            report["throughput_ratio_after_growth"] = growth / control
        finally:
            # Keep raw measurements: a regression threshold needs a measured baseline.
            with open(yatest.common.test_output_path("partition_growth_performance.json"), "w") as output:
                json.dump(report, output, indent=2)
