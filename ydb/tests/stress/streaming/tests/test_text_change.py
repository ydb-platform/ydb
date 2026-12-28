import json
from collections import Counter
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from ydb.tests.library.common.types import Erasure
from ydb.tests.stress.streaming.tests.fixtures import StreamingStressFixture
from ydb.tests.stress.streaming.workload.text_change import OUTPUT_FROM, WindowResults


def test_text_change_window_validation():
    reader = Mock()
    traffic = SimpleNamespace(base=100, counts=Counter({OUTPUT_FROM - 3: 4, OUTPUT_FROM - 2: 5}))
    results = WindowResults(reader, traffic)

    def deliver(end, count):
        row = {"revision": 2, "window_end": traffic.base + end, "n": count}
        message = SimpleNamespace(data=json.dumps(row), offset=results.offset)
        reader.receive_batch.return_value = SimpleNamespace(messages=[message])
        results.read()

    # The two inner windows contain 4 and 9 events. A duplicate cannot fill a gap.
    deliver(end=OUTPUT_FROM, count=13)
    deliver(end=OUTPUT_FROM, count=13)
    assert results.seen[2] == {OUTPUT_FROM}
    with pytest.raises(AssertionError, match="expected 13"):
        deliver(end=OUTPUT_FROM, count=12)
    with pytest.raises(AssertionError, match="precedes OUTPUT_FROM"):
        deliver(end=OUTPUT_FROM - 1, count=4)


class TestTextChange(StreamingStressFixture):
    @pytest.fixture(autouse=True)
    def setup(self):
        yield from self.setup_cluster(
            erasure=Erasure.MIRROR_3_DC,
            extra_feature_flags=[
                "enable_external_data_sources",
                "enable_hopping_window_start_check",
                "enable_streaming_queries",
                "enable_streaming_queries_counters",
                "enable_streaming_query_state_recompute",
                "enable_topics_sql_io_operations",
            ],
            table_service_config={"enable_watermarks": True, "enable_watermarks_advanced": True},
        )

    def test_text_change_under_load(self):
        self.run_workload(mode="--text-change", path="text_change", partitions=4)
