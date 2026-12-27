import pytest

from ydb.tests.library.common.types import Erasure
from ydb.tests.stress.streaming.tests.fixtures import StreamingStressFixture


class TestExactlyOnce(StreamingStressFixture):
    @pytest.fixture(autouse=True)
    def setup(self):
        yield from self.setup_cluster(
            erasure=Erasure.MIRROR_3_DC,
            default_clusteradmin="root@builtin",
            extra_feature_flags=[
                "enable_exactly_once_topics_writing",
                "enable_streaming_queries",
                "enable_streaming_queries_counters",
                "enable_topic_deferred_publish",
                "enable_topics_sql_io_operations",
            ],
        )

    def test_exactly_once_under_load(self):
        self.run_workload(mode="--exactly-once", path="exactly_once", partitions=4, token="root@builtin")
