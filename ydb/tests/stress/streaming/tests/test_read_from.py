import pytest

from ydb.tests.library.common.types import Erasure
from ydb.tests.stress.streaming.tests.fixtures import StreamingStressFixture


class TestReadFrom(StreamingStressFixture):
    @pytest.fixture(autouse=True)
    def setup(self):
        yield from self.setup_cluster(
            erasure=Erasure.MIRROR_3_DC,
            extra_feature_flags=[
                "enable_external_data_sources",
                "enable_shared_reading_in_streaming_queries",
                "enable_streaming_queries",
                "enable_streaming_queries_counters",
                "enable_streaming_query_read_from",
                "enable_topics_sql_io_operations",
            ],
            disabled_feature_flags=["enable_streaming_query_disposition"],
        )

    def test_read_from_under_load(self):
        self.run_workload(mode="--read-from", path="read_from", partitions=4)
