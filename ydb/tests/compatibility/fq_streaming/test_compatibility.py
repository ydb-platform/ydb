import logging
import pytest
import time
from typing import Callable

from ydb.tests.fq.streaming_common.common import StreamingTestBase, get_streaming_query_diagnostics
from ydb.tests.tools.datastreams_helpers.control_plane import create_read_rule

logger = logging.getLogger(__name__)


class SimpleTest:
    Id = 0

    def __init__(self, prefix, shared_reading=False):
        self.prefix = prefix
        self.shared_reading = shared_reading
        self.id = SimpleTest.Id
        self.filter = self.get_name()
        SimpleTest.Id += 1

    def get_name(self):
        return f"{self.prefix}_test666_{self.id}"

    def get_query_text(self, inp, out, consumer_name=None):
        name = self.get_name()
        sql = (
            R'''
            CREATE STREAMING QUERY IF NOT EXISTS `{query_name}` AS
            DO BEGIN
                {consumer_pragma}
                '''
            + R'''$in = SELECT time FROM {inp}
                WITH (
                    FORMAT="json_each_row",
                    SCHEMA=(time String NOT NULL))
                WHERE time like "%{filter}%";
                INSERT INTO {out} SELECT time FROM $in;
            END DO;'''
        )
        return sql.format(
            query_name=name,
            inp=inp,
            out=out,
            filter=self.filter,
            consumer_pragma=f'PRAGMA pq.Consumer = "{consumer_name}";' if consumer_name else "",
        )

    def get_test_data(self):
        input_data = [f'{{"time": "{self.filter} time"}}']
        expected_data = [f'{self.filter} time']
        return input_data, expected_data


Queries = [
    SimpleTest("test_compatibility_"),
    SimpleTest("test_shared_reading_compatibility_", shared_reading=True),
    SimpleTest("test_shared_reading_compatibility_", shared_reading=True),
]


class TestStreamingCompatibility(StreamingTestBase):

    def start_query(self, kikimr, query):
        self.current_query_name = query.get_name()
        logger.debug(f"Start query {self.current_query_name}")
        inp = self.shared_inp if query.shared_reading else self.inp
        consumer_name = self.consumer_name if query.shared_reading else None
        kikimr.ydb_client.query(query.get_query_text(inp, self.out, consumer_name))
        self.wait_completed_checkpoints(kikimr, self.current_query_name)

    def check_data(self, kikimr, query):
        self.current_query_name = query.get_name()
        logger.debug(f"Write test data for query {self.current_query_name}")
        data, expected_data = query.get_test_data()
        self.write_stream(data, endpoint=self.topic_endpoint)
        assert (
            self.read_stream(len(expected_data), topic_path=self.output_topic, endpoint=self.topic_endpoint, timeout=60)
            == expected_data
        )
        self.wait_completed_checkpoints(kikimr, self.current_query_name)

    def stop_query(self, kikimr, query):
        self.current_query_name = query.get_name()
        logger.debug(f"Stopping {self.current_query_name}...")
        kikimr.ydb_client.query(f"ALTER STREAMING QUERY `{self.current_query_name}` SET (RUN = FALSE);")
        kikimr.ydb_client.query(f"DROP STREAMING QUERY `{self.current_query_name}`;")
        logger.debug(f"Query {self.current_query_name} is dropped")

    @pytest.mark.parametrize(
        "kikimr",
        [
            {
                "is_compatibility_tests": True,
                "enable_streaming_query_scheme_operations": False,
                "enable_shared_reading_in_streaming_queries": True,
            }
        ],
        indirect=["kikimr"],
    )
    @pytest.mark.parametrize("local_topics", [True, False])
    def test_compatibility(
        self: StreamingTestBase, kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        self.inp, self.out, self.topic_endpoint = self.get_io_names(
            kikimr, "test_compatibility", local_topics, entity_name, partitions_count=10
        )

        # Shared reading uses an external source even for topics in the local database.
        shared_source = entity_name("shared_reading_source")
        self.create_source(kikimr, shared_source, shared=True, endpoint=self.topic_endpoint)
        self.shared_inp = f"`{shared_source}`.`{self.input_topic}`"
        create_read_rule(self.input_topic, self.consumer_name, default_endpoint=self.topic_endpoint)

        try:
            for query in Queries:
                self.start_query(kikimr, query)

            # check input/output data
            for query in Queries:
                self.check_data(kikimr, query)

            for i, _ in enumerate(kikimr.rolling()):
                time.sleep(5)

                kikimr.recreate_driver()
                for query in Queries:
                    self.wait_completed_checkpoints(kikimr, query.get_name())
                    self.check_data(kikimr, query)

                kikimr.recreate_driver()
                tmp_queries = [SimpleTest("test_compatibility_")]
                for query in tmp_queries:
                    self.start_query(kikimr, query)
                    self.check_data(kikimr, query)
                    self.stop_query(kikimr, query)

            for query in Queries:
                self.stop_query(kikimr, query)
                time.sleep(0.5)

        except AssertionError as error:
            path = f"{kikimr.get_database_name()}/{self.current_query_name}"
            diagnostics = get_streaming_query_diagnostics(kikimr, path)
            raise AssertionError(f"{error}\n{diagnostics}") from error
