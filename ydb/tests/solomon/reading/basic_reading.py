from concurrent.futures import ThreadPoolExecutor
from datetime import timezone
import logging

import grpc
import pytest
import ydb

from .base import SolomonReadingTestBase
from ydb.library.yql.providers.solomon.solomon_accessor.grpc import data_service_pb2_grpc
from ydb.tests.library.test_meta import link_test_case

logger = logging.getLogger(__name__)


class TestBasicReading(SolomonReadingTestBase):
    @classmethod
    def setup_class(cls):
        super().setup_class("basic_reading")

    def check_query_result(self, result, error, downsampling_disabled):
        if error is not None:
            return False, error

        timestamps = [int(row["ts"].replace(tzinfo=timezone.utc).timestamp()) for row in result[0].rows]
        values = [int(row["value"]) for row in result[0].rows]

        downsampled_timestamps = [ts for ts in self.basic_reading_timestamps if ts % 15 == 0]
        downsampled_values = [value for value in self.basic_reading_values if value % 3 == 0]

        canon_timestamps = self.basic_reading_timestamps if downsampling_disabled else downsampled_timestamps
        canon_values = self.basic_reading_values if downsampling_disabled else downsampled_values

        if timestamps != canon_timestamps:
            return False, "timstamps differ from canonical, have {}, should be {}".format(timestamps, canon_timestamps)
        elif values != canon_values:
            return False, "values differ from canonical, have {}, should be {}".format(values, canon_values)
        return True, None

    def check_query_result_size(self, result, error):
        if error is not None:
            return False, error

        result_size = len(result[0].rows)

        if result_size != 1:
            return False, "should only have a single return row, have: {}".format(result_size)

        return True, None

    @pytest.mark.parametrize(
        "grpc_code, expected_error",
        [(grpc.StatusCode.UNAVAILABLE, ydb.Unavailable), (grpc.StatusCode.INVALID_ARGUMENT, ydb.BadRequest)],
    )
    def test_read_error_status(self, grpc_code, expected_error):
        class FailingDataService(data_service_pb2_grpc.DataServiceServicer):
            attempts = 0

            def Read(self, request, context):
                self.attempts += 1
                context.abort(grpc_code, "Injected Monium read error")

        service = FailingDataService()
        with ThreadPoolExecutor(max_workers=1) as executor, ydb.QuerySessionPool(self.driver) as pool:
            server = grpc.server(executor)
            data_service_pb2_grpc.add_DataServiceServicer_to_server(service, server)
            port = server.add_insecure_port("127.0.0.1:0")
            server.start()
            try:
                source = f"monium_{grpc_code.name.lower()}"
                pool.execute_with_retries(f"""
                    CREATE EXTERNAL DATA SOURCE {source} WITH (
                        SOURCE_TYPE = "Monium.Metrics", LOCATION = "{self.solomon_http_endpoint}",
                        GRPC_LOCATION = "127.0.0.1:{port}", AUTH_METHOD = "NONE", USE_TLS = "false"
                    )""")
                query = f"""
                    SELECT * FROM {source}.basic_reading WITH (
                        program = @@{{cluster="basic_reading", service="my_service"}}@@,
                        from = "1970-01-01T00:00:00Z", to = "1970-01-01T00:01:00Z"
                    )"""
                with pytest.raises(expected_error, match="Injected Monium read error"):
                    pool.execute_with_retries(query, retry_settings=ydb.RetrySettings(max_retries=0))
                if grpc_code == grpc.StatusCode.UNAVAILABLE:
                    assert service.attempts > 1
                else:
                    assert service.attempts == 1
            finally:
                server.stop(0).wait()

    @link_test_case("#16398")
    def test_basic_reading_solomon(self):
        data_source_query = f"""
            CREATE EXTERNAL DATA SOURCE local_solomon WITH (
                SOURCE_TYPE     = "Monium.Metrics",
                LOCATION        = "{self.solomon_http_endpoint}",
                GRPC_LOCATION   = "{self.solomon_grpc_endpoint}",
                AUTH_METHOD     = "NONE",
                USE_TLS         = "false"
            )"""
        result, error = self.execute_query(data_source_query)
        assert error is None

        # simplest query with default downsampling settings
        query = """
            SELECT * FROM local_solomon.basic_reading WITH (
                program = @@{cluster="basic_reading", service="my_service", test_type="basic_reading_test"}@@,

                from = "1970-01-01T00:00:00Z",
                to = "1970-01-01T00:01:00Z"
            )
        """
        succes, error = self.check_query_result(*self.execute_query(query), False)
        assert succes, error

        # query using `program` param with enabled downsampling
        query = """
            SELECT * FROM local_solomon.basic_reading WITH (
                program = @@{cluster="basic_reading", service="my_service", test_type="basic_reading_test"}@@,

                `downsampling.disabled` = "false",
                `downsampling.aggregation` = "AVG",
                `downsampling.fill` = "PREVIOUS",
                `downsampling.grid_interval` = "15",

                from = "1970-01-01T00:00:00Z",
                to = "1970-01-01T00:01:00Z"
            )
        """
        succes, error = self.check_query_result(*self.execute_query(query), False)
        assert succes, error

        # query using `program` param with disabled downsampling
        query = """
            SELECT * FROM local_solomon.basic_reading WITH (
                program = @@{cluster="basic_reading", service="my_service", test_type="basic_reading_test"}@@,

                `downsampling.disabled` = "true",

                from = "1970-01-01T00:00:00Z",
                to = "1970-01-01T00:01:00Z"
            )
        """
        succes, error = self.check_query_result(*self.execute_query(query), True)
        assert succes, error

        # query using `selectors` param with enabled downsampling
        query = """
            SELECT * FROM local_solomon.basic_reading WITH (
                selectors = @@{cluster="basic_reading", service="my_service", test_type="basic_reading_test"}@@,

                `downsampling.disabled` = "false",
                `downsampling.aggregation` = "AVG",
                `downsampling.fill` = "PREVIOUS",
                `downsampling.grid_interval` = "15",

                from = "1970-01-01T00:00:00Z",
                to = "1970-01-01T00:01:00Z"
            )
        """
        succes, error = self.check_query_result(*self.execute_query(query), False)
        assert succes, error

        # query using `selectors` param with disabled downsampling
        query = """
            SELECT * FROM local_solomon.basic_reading WITH (
                selectors = @@{cluster="basic_reading", service="my_service", test_type="basic_reading_test"}@@,

                `downsampling.disabled` = "true",

                from = "1970-01-01T00:00:00Z",
                to = "1970-01-01T00:01:00Z"
            )
        """
        succes, error = self.check_query_result(*self.execute_query(query), True)
        assert succes, error

        # query using `labels` param
        query = """
            SELECT * FROM local_solomon.basic_reading WITH (
                selectors = @@{cluster="basic_reading", service="my_service", test_type="basic_reading_test"}@@,

                labels = "test_type",

                from = "1970-01-01T00:00:00Z",
                to = "1970-01-01T00:01:00Z"
            )
        """
        result, error = self.execute_query(query)
        assert error is None, error
        assert any(column.name == "test_type" for column in result[0].columns)

        # query using `labels` param
        query = """
            SELECT * FROM local_solomon.basic_reading WITH (
                selectors = @@{cluster="basic_reading", service="my_service", test_type="basic_reading_test"}@@,

                labels = "test_type as tt",

                from = "1970-01-01T00:00:00Z",
                to = "1970-01-01T00:01:00Z"
            )
        """
        result, error = self.execute_query(query)
        assert error is None, error
        assert any(column.name == "tt" for column in result[0].columns)

        # query with a single second interval
        query = """
            SELECT * FROM local_solomon.basic_reading WITH (
                selectors = @@{cluster="basic_reading", service="my_service", test_type="basic_reading_test"}@@,

                from = "1970-01-01T00:00:00Z",
                to = "1970-01-01T00:00:01Z"
            )
        """
        succes, error = self.check_query_result_size(*self.execute_query(query))
        assert succes, error

    @link_test_case("#23192")
    def test_basic_reading_monitoring(self):
        data_source_query = f"""
            CREATE EXTERNAL DATA SOURCE local_monitoring WITH (
                SOURCE_TYPE     = "Monium.Metrics",
                LOCATION        = "{self.solomon_http_endpoint}",
                GRPC_LOCATION   = "{self.solomon_grpc_endpoint}",
                PROJECT         = "basic_reading",
                CLUSTER         = "basic_reading",
                AUTH_METHOD     = "NONE",
                USE_TLS         = "false"
            )"""
        result, error = self.execute_query(data_source_query)
        assert error is None

        # simplest query with default downsampling settings
        query = """
            SELECT * FROM local_monitoring.my_service WITH (
                program = @@{folderId="basic_reading", service="my_service", test_type="basic_reading_test"}@@,

                from = "1970-01-01T00:00:00Z",
                to = "1970-01-01T00:01:00Z"
            )
        """
        succes, error = self.check_query_result(*self.execute_query(query), False)
        assert succes, error

        # query using `program` param with enabled downsampling
        query = """
            SELECT * FROM local_monitoring.my_service WITH (
                program = @@{folderId="basic_reading", service="my_service", test_type="basic_reading_test"}@@,

                `downsampling.disabled` = "false",
                `downsampling.aggregation` = "AVG",
                `downsampling.fill` = "PREVIOUS",
                `downsampling.grid_interval` = "15",

                from = "1970-01-01T00:00:00Z",
                to = "1970-01-01T00:01:00Z"
            )
        """
        succes, error = self.check_query_result(*self.execute_query(query), False)
        assert succes, error

        # query using `program` param with disabled downsampling
        query = """
            SELECT * FROM local_monitoring.my_service WITH (
                program = @@{folderId="basic_reading", service="my_service", test_type="basic_reading_test"}@@,

                `downsampling.disabled` = "true",

                from = "1970-01-01T00:00:00Z",
                to = "1970-01-01T00:01:00Z"
            )
        """
        succes, error = self.check_query_result(*self.execute_query(query), True)
        assert succes, error

        # query using `selectors` param with enabled downsampling
        query = """
            SELECT * FROM local_monitoring.my_service WITH (
                selectors = @@{test_type="basic_reading_test"}@@,

                `downsampling.disabled` = "false",
                `downsampling.aggregation` = "AVG",
                `downsampling.fill` = "PREVIOUS",
                `downsampling.grid_interval` = "15",

                from = "1970-01-01T00:00:00Z",
                to = "1970-01-01T00:01:00Z"
            )
        """
        succes, error = self.check_query_result(*self.execute_query(query), False)
        assert succes, error

        # query using `selectors` param with disabled downsampling
        query = """
            SELECT * FROM local_monitoring.my_service WITH (
                selectors = @@{test_type="basic_reading_test"}@@,

                `downsampling.disabled` = "true",

                from = "1970-01-01T00:00:00Z",
                to = "1970-01-01T00:01:00Z"
            )
        """
        succes, error = self.check_query_result(*self.execute_query(query), True)
        assert succes, error

        # query using `labels` param
        query = """
            SELECT * FROM local_monitoring.my_service WITH (
                selectors = @@{test_type="basic_reading_test"}@@,

                labels = "test_type",

                from = "1970-01-01T00:00:00Z",
                to = "1970-01-01T00:01:00Z"
            )
        """
        result, error = self.execute_query(query)
        assert error is None, error
        assert any(column.name == "test_type" for column in result[0].columns)

        # query using `labels` param
        query = """
            SELECT * FROM local_monitoring.my_service WITH (
                selectors = @@{test_type="basic_reading_test"}@@,

                labels = "test_type as tt",

                from = "1970-01-01T00:00:00Z",
                to = "1970-01-01T00:01:00Z"
            )
        """
        result, error = self.execute_query(query)
        assert error is None, error
        assert any(column.name == "tt" for column in result[0].columns)

        # query with a single second interval
        query = """
            SELECT * FROM local_monitoring.my_service WITH (
                selectors = @@{test_type="basic_reading_test"}@@,

                from = "1970-01-01T00:00:00Z",
                to = "1970-01-01T00:00:01Z"
            )
        """
        succes, error = self.check_query_result_size(*self.execute_query(query))
        assert succes, error
