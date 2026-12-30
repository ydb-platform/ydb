import json
import logging
import pytest
import random
import re
import string
import time
from operator import add
from datetime import datetime, timezone
from html import unescape
from typing import Callable
from urllib.parse import parse_qs, urlsplit

import requests

import ydb

from ydb.tests.fq.streaming_common.common import (
    Kikimr,
    StreamingTestBase,
    YdbClient,
    counter_nodes,
    get_sensors,
    max_json_depth,
    monitoring_endpoint,
)
from ydb.tests.library.common.helpers import plain_or_under_sanitizer
from ydb.tests.library.common.wait_for import wait_for
from ydb.tests.library.test_meta import link_test_case
from ydb.tests.tools.datastreams_helpers.control_plane import create_read_rule, create_stream, delete_stream

logger = logging.getLogger(__name__)


class TestStreamingInYdb(StreamingTestBase):

    @pytest.mark.parametrize("replace", [False, True], ids=["alter", "replace"])
    @pytest.mark.parametrize(
        "kikimr",
        [{"enable_streaming_query_read_from": True, "enable_streaming_query_state_recompute": True}],
        indirect=True,
    )
    def test_show_create_streaming_query_round_trip(
        self, kikimr: Kikimr, entity_name: Callable[[str], str], replace: bool
    ) -> None:
        inp, out, endpoint = self.get_io_names(kikimr, name="show_create", local_topics=True, entity_name=entity_name)
        name = f"{entity_name('folder')}/copy"
        path = f"{kikimr.get_database_name()}/{name}"
        query = kikimr.ydb_client.query
        output_from = "Timestamp('2025-05-04T11:30:34.336938Z')"
        query(f"""
            CREATE STREAMING QUERY `{name}` WITH (
                RUN = FALSE, READ_FROM = EARLIEST, OUTPUT_FROM = {output_from}
            ) AS DO BEGIN
                INSERT INTO {out} SELECT Data FROM {inp};
            END DO
        """)
        try:
            (initial,) = query(f"SHOW CREATE STREAMING QUERY `{name}`")[0].rows
            assert "READ_FROM = EARLIEST" in initial.CreateQuery
            assert f"OUTPUT_FROM = {output_from}" in initial.CreateQuery

            if replace:
                change = f"CREATE OR REPLACE STREAMING QUERY `{name}` WITH"
            else:
                change = f"ALTER STREAMING QUERY `{name}` SET"
            query(f"""
                {change} (RUN = TRUE, FORCE = TRUE) AS DO BEGIN
                    INSERT INTO {out} SELECT "updated-" || Data AS Data FROM {inp};
                END DO
            """)
            self.wait_completed_checkpoints(kikimr, query_name=name)

            if not replace:
                (started,) = query(f"SHOW CREATE STREAMING QUERY `{path}`")[0].rows
                assert "READ_FROM = EARLIEST" in started.CreateQuery
                assert f"OUTPUT_FROM = {output_from}" in started.CreateQuery
                query(f"ALTER STREAMING QUERY `{name}` SET (RUN = FALSE)")
                query(f"ALTER STREAMING QUERY `{name}` SET (RUN = TRUE)")
                self.wait_completed_checkpoints(kikimr, query_name=name)

            (row,) = query(f"SHOW CREATE STREAMING QUERY `{path}`")[0].rows
            assert row.Path == name
            assert row.PathType == "StreamingQuery"
            assert "RUN = TRUE" in row.CreateQuery
            assert "READ_FROM" not in row.CreateQuery
            assert "OUTPUT_FROM" not in row.CreateQuery

            query(f"DROP STREAMING QUERY `{name}`")
            with pytest.raises((ydb.issues.Aborted, ydb.issues.SchemeError), match="Path not found"):
                query(f"SHOW CREATE STREAMING QUERY `{path}`")

            query(row.CreateQuery)
            self.wait_completed_checkpoints(kikimr, query_name=name)
            self.write_stream(data=["after-recreation"], endpoint=endpoint)
            assert self.read_stream(messages_count=1, endpoint=endpoint) == ["updated-after-recreation"]
        finally:
            query(f"DROP STREAMING QUERY IF EXISTS `{name}`")

    def test_show_create_streaming_query_permissions(self, kikimr: Kikimr, entity_name: Callable[[str], str]) -> None:
        inp, out, _ = self.get_io_names(kikimr, name="show_create_acl", local_topics=True, entity_name=entity_name)
        name = entity_name("private_query")
        viewer = f"{entity_name('viewer')}@builtin"
        admin = kikimr.ydb_client
        database = kikimr.get_database_name()
        show = f"SHOW CREATE STREAMING QUERY `{name}`"
        admin.query(f"""
            CREATE STREAMING QUERY `{name}` WITH (RUN = FALSE) AS DO BEGIN
                INSERT INTO {out} SELECT Data FROM {inp};
            END DO
        """)
        try:
            (owner_row,) = admin.query(show)[0].rows
            admin.query(f"GRANT 'ydb.database.connect' ON `{database}` TO `{viewer}`")
            client = YdbClient.from_driver_config(endpoint=kikimr.endpoint.endpoint, database=database, token=viewer)
            try:
                with pytest.raises(ydb.issues.Unauthorized, match="Access denied"):
                    client.query(show)
                admin.query(f"GRANT DESCRIBE SCHEMA ON `{name}` TO `{viewer}`")
                (viewer_row,) = client.query(show)[0].rows
                assert viewer_row.CreateQuery == owner_row.CreateQuery
            finally:
                client.stop()
        finally:
            admin.query(f"DROP STREAMING QUERY `{name}`")
            admin.query(f"REVOKE 'ydb.database.connect' ON `{database}` FROM `{viewer}`")

    @pytest.mark.parametrize(
        "use_partition_balancing", [True, False], ids=["partition_balancing", "no_partition_balancing"]
    )
    @pytest.mark.parametrize("local_topics", [True, False])
    def test_read_topic(
        self: StreamingTestBase,
        kikimr: Kikimr,
        entity_name: Callable[[str], str],
        local_topics: bool,
        use_partition_balancing,
    ) -> None:
        input_name, endpoint = self.get_input_name(
            kikimr, f"test_read_topic{local_topics!s:.1}{use_partition_balancing!s:.1}", local_topics, entity_name
        )

        sql = f"""SELECT time FROM {input_name}
            WITH (
                STREAMING = "TRUE",
                FORMAT = "json_each_row",
                SCHEMA = (time String NOT NULL)
            )
            LIMIT 1"""
        if use_partition_balancing:
            sql = 'PRAGMA pq.MaxPartitionReadSkew = "10s";\n' + sql

        future = kikimr.ydb_client.query_async(sql)
        time.sleep(1)
        data = ['{"time": "lunch time"}']
        self.write_stream(data, endpoint=endpoint)
        result_sets = future.result()
        assert result_sets[0].rows[0]['time'] == b'lunch time'

    @pytest.mark.parametrize("local_topics", [True, False])
    def test_read_topic_csv(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        """FORMAT csv: one topic message = one CSV row (ClickHouseClient.ParseFormat, no row dispatcher).

        S3 batch analogs: `test_formats.TestS3Formats.test_csv_format_no_header`, etc.
        """
        input_name, endpoint = self.get_input_name(kikimr, "test_read_topic_csv", local_topics, entity_name)

        sql = f"""SELECT time FROM {input_name}
            WITH (
                STREAMING = "TRUE",
                FORMAT = "csv",
                SCHEMA = (time String NOT NULL)
            )
            LIMIT 1"""

        future = kikimr.ydb_client.query_async(sql)
        time.sleep(1)
        data = ["lunch time"]
        self.write_stream(data, endpoint=endpoint)
        result_sets = future.result()
        assert result_sets[0].rows[0]["time"] == b"lunch time"

    @pytest.mark.parametrize("local_topics", [True, False])
    def test_read_topic_csv_with_names(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        """FORMAT csv_with_names: header + data line per message (same CH parser as S3; no row dispatcher).

        S3 analog: `test_formats.TestS3Formats.test_format` / `test_custom_csv_delimiter_csv_with_names` (csv_with_names).
        """
        input_name, endpoint = self.get_input_name(kikimr, "test_read_topic_csv_with_names", local_topics, entity_name)

        sql = f"""SELECT time FROM {input_name}
            WITH (
                STREAMING = "TRUE",
                FORMAT = "csv_with_names",
                SCHEMA = (time String NOT NULL)
            )
            LIMIT 1"""

        future = kikimr.ydb_client.query_async(sql)
        time.sleep(1)
        data = ["time\nlunch time\n"]
        self.write_stream(data, endpoint=endpoint)
        result_sets = future.result()
        assert result_sets[0].rows[0]["time"] == b"lunch time"

    @pytest.mark.parametrize("local_topics", [True, False])
    def test_csv_projection_column_order(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        """Headerless CSV: file fields follow SCHEMA order; SELECT only reorders output columns.

        S3 analog: `test_formats.TestS3Formats.test_csv_projection_column_order`.
        """
        input_name, endpoint = self.get_input_name(
            kikimr, "test_csv_projection_column_order", local_topics, entity_name
        )

        sql = f"""SELECT b, a FROM {input_name}
            WITH (
                STREAMING = "TRUE",
                FORMAT = "csv",
                SCHEMA = (a String NOT NULL, b String NOT NULL)
            )
            LIMIT 1"""

        future = kikimr.ydb_client.query_async(sql)
        time.sleep(1)
        # SCHEMA (a, b): first CSV field is `a`, second is `b`.
        data = ["aa,bb"]
        self.write_stream(data, endpoint=endpoint)
        result_sets = future.result()
        row = result_sets[0].rows[0]
        assert row["b"] == b"bb"
        assert row["a"] == b"aa"

    @pytest.mark.parametrize("local_topics", [True, False])
    def test_csv_with_names_projection_column_order(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        """csv_with_names: header names map fields; SCHEMA order vs header row; SELECT only reorders output.

        S3 analog: `test_formats.TestS3Formats.test_csv_with_names_projection_column_order`.
        """
        input_name, endpoint = self.get_input_name(
            kikimr, "test_csv_with_names_projection_column_order", local_topics, entity_name
        )

        sql = f"""SELECT b, a FROM {input_name}
            WITH (
                STREAMING = "TRUE",
                FORMAT = "csv_with_names",
                SCHEMA = (a String NOT NULL, b String NOT NULL)
            )
            LIMIT 1"""

        future = kikimr.ydb_client.query_async(sql)
        time.sleep(1)
        # Header lists a then b; data line matches that order (same as SCHEMA declaration order).
        data = ["a,b\naa,bb\n"]
        self.write_stream(data, endpoint=endpoint)
        result_sets = future.result()
        row = result_sets[0].rows[0]
        assert row["b"] == b"bb"
        assert row["a"] == b"aa"

    @pytest.mark.parametrize("local_topics", [True, False])
    def test_custom_csv_delimiter_csv_with_names(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        """Analog of `TestS3Formats.test_custom_csv_delimiter_csv_with_names` (semicolon + header per message)."""
        input_name, endpoint = self.get_input_name(
            kikimr, "test_custom_csv_delimiter_csv_with_names", local_topics, entity_name
        )

        sql = f"""SELECT * FROM {input_name}
            WITH (
                STREAMING = "TRUE",
                FORMAT = "csv_with_names",
                csv_delimiter = ";",
                SCHEMA = (
                    Fruit String NOT NULL,
                    Price Int NOT NULL,
                    Weight Int NOT NULL
                )
            )
            LIMIT 3"""

        future = kikimr.ydb_client.query_async(sql)
        time.sleep(1)
        data = [
            "Fruit;Price;Weight\nBanana;3;100\n",
            "Fruit;Price;Weight\nApple;2;22\n",
            "Fruit;Price;Weight\nPear;15;33\n",
        ]
        self.write_stream(data, endpoint=endpoint)
        result_sets = future.result()
        rows = result_sets[0].rows
        assert len(rows) == 3
        assert rows[0]["Fruit"] == b"Banana" and rows[0]["Price"] == 3 and rows[0]["Weight"] == 100
        assert rows[1]["Fruit"] == b"Apple" and rows[1]["Price"] == 2 and rows[1]["Weight"] == 22
        assert rows[2]["Fruit"] == b"Pear" and rows[2]["Price"] == 15 and rows[2]["Weight"] == 33

    @pytest.mark.parametrize("local_topics", [True, False])
    def test_custom_csv_delimiter_csv(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        """Analog of `TestS3Formats.test_custom_csv_delimiter_csv` / `test_csv_format_custom_delimiter`."""
        input_name, endpoint = self.get_input_name(kikimr, "test_custom_csv_delimiter_csv", local_topics, entity_name)

        sql = f"""SELECT * FROM {input_name}
            WITH (
                STREAMING = "TRUE",
                FORMAT = "csv",
                csv_delimiter = ";",
                SCHEMA = (
                    Fruit String NOT NULL,
                    Price Int NOT NULL,
                    Weight Int NOT NULL
                )
            )
            LIMIT 3"""

        future = kikimr.ydb_client.query_async(sql)
        time.sleep(1)
        data = ["Banana;3;100", "Apple;2;22", "Pear;15;33"]
        self.write_stream(data, endpoint=endpoint)
        result_sets = future.result()
        rows = result_sets[0].rows
        assert len(rows) == 3
        assert rows[0]["Fruit"] == b"Banana" and rows[0]["Price"] == 3 and rows[0]["Weight"] == 100
        assert rows[1]["Fruit"] == b"Apple" and rows[1]["Price"] == 2 and rows[1]["Weight"] == 22
        assert rows[2]["Fruit"] == b"Pear" and rows[2]["Price"] == 15 and rows[2]["Weight"] == 33

    @pytest.mark.parametrize("local_topics", [True, False])
    def test_csv_delimiter_invalid_format_rejected(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        input_name, _ = self.get_input_name(
            kikimr, "test_csv_delimiter_invalid_format_rejected", local_topics, entity_name
        )

        sql = f"""SELECT * FROM {input_name}
            WITH (
                STREAMING = "TRUE",
                FORMAT = "json_each_row",
                csv_delimiter = ";",
                SCHEMA = (time String NOT NULL)
            )
            LIMIT 1"""

        with pytest.raises(ydb.issues.Error) as exc_info:
            kikimr.ydb_client.query(sql)
        assert "csv_delimiter can only be used with csv or csv_with_names format" in str(exc_info.value)

    @pytest.mark.parametrize("local_topics", [True, False])
    def test_csv_delimiter_must_be_single_character_rejected(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        input_name, _ = self.get_input_name(
            kikimr, "test_csv_delimiter_must_be_single_character_rejected", local_topics, entity_name
        )

        sql = f"""SELECT * FROM {input_name}
            WITH (
                STREAMING = "TRUE",
                FORMAT = "csv",
                csv_delimiter = ";;",
                SCHEMA = (time String NOT NULL)
            )
            LIMIT 1"""

        with pytest.raises(ydb.issues.Error) as exc_info:
            kikimr.ydb_client.query(sql)
        assert "csv_delimiter must be single character" in str(exc_info.value)

    @pytest.mark.parametrize("local_topics", [True, False])
    def test_csv_empty_schema_rejected(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        """Analog of `TestS3Formats.test_csv_empty_schema_rejected`."""
        input_name, endpoint = self.get_input_name(kikimr, "test_csv_empty_schema_rejected", local_topics, entity_name)

        sql = f"""SELECT * FROM {input_name}
            WITH (
                STREAMING = "TRUE",
                FORMAT = "csv",
                SCHEMA = ()
            )
            LIMIT 1"""

        with pytest.raises(ydb.issues.Error) as exc_info:
            kikimr.ydb_client.query(sql)
        assert "csv format requires SCHEMA with explicitly listed column names to determine column order" in str(
            exc_info.value
        )

    @pytest.mark.parametrize("local_topics", [True, False])
    def test_csv_projection_single_column(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        """Analog of `TestS3Formats.test_csv_projection_single_column`."""
        input_name, endpoint = self.get_input_name(
            kikimr, "test_csv_projection_single_column", local_topics, entity_name
        )

        sql = f"""SELECT b FROM {input_name}
            WITH (
                STREAMING = "TRUE",
                FORMAT = "csv",
                SCHEMA = (a String NOT NULL, b String NOT NULL)
            )
            LIMIT 1"""

        future = kikimr.ydb_client.query_async(sql)
        time.sleep(1)
        self.write_stream(["aa,bb"], endpoint=endpoint)
        result_sets = future.result()
        assert len(result_sets[0].rows) == 1
        assert result_sets[0].rows[0]["b"] == b"bb"

    @pytest.mark.parametrize("local_topics", [True, False])
    def test_csv_projection_column_order_non_alphabetical_schema(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        """Analog of `TestS3Formats.test_csv_projection_column_order_non_alphabetical_schema`."""
        input_name, endpoint = self.get_input_name(
            kikimr, "test_csv_projection_nonalpha_schema", local_topics, entity_name
        )

        sql = f"""SELECT a, b FROM {input_name}
            WITH (
                STREAMING = "TRUE",
                FORMAT = "csv",
                SCHEMA = (b String NOT NULL, a String NOT NULL)
            )
            LIMIT 1"""

        future = kikimr.ydb_client.query_async(sql)
        time.sleep(1)
        self.write_stream(["bb,aa"], endpoint=endpoint)
        result_sets = future.result()
        row = result_sets[0].rows[0]
        assert row["a"] == b"aa"
        assert row["b"] == b"bb"

    @pytest.mark.parametrize("local_topics", [True, False])
    def test_csv_no_header_three_rows(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        """Analog of `TestS3Formats.test_csv_format_no_header` (same data as test_format_data/test_no_header.csv)."""
        input_name, endpoint = self.get_input_name(kikimr, "test_csv_no_header_three_rows", local_topics, entity_name)

        sql = f"""SELECT * FROM {input_name}
            WITH (
                STREAMING = "TRUE",
                FORMAT = "csv",
                SCHEMA = (
                    Fruit String NOT NULL,
                    Price Int NOT NULL,
                    Weight Int NOT NULL
                )
            )
            LIMIT 3"""

        future = kikimr.ydb_client.query_async(sql)
        time.sleep(1)
        data = ["Banana,3,100", "Apple,2,22", "Pear,15,33"]
        self.write_stream(data, endpoint=endpoint)
        result_sets = future.result()
        rows = result_sets[0].rows
        assert len(rows) == 3
        assert rows[0]["Fruit"] == b"Banana" and rows[0]["Price"] == 3 and rows[0]["Weight"] == 100
        assert rows[1]["Fruit"] == b"Apple" and rows[1]["Price"] == 2 and rows[1]["Weight"] == 22
        assert rows[2]["Fruit"] == b"Pear" and rows[2]["Price"] == 15 and rows[2]["Weight"] == 33

    @pytest.mark.parametrize("local_topics", [True, False])
    def test_csv_no_header_select_price(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        """Analog of `TestS3Formats.test_csv_format_no_header_project_non_first_alphabetic_column`."""
        input_name, endpoint = self.get_input_name(kikimr, "test_csv_no_header_select_price", local_topics, entity_name)

        sql = f"""SELECT Price FROM {input_name}
            WITH (
                STREAMING = "TRUE",
                FORMAT = "csv",
                SCHEMA = (
                    Fruit String NOT NULL,
                    Price Int NOT NULL,
                    Weight Int NOT NULL
                )
            )
            LIMIT 3"""

        future = kikimr.ydb_client.query_async(sql)
        time.sleep(1)
        data = ["Banana,3,100", "Apple,2,22", "Pear,15,33"]
        self.write_stream(data, endpoint=endpoint)
        result_sets = future.result()
        rows = result_sets[0].rows
        assert len(rows) == 3
        assert rows[0]["Price"] == 3
        assert rows[1]["Price"] == 2
        assert rows[2]["Price"] == 15

    @pytest.mark.parametrize("local_topics", [True, False])
    def test_csv_physical_column_order(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        """Analog of `TestS3Formats.test_csv_format_schema_order_differs_from_alphabet`."""
        input_name, endpoint = self.get_input_name(kikimr, "test_csv_physical_column_order", local_topics, entity_name)

        sql = f"""SELECT * FROM {input_name}
            WITH (
                STREAMING = "TRUE",
                FORMAT = "csv",
                SCHEMA = (
                    Weight Int NOT NULL,
                    Price Int NOT NULL,
                    Fruit String NOT NULL
                )
            )
            LIMIT 1"""

        future = kikimr.ydb_client.query_async(sql)
        time.sleep(1)
        self.write_stream(["100,3,Banana"], endpoint=endpoint)
        result_sets = future.result()
        row = result_sets[0].rows[0]
        assert row["Weight"] == 100
        assert row["Price"] == 3
        assert row["Fruit"] == b"Banana"

    @pytest.mark.parametrize("local_topics", [True, False])
    def test_read_topic_shared_reading_limit(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        inp, out, endpoint = self.get_io_names(
            kikimr,
            f"shared_reading_limit{local_topics!s:.1}",
            local_topics,
            entity_name,
            partitions_count=10,
            shared=True,
        )

        sql = R'''
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                $in = SELECT time FROM {inp}
                WITH (
                    FORMAT="json_each_row",
                    SCHEMA=(time String NOT NULL))
                WHERE time like "%lunch%";
                INSERT INTO {out} SELECT time FROM $in;
            END DO;'''

        query_name1 = f"test_read_topic_shared_reading_limit1_{local_topics!s:.1}"
        query_name2 = f"test_read_topic_shared_reading_limit2_{local_topics!s:.1}"
        kikimr.ydb_client.query(sql.format(query_name=query_name1, inp=inp, out=out))
        kikimr.ydb_client.query(sql.format(query_name=query_name2, inp=inp, out=out))
        self.wait_completed_checkpoints(kikimr, query_name1)
        self.wait_completed_checkpoints(kikimr, query_name2)

        data = ['{"time": "lunch time"}']
        expected_data = ['lunch time', 'lunch time']
        self.write_stream(data, endpoint=endpoint)
        assert self.read_stream(len(expected_data), topic_path=self.output_topic, endpoint=endpoint) == expected_data

        sql_drop = R'''DROP STREAMING QUERY `{query_name}`;'''
        kikimr.ydb_client.query(sql_drop.format(query_name=query_name1))
        kikimr.ydb_client.query(sql_drop.format(query_name=query_name2))

    @pytest.mark.parametrize(
        "kikimr",
        [
            {"enable_user_attributes_in_topic_query": True},
            {"enable_user_attributes_in_topic_query": False},
        ],
        ids=["ua_on", "ua_off"],
        indirect=["kikimr"],
    )
    def test_read_user_attributes(self, kikimr, entity_name, request):
        cfg = request.node.callspec.params["kikimr"]
        enable_message_meta_flag = cfg["enable_user_attributes_in_topic_query"]

        inp, endpoint = self.get_input_name(
            kikimr,
            "ua",
            True,
            entity_name,
            partitions_count=1,
        )

        sql = f"""
            SELECT
                field1,
                field2,
                Unwrap(DictLookup(__ydb_user_attributes, "trace_id")) AS trace_id
            FROM {inp}
            WITH (
                STREAMING = "TRUE",
                FORMAT = "json_each_row",
                SCHEMA = (field1 String NOT NULL, field2 Int32 NOT NULL)
            )
            LIMIT 1
        """

        if not enable_message_meta_flag:
            with pytest.raises(ydb.issues.GenericError) as excinfo:
                kikimr.ydb_client.query(sql)
            err = str(excinfo.value)
            assert "Member not found: __ydb_user_attributes" in err
            return

        future = kikimr.ydb_client.query_async(sql)
        time.sleep(1)

        rows = [('{"field1": "value1", "field2": 105}', {"trace_id": "tid-a"})]
        self.write_stream_with_message_metadata(kikimr, rows, endpoint=endpoint)

        result_sets = future.result()
        row = result_sets[0].rows[0]
        assert row["field1"] == b"value1"
        assert row["field2"] == 105
        assert row["trace_id"] == b"tid-a"

    @pytest.mark.parametrize(
        "kikimr",
        [
            {"enable_user_attributes_in_topic_query": True},
            {"enable_user_attributes_in_topic_query": False},
        ],
        ids=["ua_on", "ua_off"],
        indirect=["kikimr"],
    )
    def test_read_user_attributes_in_streaming_query(self, kikimr, entity_name, request):
        cfg = request.node.callspec.params["kikimr"]
        enable_message_meta_flag = cfg["enable_user_attributes_in_topic_query"]

        inp, out, endpoint = self.get_io_names(
            kikimr,
            "ua_sq",
            True,
            entity_name,
            partitions_count=1,
        )
        query_name = "ua_sq"
        sql = R'''
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO {out} SELECT UNWRAP(Yson::SerializeJson(Yson::From(TableRow())))
                FROM (
                    SELECT
                        field1,
                        field2,
                        Unwrap(DictLookup(__ydb_user_attributes, "trace_id")) AS trace_id
                    FROM {inp}
                    WITH (
                        FORMAT="json_each_row",
                        SCHEMA=(field1 String NOT NULL, field2 Int32 NOT NULL)
                    )
                );
            END DO;'''

        if not enable_message_meta_flag:
            with pytest.raises(ydb.issues.GenericError) as excinfo:
                kikimr.ydb_client.query(sql.format(query_name=query_name, inp=inp, out=out))
            err = str(excinfo.value)
            assert "Member not found: __ydb_user_attributes" in err
            return

        kikimr.ydb_client.query(sql.format(query_name=query_name, inp=inp, out=out))
        self.wait_completed_checkpoints(kikimr, query_name)

        rows = [('{"field1": "value1", "field2": 105}', {"trace_id": "tid-sq"})]
        self.write_stream_with_message_metadata(kikimr, rows, endpoint=endpoint)
        result = self.read_stream(1, topic_path=self.output_topic, endpoint=endpoint)[0]
        assert json.loads(result) == {
            "field1": "value1",
            "field2": 105,
            "trace_id": "tid-sq",
        }

        kikimr.ydb_client.query(f"DROP STREAMING QUERY `{query_name}`;")

    # --- Issue #40506: Missing key in non-empty dictionary ---
    def test_ua_missing_key_in_nonempty_dict(self, kikimr, entity_name):
        """DictLookup for a key that is NOT in the metadata must return NULL (Optional<String>)."""
        inp, endpoint = self.get_input_name(
            kikimr,
            "ua_miss_key",
            True,
            entity_name,
            partitions_count=1,
        )

        sql = f"""SELECT
    field1,
    DictLookup(__ydb_user_attributes, "missing_key") AS missing_val,
    Unwrap(DictLookup(__ydb_user_attributes, "present_key")) AS present_val
FROM {inp}
WITH (
    STREAMING = "TRUE",
    FORMAT = "json_each_row",
    SCHEMA = (field1 String NOT NULL)
)
LIMIT 1"""

        future = kikimr.ydb_client.query_async(sql)
        time.sleep(1)

        rows = [('{"field1": "v1"}', {"present_key": "hello"})]
        self.write_stream_with_message_metadata(kikimr, rows, endpoint=endpoint)

        result_sets = future.result()
        row = result_sets[0].rows[0]
        assert row["field1"] == b"v1"
        assert row["missing_val"] is None
        assert row["present_val"] == b"hello"

    # --- Issue #40507: When no user attribute provided returns empty dict ---
    def test_ua_no_attributes_returns_empty_dict(self, kikimr, entity_name):
        """When a message has no metadata_items, __ydb_user_attributes must be an empty Dict."""
        inp, endpoint = self.get_input_name(
            kikimr,
            "ua_empty",
            True,
            entity_name,
            partitions_count=1,
        )

        sql = f"""SELECT
    field1,
    DictLength(__ydb_user_attributes) AS dict_len
FROM {inp}
WITH (
    STREAMING = "TRUE",
    FORMAT = "json_each_row",
    SCHEMA = (field1 String NOT NULL)
)
LIMIT 1"""

        future = kikimr.ydb_client.query_async(sql)
        time.sleep(1)

        data = ['{"field1": "v1"}']
        self.write_stream(data, endpoint=endpoint)

        result_sets = future.result()
        row = result_sets[0].rows[0]
        assert row["field1"] == b"v1"
        assert row["dict_len"] == 0

    # --- Issue #40508: Empty dictionary metadata_items equivalent to empty dict ---
    def test_ua_empty_metadata_items_is_empty_dict(self, kikimr, entity_name):
        """Explicitly empty metadata_items should produce the same empty dict as no metadata at all."""
        inp, endpoint = self.get_input_name(
            kikimr,
            "ua_empty_meta",
            True,
            entity_name,
            partitions_count=1,
        )

        sql = f"""SELECT
    field1,
    DictLength(__ydb_user_attributes) AS dict_len,
    DictLookup(__ydb_user_attributes, "any_key") AS any_val
FROM {inp}
WITH (
    STREAMING = "TRUE",
    FORMAT = "json_each_row",
    SCHEMA = (field1 String NOT NULL)
)
LIMIT 1"""

        future = kikimr.ydb_client.query_async(sql)
        time.sleep(1)

        # Write with explicitly empty metadata
        rows = [('{"field1": "v1"}', {})]
        self.write_stream_with_message_metadata(kikimr, rows, endpoint=endpoint)

        result_sets = future.result()
        row = result_sets[0].rows[0]
        assert row["field1"] == b"v1"
        assert row["dict_len"] == 0
        assert row["any_val"] is None

    # --- Issue #40509: Multiple keys in metadata ---
    def test_ua_multiple_keys(self, kikimr, entity_name):
        """All pairs from metadata_items are in the dictionary; multiple keys can be extracted independently."""
        inp, endpoint = self.get_input_name(
            kikimr,
            "ua_multi_keys",
            True,
            entity_name,
            partitions_count=1,
        )

        sql = f"""SELECT
    field1,
    Unwrap(DictLookup(__ydb_user_attributes, "key1")) AS val1,
    Unwrap(DictLookup(__ydb_user_attributes, "key2")) AS val2,
    Unwrap(DictLookup(__ydb_user_attributes, "key3")) AS val3,
    DictLength(__ydb_user_attributes) AS dict_len
FROM {inp}
WITH (
    STREAMING = "TRUE",
    FORMAT = "json_each_row",
    SCHEMA = (field1 String NOT NULL)
)
LIMIT 1"""

        future = kikimr.ydb_client.query_async(sql)
        time.sleep(1)

        rows = [('{"field1": "v1"}', {"key1": "aaa", "key2": "bbb", "key3": "ccc"})]
        self.write_stream_with_message_metadata(kikimr, rows, endpoint=endpoint)

        result_sets = future.result()
        row = result_sets[0].rows[0]
        assert row["field1"] == b"v1"
        assert row["val1"] == b"aaa"
        assert row["val2"] == b"bbb"
        assert row["val3"] == b"ccc"
        assert row["dict_len"] == 3

    # --- Issue #40510: All user attributes must be accessible as dictionary ---
    def test_ua_all_attributes_accessible(self, kikimr, entity_name):
        """The full dictionary returned by __ydb_user_attributes must contain all written pairs."""
        inp, endpoint = self.get_input_name(
            kikimr,
            "ua_all_access",
            True,
            entity_name,
            partitions_count=1,
        )

        sql = f"""SELECT
    field1,
    DictKeys(__ydb_user_attributes) AS keys,
    DictLength(__ydb_user_attributes) AS dict_len
FROM {inp}
WITH (
    STREAMING = "TRUE",
    FORMAT = "json_each_row",
    SCHEMA = (field1 String NOT NULL)
)
LIMIT 1"""

        future = kikimr.ydb_client.query_async(sql)
        time.sleep(1)

        meta = {"alpha": "1", "beta": "2", "gamma": "3"}
        rows = [('{"field1": "v1"}', meta)]
        self.write_stream_with_message_metadata(kikimr, rows, endpoint=endpoint)

        result_sets = future.result()
        row = result_sets[0].rows[0]
        assert row["field1"] == b"v1"
        assert row["dict_len"] == 3
        returned_keys = set(k.decode("utf-8") if isinstance(k, bytes) else k for k in row["keys"])
        assert returned_keys == {"alpha", "beta", "gamma"}

    # --- Issue #40511: Special characters and UTF-8 ---
    def test_ua_special_characters_and_utf8(self, kikimr, entity_name):
        """Keys and values with special characters and UTF-8 must be preserved."""
        inp, endpoint = self.get_input_name(
            kikimr,
            "ua_utf8",
            True,
            entity_name,
            partitions_count=1,
        )

        sql = f"""SELECT
    field1,
    Unwrap(DictLookup(__ydb_user_attributes, "ключ")) AS val_ru,
    Unwrap(DictLookup(__ydb_user_attributes, "key with spaces")) AS val_spaces,
    Unwrap(DictLookup(__ydb_user_attributes, "emoji🔑")) AS val_emoji
FROM {inp}
WITH (
    STREAMING = "TRUE",
    FORMAT = "json_each_row",
    SCHEMA = (field1 String NOT NULL)
)
LIMIT 1"""

        future = kikimr.ydb_client.query_async(sql)
        time.sleep(1)

        meta = {
            "ключ": "значение",
            "key with spaces": "value with spaces",
            "emoji🔑": "emoji🎉value",
        }
        rows = [('{"field1": "v1"}', meta)]
        self.write_stream_with_message_metadata(kikimr, rows, endpoint=endpoint)

        result_sets = future.result()
        row = result_sets[0].rows[0]
        assert row["field1"] == b"v1"
        assert row["val_ru"] == "значение".encode("utf-8")
        assert row["val_spaces"] == b"value with spaces"
        assert row["val_emoji"] == "emoji🎉value".encode("utf-8")

    # --- Issue #40512: Multiple messages in a row ---
    def test_ua_multiple_messages(self, kikimr, entity_name):
        """Each message carries its own metadata; streaming query does not mix attributes across messages."""
        inp, out, endpoint = self.get_io_names(
            kikimr,
            "ua_multi_msg",
            True,
            entity_name,
            partitions_count=1,
        )
        query_name = "ua_multi_msg"
        sql = R'''
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO {out} SELECT UNWRAP(Yson::SerializeJson(Yson::From(TableRow())))
                FROM (
                    SELECT
                        field1,
                        Unwrap(DictLookup(__ydb_user_attributes, "msg_id")) AS msg_id
                    FROM {inp}
                    WITH (
                        FORMAT="json_each_row",
                        SCHEMA=(field1 String NOT NULL)
                    )
                );
            END DO;'''

        kikimr.ydb_client.query(sql.format(query_name=query_name, inp=inp, out=out))
        self.wait_completed_checkpoints(kikimr, query_name)

        rows = [
            ('{"field1": "msg1"}', {"msg_id": "id-1"}),
            ('{"field1": "msg2"}', {"msg_id": "id-2"}),
            ('{"field1": "msg3"}', {"msg_id": "id-3"}),
        ]
        self.write_stream_with_message_metadata(kikimr, rows, endpoint=endpoint)

        raw_results = self.read_stream(3, topic_path=self.output_topic, endpoint=endpoint)
        results = [json.loads(raw) for raw in raw_results]

        # Each message must have its own msg_id, not mixed
        msg_ids = {r["msg_id"] for r in results}
        assert msg_ids == {"id-1", "id-2", "id-3"}
        for r in results:
            expected_field1 = "msg" + r["msg_id"][-1]
            assert r["field1"] == expected_field1

        kikimr.ydb_client.query(f"DROP STREAMING QUERY `{query_name}`;")

    # --- Issue #40513: Restart after checkpoint ---
    def test_ua_restart_after_checkpoint(self, kikimr, entity_name):
        """After streaming query restart, metadata processing still works."""
        inp, out, endpoint = self.get_io_names(
            kikimr,
            "ua_restart",
            True,
            entity_name,
            partitions_count=1,
        )
        query_name = "ua_restart"
        sql = R'''
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO {out} SELECT UNWRAP(Yson::SerializeJson(Yson::From(TableRow())))
                FROM (
                    SELECT
                        field1,
                        Unwrap(DictLookup(__ydb_user_attributes, "trace_id")) AS trace_id
                    FROM {inp}
                    WITH (
                        FORMAT="json_each_row",
                        SCHEMA=(field1 String NOT NULL)
                    )
                );
            END DO;'''

        kikimr.ydb_client.query(sql.format(query_name=query_name, inp=inp, out=out))
        self.wait_completed_checkpoints(kikimr, query_name)

        # Write and read before restart
        rows = [('{"field1": "before"}', {"trace_id": "tid-before"})]
        self.write_stream_with_message_metadata(kikimr, rows, endpoint=endpoint)
        result = self.read_stream(1, topic_path=self.output_topic, endpoint=endpoint)[0]
        assert json.loads(result) == {"field1": "before", "trace_id": "tid-before"}

        self.wait_completed_checkpoints(kikimr, query_name)

        # Stop and restart the streaming query
        kikimr.ydb_client.query(f"ALTER STREAMING QUERY `{query_name}` SET (RUN = FALSE);")
        time.sleep(0.5)
        kikimr.ydb_client.query(f"ALTER STREAMING QUERY `{query_name}` SET (RUN = TRUE);")
        self.wait_completed_checkpoints(kikimr, query_name)

        # Write and read after restart
        rows = [('{"field1": "after"}', {"trace_id": "tid-after"})]
        self.write_stream_with_message_metadata(kikimr, rows, endpoint=endpoint)
        result = self.read_stream(1, topic_path=self.output_topic, endpoint=endpoint)[0]
        assert json.loads(result) == {"field1": "after", "trace_id": "tid-after"}

        kikimr.ydb_client.query(f"DROP STREAMING QUERY `{query_name}`;")

    # --- Issue #40514: WHERE predicate works on metadata ---
    def test_ua_where_predicate(self, kikimr, entity_name):
        """WHERE clause can filter on user_attributes values."""
        inp, out, endpoint = self.get_io_names(
            kikimr,
            "ua_where",
            True,
            entity_name,
            partitions_count=1,
        )
        query_name = "ua_where"
        sql = R'''
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO {out} SELECT UNWRAP(Yson::SerializeJson(Yson::From(TableRow())))
                FROM (
                    SELECT
                        field1,
                        Unwrap(DictLookup(__ydb_user_attributes, "priority")) AS priority
                    FROM {inp}
                    WITH (
                        FORMAT="json_each_row",
                        SCHEMA=(field1 String NOT NULL)
                    )
                    WHERE Unwrap(DictLookup(__ydb_user_attributes, "priority")) = "high"
                );
            END DO;'''

        kikimr.ydb_client.query(sql.format(query_name=query_name, inp=inp, out=out))
        self.wait_completed_checkpoints(kikimr, query_name)

        rows = [
            ('{"field1": "low_msg"}', {"priority": "low"}),
            ('{"field1": "high_msg"}', {"priority": "high"}),
            ('{"field1": "medium_msg"}', {"priority": "medium"}),
        ]
        self.write_stream_with_message_metadata(kikimr, rows, endpoint=endpoint)

        result = self.read_stream(1, topic_path=self.output_topic, endpoint=endpoint)[0]
        parsed = json.loads(result)
        assert parsed["field1"] == "high_msg"
        assert parsed["priority"] == "high"

        kikimr.ydb_client.query(f"DROP STREAMING QUERY `{query_name}`;")

    # --- Issue #40515: Reading user_attributes and system attributes in one query ---
    def test_ua_with_system_attributes(self, kikimr, entity_name):
        """user_attributes and other system metadata (e.g. _message_group_id) can be read in one query."""
        inp, endpoint = self.get_input_name(
            kikimr,
            "ua_sys_attr",
            True,
            entity_name,
            partitions_count=1,
        )

        sql = f"""SELECT
    field1,
    Unwrap(DictLookup(__ydb_user_attributes, "trace_id")) AS trace_id,
    __ydb_message_group_id AS producer_id
FROM {inp}
WITH (
    STREAMING = "TRUE",
    FORMAT = "json_each_row",
    SCHEMA = (field1 String NOT NULL)
)
LIMIT 1"""

        future = kikimr.ydb_client.query_async(sql)
        time.sleep(1)

        rows = [('{"field1": "v1"}', {"trace_id": "tid-sys"})]
        self.write_stream_with_message_metadata(kikimr, rows, endpoint=endpoint)

        result_sets = future.result()
        row = result_sets[0].rows[0]
        assert row["field1"] == b"v1"
        assert row["trace_id"] == b"tid-sys"
        # producer_id should be non-empty (set by the writer)
        assert row["producer_id"] is not None and len(row["producer_id"]) > 0

    # --- Issue #40516: json_each_row + SCHEMA + user_attributes ---
    def test_ua_json_each_row_with_schema(self, kikimr, entity_name):
        """user_attributes works with json_each_row format and explicit SCHEMA for payload."""
        inp, endpoint = self.get_input_name(
            kikimr,
            "ua_json_schema",
            True,
            entity_name,
            partitions_count=1,
        )

        sql = f"""SELECT
    name,
    age,
    Unwrap(DictLookup(__ydb_user_attributes, "source")) AS source
FROM {inp}
WITH (
    STREAMING = "TRUE",
    FORMAT = "json_each_row",
    SCHEMA = (name String NOT NULL, age Int32 NOT NULL)
)
LIMIT 1"""

        future = kikimr.ydb_client.query_async(sql)
        time.sleep(1)

        rows = [('{"name": "Alice", "age": 30}', {"source": "test-system"})]
        self.write_stream_with_message_metadata(kikimr, rows, endpoint=endpoint)

        result_sets = future.result()
        row = result_sets[0].rows[0]
        assert row["name"] == b"Alice"
        assert row["age"] == 30
        assert row["source"] == b"test-system"

    # --- Issue #40517: user_attributes in remote topics ---
    def test_ua_remote_topics(self, kikimr, entity_name):
        """user_attributes works when reading from a topic via an external data source (remote topic)."""
        inp, endpoint = self.get_input_name(
            kikimr,
            "ua_remote",
            False,
            entity_name,
            partitions_count=1,
        )

        sql = f"""SELECT
    field1,
    Unwrap(DictLookup(__ydb_user_attributes, "trace_id")) AS trace_id
FROM {inp}
WITH (
    STREAMING = "TRUE",
    FORMAT = "json_each_row",
    SCHEMA = (field1 String NOT NULL)
)
LIMIT 1"""

        future = kikimr.ydb_client.query_async(sql)
        time.sleep(1)

        rows = [('{"field1": "remote_v1"}', {"trace_id": "tid-remote"})]
        self.write_stream_with_message_metadata(kikimr, rows, endpoint=endpoint)

        result_sets = future.result()
        row = result_sets[0].rows[0]
        assert row["field1"] == b"remote_v1"
        assert row["trace_id"] == b"tid-remote"

    # --- Issue #40518: NEG Reading __ydb_user_attributes FROM some_table fails ---
    def test_ua_neg_from_table_fails(self, kikimr, entity_name):
        """__ydb_user_attributes must fail when used on a regular table (not a topic)."""
        table_name = entity_name("ua_neg_table")
        kikimr.ydb_client.query(f"""
            CREATE TABLE `{table_name}` (
                id Int32 NOT NULL,
                value String,
                PRIMARY KEY (id)
            );
        """)

        sql = f"""SELECT
    id,
    __ydb_user_attributes AS ua
FROM `{table_name}`"""

        with pytest.raises(ydb.issues.GenericError):
            kikimr.ydb_client.query(sql)

        kikimr.ydb_client.query(f"DROP TABLE `{table_name}`;")

    @pytest.mark.parametrize(
        "use_partition_balancing", [True, False], ids=["partition_balancing", "no_partition_balancing"]
    )
    @pytest.mark.parametrize("local_topics", [True, False])
    def test_restart_query(
        self: StreamingTestBase,
        kikimr: Kikimr,
        entity_name: Callable[[str], str],
        local_topics: bool,
        use_partition_balancing,
    ) -> None:
        inp, out, endpoint = self.get_io_names(
            kikimr, "test_restart_query", local_topics, entity_name, partitions_count=10
        )

        name = f"test_restart_query_{local_topics!s:.1}{use_partition_balancing!s:.1}"
        pragma = 'PRAGMA pq.MaxPartitionReadSkew = "10s";\n' if use_partition_balancing else ""
        sql = (
            R'''
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                '''
            + pragma
            + R'''$in = SELECT time FROM {inp}
                WITH (
                    FORMAT="json_each_row",
                    SCHEMA=(time String NOT NULL))
                WHERE time like "%lunch%";
                INSERT INTO {out} SELECT time FROM $in;
            END DO;'''
        )

        kikimr.ydb_client.query(sql.format(query_name=name, inp=inp, out=out))
        self.wait_completed_checkpoints(kikimr, name)

        data = ['{"time": "lunch time"}']
        expected_data = ['lunch time']
        self.write_stream(data, endpoint=endpoint)

        assert self.read_stream(len(expected_data), topic_path=self.output_topic, endpoint=endpoint) == expected_data
        self.wait_completed_checkpoints(kikimr, name)

        kikimr.ydb_client.query(f"ALTER STREAMING QUERY `{name}` SET (RUN = FALSE);")
        time.sleep(0.5)

        data = ['{"time": "next lunch time"}']
        expected_data = ['next lunch time']
        self.write_stream(data, endpoint=endpoint)

        kikimr.ydb_client.query(f"ALTER STREAMING QUERY `{name}` SET (RUN = TRUE);")
        assert self.read_stream(len(expected_data), topic_path=self.output_topic, endpoint=endpoint) == expected_data

        kikimr.ydb_client.query(f"DROP STREAMING QUERY `{name}`;")

    @pytest.mark.parametrize("local_topics", [True, False], ids=["local", "external"])
    @pytest.mark.parametrize("committed_offset", [0, 1], ids=["zero_offset", "nonzero_offset"])
    @pytest.mark.parametrize("checkpoint_has_data", [False, True], ids=["empty_checkpoint", "data_checkpoint"])
    def test_restart_query_with_consumer_offset(
        self: StreamingTestBase,
        kikimr: Kikimr,
        entity_name: Callable[[str], str],
        local_topics: bool,
        committed_offset: int,
        checkpoint_has_data: bool,
    ) -> None:
        inp, out, endpoint = self.get_io_names(kikimr, "consumer_offset", local_topics, entity_name)
        create_read_rule(self.input_topic, self.consumer_name, default_endpoint=endpoint)
        topic_client = self.get_ydb_client(kikimr, local_topics).driver.topic_client
        query_name = entity_name("consumer_offset_query")
        query_path = f"{kikimr.get_database_name()}/{query_name}"

        def consumer_stats():
            description = topic_client.describe_consumer(self.input_topic, self.consumer_name, include_stats=True)
            assert len(description.partitions) == 1
            stats = description.partitions[0].partition_consumer_stats
            assert stats is not None
            return stats

        def wait_consumer_session(running):
            assert wait_for(
                lambda: bool(consumer_stats().read_session_id) == running,
                timeout_seconds=60,
                step_seconds=0.5,
            ), f"Expected consumer session running={running}: {consumer_stats()}"

        def commit_offset(offset):
            topic_client.commit_offset(self.input_topic, self.consumer_name, partition_id=0, offset=offset)
            assert wait_for(
                lambda: consumer_stats().committed_offset == offset,
                timeout_seconds=60,
                step_seconds=0.5,
            ), f"Expected committed offset {offset}: {consumer_stats()}"

        if committed_offset:
            self.write_stream(["already-committed"], endpoint=endpoint)
            commit_offset(committed_offset)

        kikimr.ydb_client.query(f'''
            CREATE STREAMING QUERY `{query_name}` AS DO BEGIN
                INSERT INTO {out} SELECT Data FROM {inp} WITH (CONSUMER = "{self.consumer_name}");
            END DO;
        ''')
        try:
            wait_consumer_session(True)
            if checkpoint_has_data:
                self.write_stream(["before-checkpoint"], endpoint=endpoint)
                assert self.read_stream(1, endpoint=endpoint) == ["before-checkpoint"]

            # Complete checkpoints after the read session starts, including when it has delivered no data.
            self.wait_completed_checkpoints(kikimr, query_name)
            kikimr.ydb_client.query(f"ALTER STREAMING QUERY `{query_name}` SET (RUN = FALSE);")
            wait_consumer_session(False)

            saved_offset = committed_offset + int(checkpoint_has_data)
            data = ["committed-while-stopped", "uncommitted-while-stopped"]
            self.write_stream(data, endpoint=endpoint)
            commit_offset(saved_offset + 1)

            kikimr.ydb_client.query(f"ALTER STREAMING QUERY `{query_name}` SET (RUN = TRUE);")
            if checkpoint_has_data:
                # An offset saved after delivering data must still take precedence over an external commit.
                expected_issue = (
                    f"trying to read from position that is less than committed: "
                    f"read {saved_offset} committed {saved_offset + 1}"
                )

                def query_issues():
                    result_sets = kikimr.ydb_client.query(f'''
                        SELECT Issues FROM `.sys/streaming_queries` WHERE Path = "{query_path}";
                    ''')
                    return result_sets[0].rows[0]["Issues"]

                assert wait_for(
                    lambda: expected_issue in query_issues(), timeout_seconds=60, step_seconds=0.5
                ), query_issues()
                kikimr.ydb_client.query(f"ALTER STREAMING QUERY `{query_name}` SET (RUN = FALSE);")
                wait_consumer_session(False)
                commit_offset(saved_offset)
                kikimr.ydb_client.query(f"ALTER STREAMING QUERY `{query_name}` SET (RUN = TRUE);")
                expected_data = data
            else:
                # An empty checkpoint must use the current consumer offset and the original starting timestamp.
                expected_data = data[1:]

            wait_consumer_session(True)
            assert self.read_stream(len(expected_data), endpoint=endpoint) == expected_data
            self.wait_completed_checkpoints(kikimr, query_name)
            assert wait_for(
                lambda: consumer_stats().committed_offset == saved_offset + len(data),
                timeout_seconds=60,
                step_seconds=0.5,
            ), consumer_stats()
            kikimr.ydb_client.query(f"ALTER STREAMING QUERY `{query_name}` SET (RUN = FALSE);")
            wait_consumer_session(False)
            output = topic_client.describe_topic(self.output_topic, include_stats=True)
            assert output.partitions[0].partition_stats.partition_end == int(checkpoint_has_data) + len(expected_data)
        finally:
            kikimr.ydb_client.query(f"DROP STREAMING QUERY `{query_name}`;")

    @pytest.mark.parametrize("local_topics", [True, False], ids=["local", "external"])
    def test_read_topic_snapshot_at_consumer_end(
        self: StreamingTestBase,
        kikimr: Kikimr,
        entity_name: Callable[[str], str],
        local_topics: bool,
    ) -> None:
        inp, endpoint = self.get_input_name(kikimr, "snapshot_at_consumer_end", local_topics, entity_name)
        create_read_rule(self.input_topic, self.consumer_name, default_endpoint=endpoint)
        self.write_stream(["already-committed"], endpoint=endpoint)
        topic_client = self.get_ydb_client(kikimr, local_topics).driver.topic_client
        topic_client.commit_offset(self.input_topic, self.consumer_name, partition_id=0, offset=1)

        result_sets = kikimr.ydb_client.query(
            f'''
            SELECT Data FROM {inp} WITH (CONSUMER = "{self.consumer_name}", STREAMING = "FALSE");
        ''',
            timeout=60,
        )
        assert len(result_sets) == 1
        assert not result_sets[0].rows

    @pytest.mark.parametrize("local_topics", [True, False])
    def test_read_topic_shared_reading_insert_to_topic(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        inp, out, endpoint = self.get_io_names(
            kikimr,
            f"shared_reading_insert_to_topic{local_topics!s:.1}",
            local_topics,
            entity_name,
            partitions_count=10,
            shared=True,
        )

        sql = R'''
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                $in = SELECT time FROM {inp}
                WITH (
                    FORMAT="json_each_row",
                    SCHEMA=(time String NOT NULL))
                WHERE time like "%lunch%";
                INSERT INTO {out} SELECT time FROM $in;
            END DO;'''

        query_name1 = f"test_read_topic_shared_reading_insert_to_topic1_{local_topics!s:.1}"
        query_name2 = f"test_read_topic_shared_reading_insert_to_topic2_{local_topics!s:.1}"
        kikimr.ydb_client.query(sql.format(query_name=query_name1, inp=inp, out=out))
        kikimr.ydb_client.query(sql.format(query_name=query_name2, inp=inp, out=out))

        self.wait_completed_checkpoints(kikimr, query_name1)

        # Check that streaming.query.tasks.count metric exists for both queries
        self.wait_streaming_query_metric(kikimr, query_name1, "streaming.query.tasks.count", expected_value=1)
        self.wait_streaming_query_metric(kikimr, query_name2, "streaming.query.tasks.count", expected_value=1)

        data = ['{"time": "lunch time"}']
        expected_data = ['lunch time', 'lunch time']
        self.write_stream(data, endpoint=endpoint)
        assert self.read_stream(len(expected_data), topic_path=self.output_topic, endpoint=endpoint) == expected_data
        self.wait_completed_checkpoints(kikimr, query_name1)

        sql = R'''ALTER STREAMING QUERY `{query_name}` SET (RUN = FALSE);'''
        kikimr.ydb_client.query(sql.format(query_name=query_name1))
        kikimr.ydb_client.query(sql.format(query_name=query_name2))

        time.sleep(1)

        data = ['{"time": "next lunch time"}']
        expected_data = ['next lunch time', 'next lunch time']
        self.write_stream(data, endpoint=endpoint)

        sql = R'''ALTER STREAMING QUERY `{query_name}` SET (RUN = TRUE);'''
        kikimr.ydb_client.query(sql.format(query_name=query_name1))
        kikimr.ydb_client.query(sql.format(query_name=query_name2))
        assert self.read_stream(len(expected_data), topic_path=self.output_topic, endpoint=endpoint) == expected_data

        sql = R'''DROP STREAMING QUERY `{query_name}`;'''
        kikimr.ydb_client.query(sql.format(query_name=query_name1))
        kikimr.ydb_client.query(sql.format(query_name=query_name2))

    @pytest.mark.parametrize("local_topics", [True, False])
    def test_read_topic_shared_reading_restart_nodes(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        inp, out, endpoint = self.get_io_names(
            kikimr,
            f"reading_restart_nodes_{local_topics!s:.1}",
            local_topics,
            entity_name,
            partitions_count=1,
            shared=True,
        )

        sql = R'''
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                $in = SELECT value FROM {inp}
                WITH (
                    FORMAT="json_each_row",
                    SCHEMA=(value String NOT NULL))
                WHERE value like "%value%";
                INSERT INTO {out} SELECT value FROM $in;
            END DO;'''

        query_name = f"test_read_topic_shared_reading_restart_nodes_{local_topics!s:.1}"
        kikimr.ydb_client.query(sql.format(query_name=query_name, inp=inp, out=out))
        self.wait_completed_checkpoints(kikimr, query_name)

        self.write_stream(['{"value": "value1"}'], endpoint=endpoint)
        expected_data = ['value1']
        assert self.read_stream(len(expected_data), topic_path=self.output_topic, endpoint=endpoint) == expected_data
        self.wait_completed_checkpoints(kikimr, query_name)

        self.restart_streaming_node(kikimr)
        self.write_stream(['{"value": "value2"}'], endpoint=endpoint)
        expected_data = ['value2']
        self.wait_completed_checkpoints(kikimr, query_name)
        assert self.read_stream(len(expected_data), topic_path=self.output_topic, endpoint=endpoint) == expected_data
        self.wait_completed_checkpoints(kikimr, query_name)

        self.restart_streaming_node(kikimr)
        self.write_stream(['{"value": "value3"}'], endpoint=endpoint)
        expected_data = ['value3']
        self.wait_completed_checkpoints(kikimr, query_name)
        assert self.read_stream(len(expected_data), topic_path=self.output_topic, endpoint=endpoint) == expected_data
        self.wait_completed_checkpoints(kikimr, query_name)
        kikimr.ydb_client.query(f"""
            DROP STREAMING QUERY `{query_name}`;
        """)

    # SchemeShard counters cover the database, so each case needs a fresh cluster.
    @pytest.mark.parametrize(
        "local_topics,kikimr",
        [(True, {}), (False, {})],
        indirect=["kikimr"],
        scope="function",
        ids=["True", "False"],
    )
    def test_read_topic_restore_state(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        inp, out, endpoint = self.get_io_names(
            kikimr,
            f"test_read_topic_restore_state_{local_topics!s:.1}",
            local_topics,
            entity_name,
            partitions_count=1,
            shared=True,
        )

        sql = R'''
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                pragma FeatureR010="prototype";
                PRAGMA DisableAnsiInForEmptyOrNullableItemsCollections;

                $in = SELECT * FROM {inp}
                    WITH (
                        FORMAT="json_each_row",
                        SCHEMA=(dt UINT64, str STRING));
                $mr = SELECT * FROM $in
                    MATCH_RECOGNIZE(
                        MEASURES
                        LAST(A.dt) as a_time,
                        LAST(B.dt) as b_time,
                        LAST(C.dt) as c_time
                        ONE ROW PER MATCH
                        AFTER MATCH SKIP TO NEXT ROW
                        PATTERN ( ( A | B ) ( B | C ) )
                        DEFINE
                            A as A.str='A',
                            B as B.str='B',
                            C as C.str='C');
                INSERT INTO {out}
                    SELECT ToBytes(Unwrap(Json::SerializeJson(Yson::From(TableRow())))) FROM $mr;
            END DO;'''

        query_name = f"test_read_topic_restore_state_{local_topics!s:.1}"
        kikimr.ydb_client.query(sql.format(query_name=query_name, inp=inp, out=out))
        self.wait_completed_checkpoints(kikimr, query_name)

        self.wait_schemeshard_counter(kikimr, "SUM(SchemeShard/StreamingQueryCount)", 1)
        self.wait_schemeshard_counter(kikimr, "SUM(SchemeShard/RunningStreamingQueryCount)", 1)

        data = ['{"dt": 1696849942000001, "str": "A" }', '{"dt": 1696849942500001, "str": "B" }']
        self.write_stream(data, endpoint=endpoint)
        expected_data = ['{"a_time":1696849942000001,"b_time":1696849942500001,"c_time":null}']
        assert self.read_stream(len(expected_data), topic_path=self.output_topic, endpoint=endpoint) == expected_data
        self.wait_completed_checkpoints(kikimr, query_name)

        restart_node_id = None
        for node_id in kikimr.cluster.slots:
            count = self.get_actor_count(kikimr, node_id, "DQ_PQ_READ_ACTOR")
            if count:
                restart_node_id = node_id

        logger.debug(f"Restart node {restart_node_id}")
        node = kikimr.cluster.slots[restart_node_id]
        node.stop()
        node.start()

        data = ['{"dt": 1696849943000001, "str": "C" }']
        self.write_stream(data, endpoint=endpoint)
        self.wait_completed_checkpoints(kikimr, query_name)

        expected_data = ['{"a_time":null,"b_time":1696849942500001,"c_time":1696849943000001}']
        assert self.read_stream(len(expected_data), topic_path=self.output_topic, endpoint=endpoint) == expected_data

        self.wait_schemeshard_counter(kikimr, "SUM(SchemeShard/StreamingQueryCount)", 1)
        self.wait_schemeshard_counter(kikimr, "SUM(SchemeShard/RunningStreamingQueryCount)", 1)

        kikimr.ydb_client.query(f"DROP STREAMING QUERY `{query_name}`;")
        self.wait_schemeshard_counter(kikimr, "SUM(SchemeShard/StreamingQueryCount)", 0)
        self.wait_schemeshard_counter(kikimr, "SUM(SchemeShard/RunningStreamingQueryCount)", 0)

    @pytest.mark.parametrize("local_topics", [True, False])
    def test_json_errors(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        inp, out, endpoint = self.get_io_names(
            kikimr, f"test_json_errors_{local_topics!s:.1}", local_topics, entity_name, partitions_count=10, shared=True
        )

        name = f"test_json_errors_{local_topics!s:.1}"
        sql = R'''
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                $in = SELECT data FROM {inp}
                WITH (
                    FORMAT="json_each_row",
                    `skip.json.errors` = "true",
                    SCHEMA=(time UINT32 NOT NULL, data String NOT NULL));
                INSERT INTO {out} SELECT data FROM $in;
            END DO;'''

        kikimr.ydb_client.query(sql.format(query_name=name, inp=inp, out=out))
        self.wait_completed_checkpoints(kikimr, name)

        data = ['{"time": 101, "data": "hello1"}', '{"time": 102, "data": 7777}', '{"time": 103, "data": "hello2"}']
        self.write_stream(data, partition_key="key", endpoint=endpoint)

        expected = ['hello1', 'hello2']
        assert self.read_stream(len(expected), topic_path=self.output_topic, endpoint=endpoint) == expected

    @pytest.mark.parametrize("local_topics", [False])
    def test_shared_reading_group(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        inp, out, endpoint = self.get_io_names(
            kikimr,
            f"test_reading_group_{local_topics!s:.1}",
            local_topics,
            entity_name,
            partitions_count=10,
            shared=True,
        )

        source_name2 = entity_name("shared_group_two")
        name = f"test_reading_group_{local_topics!s:.1}"
        kikimr.ydb_client.query(f'''
            CREATE EXTERNAL DATA SOURCE `{source_name2}` WITH (
                SOURCE_TYPE = 'Ydb',
                LOCATION = '{endpoint.endpoint}',
                DATABASE_NAME = '{endpoint.database}',
                SHARED_READING = 'TRUE',
                SHARED_READING_GROUP = "MyGroup2",
                AUTH_METHOD = 'NONE'
            );
        ''')

        sql = R'''
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                $in = SELECT {data_expr} AS data FROM {inp}
                WITH (
                    FORMAT="json_each_row",
                    `skip.json.errors` = "true",
                    SCHEMA=(time UINT32 NOT NULL, data {data_type} NOT NULL));
                INSERT INTO {out} SELECT data FROM $in;
            END DO;'''

        path = f"{kikimr.get_database_name()}/{name}"
        kikimr.ydb_client.query(sql.format(query_name=name, inp=inp, out=out, data_type="String", data_expr="data"))
        self.wait_completed_checkpoints(kikimr, name)
        name_int = name + '_int'
        path_int = f"{kikimr.get_database_name()}/{name_int}"
        kikimr.ydb_client.query(
            sql.format(
                query_name=name_int,
                inp=f'`{source_name2}`.{self.input_topic}',
                out=out,
                data_type="Int64",
                data_expr='"from_integer_" || CAST(data AS String)',
            )
        )
        self.wait_completed_checkpoints(kikimr, name_int)

        result_sets = kikimr.ydb_client.query(f"""SELECT Ast FROM `.sys/streaming_queries` WHERE Path = "{path}";""")
        assert len(result_sets) == 1
        assert len(result_sets[0].rows) == 1
        ast = result_sets[0].rows[0]['Ast']
        logger.debug(ast)
        assert "MyGroup2" not in ast

        result_sets = kikimr.ydb_client.query(
            f"""SELECT Ast FROM `.sys/streaming_queries` WHERE Path = "{path_int}";"""
        )
        assert len(result_sets) == 1
        assert len(result_sets[0].rows) == 1
        ast = result_sets[0].rows[0]['Ast']
        logger.debug(ast)
        assert "MyGroup2" in ast

        data = [
            '{"time": 101, "data": "hello1"}',
            '{"time": 102, "data": 7777}',
            '{"time": 103, "data": "hello2"}',
            '{"time": 104, "data": 1111}',
        ]
        self.write_stream(data, partition_key="key", endpoint=endpoint)

        expected = ['hello1', 'from_integer_7777', 'hello2', 'from_integer_1111']
        assert sorted(self.read_stream(len(expected), topic_path=self.output_topic, endpoint=endpoint)) == sorted(
            expected
        )

        kikimr.ydb_client.query(f"DROP STREAMING QUERY `{name}`")
        kikimr.ydb_client.query(f"DROP STREAMING QUERY `{name_int}`")

    @pytest.mark.parametrize("local_topics", [True, False])
    def test_restart_query_by_rescaling(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        inp, out, endpoint = self.get_io_names(
            kikimr,
            f"test_restart_query_by_rescaling{local_topics!s:.1}",
            local_topics,
            entity_name,
            partitions_count=10,
            shared=True,
        )

        name = f"test_restart_query_by_rescaling_{local_topics!s:.1}"
        sql = R'''
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                PRAGMA ydb.OverridePlanner = @@ [
                    {{ "tx": 0, "stage": 0, "tasks": 2 }}
                ] @@;
                $in = SELECT time FROM {inp}
                WITH (
                    FORMAT="json_each_row",
                    SCHEMA=(time String NOT NULL))
                WHERE time like "%time%";
                INSERT INTO {out} SELECT time FROM $in;
            END DO;'''

        kikimr.ydb_client.query(sql.format(query_name=name, inp=inp, out=out))
        self.wait_completed_checkpoints(kikimr, name)

        message_count = 20
        for i in range(message_count):
            self.write_stream(
                ['{"time": "time to do it"}'],
                topic_path=None,
                partition_key=(''.join(random.choices(string.digits, k=8))),
                endpoint=endpoint,
            )
        assert self.read_stream(message_count, topic_path=self.output_topic, endpoint=endpoint) == [
            "time to do it" for i in range(message_count)
        ]
        self.wait_completed_checkpoints(kikimr, name)

        logger.debug(f"stopping query {name}")
        kikimr.ydb_client.query(f"ALTER STREAMING QUERY `{name}` SET (RUN = FALSE);")

        sql = R'''ALTER STREAMING QUERY `{query_name}` SET (
            RUN = TRUE,
            FORCE = TRUE
            ) AS
            DO BEGIN
                PRAGMA ydb.OverridePlanner = @@ [
                    {{ "tx": 0, "stage": 0, "tasks": 3 }}
                ] @@;
                $in = SELECT time FROM {inp}
                WITH (
                    FORMAT="json_each_row",
                    SCHEMA=(time String NOT NULL))
                WHERE time like "%lunch%";
                INSERT INTO {out} SELECT time FROM $in;
            END DO;'''

        kikimr.ydb_client.query(sql.format(query_name=name, inp=inp, out=out))

        message = '{"time": "time to lunch"}'
        for i in range(message_count):
            self.write_stream(
                [message],
                topic_path=None,
                partition_key=(''.join(random.choices(string.digits, k=8))),
                endpoint=endpoint,
            )
        assert self.read_stream(message_count, topic_path=self.output_topic, endpoint=endpoint) == [
            "time to lunch" for i in range(message_count)
        ]

        kikimr.ydb_client.query(f"ALTER STREAMING QUERY `{name}` SET (RUN = FALSE);")
        kikimr.ydb_client.query(f"""
            DROP STREAMING QUERY `{name}`;
        """)

    @pytest.mark.parametrize(
        "use_partition_balancing", [True, False], ids=["partition_balancing", "no_partition_balancing"]
    )
    @pytest.mark.parametrize("local_topics", [True, False])
    def test_pragma(
        self: StreamingTestBase,
        kikimr: Kikimr,
        entity_name: Callable[[str], str],
        local_topics: bool,
        use_partition_balancing,
    ) -> None:
        inp, out, endpoint = self.get_io_names(
            kikimr,
            f"test_pragma_{local_topics!s:.1}{use_partition_balancing!s:.1}",
            local_topics,
            entity_name,
            partitions_count=10,
        )

        create_read_rule(self.input_topic, self.consumer_name, default_endpoint=endpoint)

        query_name = f"test_pragma1_{local_topics!s:.1}{use_partition_balancing!s:.1}"
        pragma_balancing = 'PRAGMA pq.MaxPartitionReadSkew = "10s";\n' if use_partition_balancing else ""
        sql = (
            R'''
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                '''
            + pragma_balancing
            + R'''PRAGMA ydb.DisableCheckpoints="true";
                PRAGMA ydb.MaxTasksPerStage = "1";
                $in = SELECT time FROM {inp}
                WITH (
                    CONSUMER="{consumer_name}",
                    FORMAT="json_each_row",
                    SCHEMA=(time String NOT NULL));
                INSERT INTO {out} SELECT time FROM $in;
            END DO;'''
        )

        kikimr.ydb_client.query(sql.format(query_name=query_name, consumer_name=self.consumer_name, inp=inp, out=out))
        self.write_stream(['{"time": "lunch time"}'], endpoint=endpoint)
        assert self.read_stream(1, topic_path=self.output_topic, endpoint=endpoint) == ['lunch time']

        kikimr.ydb_client.query(f"DROP STREAMING QUERY `{query_name}`")

    @pytest.mark.parametrize(
        "use_partition_balancing", [True, False], ids=["partition_balancing", "no_partition_balancing"]
    )
    @pytest.mark.parametrize("local_topics", [True, False])
    def test_types(
        self: StreamingTestBase,
        kikimr: Kikimr,
        entity_name: Callable[[str], str],
        local_topics: bool,
        use_partition_balancing,
    ) -> None:
        inp, out, endpoint = self.get_io_names(kikimr, "test_types", local_topics, entity_name, partitions_count=1)

        query_name = f"test_types1_{local_topics!s:.1}{use_partition_balancing!s:.1}"

        def test_type(self, kikimr, type, input, expected_output, use_partition_balancing=False):
            pragma = 'PRAGMA pq.MaxPartitionReadSkew = "10s";\n' if use_partition_balancing else ""
            sql = (
                R'''
                CREATE STREAMING QUERY `{query_name}` AS
                DO BEGIN
                    '''
                + pragma
                + R'''$in = SELECT field_name FROM {inp}
                    WITH (
                        FORMAT="json_each_row",
                        SCHEMA=(field_name {type_name} NOT NULL));
                    INSERT INTO {out} SELECT CAST(field_name as String) FROM $in;
                END DO;'''
            )

            kikimr.ydb_client.query(sql.format(query_name=query_name, inp=inp, type_name=type, out=out))
            self.write_stream([f"{{\"field_name\": {input}}}"], endpoint=endpoint)
            assert self.read_stream(1, topic_path=self.output_topic, endpoint=endpoint) == [expected_output]
            kikimr.ydb_client.query(f"DROP STREAMING QUERY `{query_name}`")

        test_type(
            self,
            kikimr,
            type="String",
            input='"lunch time"',
            expected_output='lunch time',
            use_partition_balancing=use_partition_balancing,
        )
        test_type(
            self,
            kikimr,
            type="Utf8",
            input='"Relativitätstheorie"',
            expected_output='Relativitätstheorie',
            use_partition_balancing=use_partition_balancing,
        )
        test_type(
            self, kikimr, type="Int8", input='42', expected_output='42', use_partition_balancing=use_partition_balancing
        )
        test_type(
            self,
            kikimr,
            type="Uint64",
            input='777',
            expected_output='777',
            use_partition_balancing=use_partition_balancing,
        )
        test_type(
            self,
            kikimr,
            type="Float",
            input='1024.1024',
            expected_output='1024.1024',
            use_partition_balancing=use_partition_balancing,
        )
        test_type(
            self,
            kikimr,
            type="Double",
            input='-777.777',
            expected_output='-777.777',
            use_partition_balancing=use_partition_balancing,
        )
        test_type(
            self,
            kikimr,
            type="Bool",
            input='true',
            expected_output='true',
            use_partition_balancing=use_partition_balancing,
        )
        test_type(
            self,
            kikimr,
            type="Uuid",
            input='"3d6c7233-d082-4b25-83e2-10d271bbc911"',
            expected_output='3d6c7233-d082-4b25-83e2-10d271bbc911',
            use_partition_balancing=use_partition_balancing,
        )
        # Unsupported
        # test_type(self, kikimr, type="Timestamp", input='"2025-08-25 10:49:00"', expected_output='2025-08-25T10:49:00Z')
        # test_type(self, kikimr, type="Json", input='{"name": "value"}', expected_output='{"name": "value"}')
        # test_type(self, kikimr, type="JsonDocument", input='{"name": "value"}', expected_output='lunch time')

    @pytest.mark.parametrize(
        "use_partition_balancing", [True, False], ids=["partition_balancing", "no_partition_balancing"]
    )
    @pytest.mark.parametrize("local_topics", [True, False])
    def test_raw_format(
        self: StreamingTestBase,
        kikimr: Kikimr,
        entity_name: Callable[[str], str],
        local_topics: bool,
        use_partition_balancing,
    ) -> None:
        inp, out, endpoint = self.get_io_names(
            kikimr, "test_raw_format", local_topics, entity_name, partitions_count=10
        )

        pragma = 'PRAGMA pq.MaxPartitionReadSkew = "10s";\n' if use_partition_balancing else ""

        query_name = f"test_raw_format_string_{local_topics!s:.1}{use_partition_balancing!s:.1}"
        sql = (
            R'''
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                '''
            + pragma
            + R'''$input = SELECT CAST(data AS Json) AS json FROM {inp}
                WITH (
                    FORMAT="raw",
                    SCHEMA=(data String));
                $parsed = SELECT JSON_VALUE(json, "$.time") as k, JSON_VALUE(json, "$.value") as v FROM $input;
                INSERT INTO {out} SELECT ToBytes(Unwrap(Json::SerializeJson(Yson::From(TableRow())))) FROM $parsed;
            END DO;'''
        )
        kikimr.ydb_client.query(sql.format(query_name=query_name, inp=inp, out=out))
        self.wait_completed_checkpoints(kikimr, query_name)

        data = ['{"time": "2020-01-01T13:00:00.000000Z", "value": "lunch time"}']
        expected_data = ['{"k":"2020-01-01T13:00:00.000000Z","v":"lunch time"}']
        self.write_stream(data, endpoint=endpoint)

        assert self.read_stream(len(expected_data), topic_path=self.output_topic, endpoint=endpoint) == expected_data
        kikimr.ydb_client.query(f"DROP STREAMING QUERY `{query_name}`")

        query_name = f"test_raw_format_default_{local_topics!s:.1}{use_partition_balancing!s:.1}"
        sql = (
            R'''
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                '''
            + pragma
            + R'''$input = SELECT CAST(Data AS Json) AS json FROM {inp};
                $parsed = SELECT JSON_VALUE(json, "$.time") as k, JSON_VALUE(json, "$.value") as v FROM $input;
                INSERT INTO {out} SELECT ToBytes(Unwrap(Json::SerializeJson(Yson::From(TableRow())))) FROM $parsed;
            END DO;'''
        )
        kikimr.ydb_client.query(sql.format(query_name=query_name, inp=inp, out=out))
        self.wait_completed_checkpoints(kikimr, query_name)

        data = ['{"time": "2020-01-01T13:00:00.000000Z", "value": "lunch time"}']
        expected_data = ['{"k":"2020-01-01T13:00:00.000000Z","v":"lunch time"}']
        self.write_stream(data, endpoint=endpoint)

        assert self.read_stream(len(expected_data), topic_path=self.output_topic, endpoint=endpoint) == expected_data
        kikimr.ydb_client.query(f"DROP STREAMING QUERY `{query_name}`")

        query_name = f"test_raw_format_json_{local_topics!s:.1}{use_partition_balancing!s:.1}"
        sql = (
            R'''
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                '''
            + pragma
            + R'''$input = SELECT data AS json FROM {inp}
                WITH (
                    FORMAT="raw",
                    SCHEMA=(data Json));
                $parsed = SELECT JSON_VALUE(json, "$.time") as k, JSON_VALUE(json, "$.value") as v FROM $input;
                INSERT INTO {out} SELECT ToBytes(Unwrap(Json::SerializeJson(Yson::From(TableRow())))) FROM $parsed;
            END DO;'''
        )
        kikimr.ydb_client.query(sql.format(query_name=query_name, inp=inp, out=out))
        self.wait_completed_checkpoints(kikimr, query_name)

        data = ['{"time": "2020-01-01T13:00:00.000000Z", "value": "lunch time"}']
        expected_data = ['{"k":"2020-01-01T13:00:00.000000Z","v":"lunch time"}']
        self.write_stream(data, endpoint=endpoint)

        assert self.read_stream(len(expected_data), topic_path=self.output_topic, endpoint=endpoint) == expected_data

        kikimr.ydb_client.query(f"DROP STREAMING QUERY `{query_name}`")

    @pytest.mark.parametrize("kikimr", [{"checkpointing_period_ms": "30000"}], indirect=["kikimr"])
    @pytest.mark.parametrize("local_topics", [True, False])
    def test_deduplication(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:

        sql = R'''
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                PRAGMA pq.EnableDeduplication = "{enable}";
                INSERT INTO {out} SELECT Data FROM {inp};
            END DO;'''

        # Disable deduplication

        inp, out, endpoint = self.get_io_names(
            kikimr, "test_deduplication_disabled", local_topics, entity_name, partitions_count=10
        )
        name = f"test_deduplication_{local_topics!s:.1}"
        kikimr.ydb_client.query(sql.format(query_name=name, inp=inp, out=out, enable="FALSE"))
        self.wait_completed_checkpoints(kikimr, name, checkpoints_count=1)

        data1 = 'value1'
        count1 = 1
        self.write_stream(
            [data1],
            topic_path=None,
            partition_key=''.join(random.choices(string.ascii_uppercase, k=8)),
            endpoint=endpoint,
        )
        assert self.read_stream(count1, topic_path=self.output_topic, endpoint=endpoint) == [
            data1 for i in range(count1)
        ]

        kikimr.ydb_client.query(f"ALTER STREAMING QUERY `{name}` SET (RUN = FALSE);")

        data2 = 'value2'
        count2 = 10
        for i in range(count2):
            self.write_stream(
                [data2],
                topic_path=None,
                partition_key=''.join(random.choices(string.ascii_uppercase, k=8)),
                endpoint=endpoint,
            )

        kikimr.ydb_client.query(f"ALTER STREAMING QUERY `{name}` SET (RUN = TRUE);")

        readed_data = self.read_stream(count1 + count2, topic_path=self.output_topic, endpoint=endpoint)
        expected = [data2 for i in range(count2)] + [data1 for i in range(count1)]
        assert sorted(readed_data) == sorted(expected)

        kikimr.ydb_client.query(f"DROP STREAMING QUERY `{name}`;")

        # Enable deduplication

        inp, out, endpoint = self.get_io_names(
            kikimr, "test_deduplication_enabled", local_topics, entity_name, partitions_count=10
        )
        kikimr.ydb_client.query(sql.format(query_name=name, inp=inp, out=out, enable="TRUE"))
        self.wait_completed_checkpoints(kikimr, name, checkpoints_count=1)

        self.write_stream(
            [data1],
            topic_path=None,
            partition_key=''.join(random.choices(string.ascii_uppercase, k=8)),
            endpoint=endpoint,
        )
        assert self.read_stream(count1, topic_path=self.output_topic, endpoint=endpoint) == [
            data1 for i in range(count1)
        ]

        kikimr.ydb_client.query(f"ALTER STREAMING QUERY `{name}` SET (RUN = FALSE);")

        for i in range(count2):
            self.write_stream(
                [data2],
                topic_path=None,
                partition_key=''.join(random.choices(string.ascii_uppercase, k=8)),
                endpoint=endpoint,
            )
        kikimr.ydb_client.query(f"ALTER STREAMING QUERY `{name}` SET (RUN = TRUE);")

        readed_data = self.read_stream(20, topic_path=self.output_topic, endpoint=endpoint)
        assert len(readed_data) == 10

        kikimr.ydb_client.query(f"DROP STREAMING QUERY `{name}`;")

    @pytest.mark.parametrize(
        "kikimr",
        [
            {"enable_shared_reading_in_streaming_queries": False},
            {"enable_shared_reading_in_streaming_queries": True},
        ],
        indirect=["kikimr"],
    )
    def test_check_shared_reading_disabled(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], request
    ) -> None:
        cfg = request.node.callspec.params["kikimr"]
        enable_shared_reading_in_streaming_queries = cfg["enable_shared_reading_in_streaming_queries"]
        source_name = entity_name("MyEDS")

        if enable_shared_reading_in_streaming_queries:
            self.create_source(kikimr, source_name, shared=True)
            kikimr.ydb_client.query(f"DROP EXTERNAL DATA SOURCE `{source_name}`;")
        else:
            with pytest.raises(
                ydb.issues.GenericError,
                match=r"SHARED_READING in External data source is not supported",
            ):
                self.create_source(kikimr, source_name, shared=True)

    @pytest.mark.parametrize(
        "kikimr",
        [
            {
                "enable_streaming_queries": False,
                "enable_external_data_sources": False,
                "enable_shared_reading_in_streaming_queries": False,
            }
        ],
        indirect=["kikimr"],
    )
    def test_table_mode(self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str]) -> None:
        input_name, endpoint = self.get_input_name(kikimr, "test_table_mode", True, entity_name)

        message = b'{"time": "lunch time"}'
        self.write_stream([message], endpoint=endpoint)

        sql = f"SELECT * FROM {input_name}"

        result_sets = kikimr.ydb_client.query(sql)
        assert result_sets[0].rows[0]['Data'] == message

    @link_test_case("#46136")
    @link_test_case("#46137")
    @link_test_case("#48466")
    @pytest.mark.parametrize("local_topics", [True, False])
    @pytest.mark.parametrize("additional_operator", ["hop", "mr", "join"])
    def test_precompute_and_other_ops(
        self: StreamingTestBase,
        kikimr: Kikimr,
        entity_name: Callable[[str], str],
        local_topics: bool,
        additional_operator: str,
    ) -> None:
        inp, out, endpoint = self.get_io_names(
            kikimr,
            f"test_precompute_and_other_ops_{local_topics!s:.1}_{additional_operator}",
            local_topics,
            entity_name,
        )

        precompute_row_table = (
            f"test_precompute_and_other_ops_precompute_row_table_{local_topics!s:.1}_{additional_operator}"
        )
        precompute_column_table = (
            f"test_precompute_and_other_ops_precompute_column_table_{local_topics!s:.1}_{additional_operator}"
        )
        output_table = f"test_precompute_and_other_ops_output_table_{local_topics!s:.1}_{additional_operator}"
        kikimr.ydb_client.query(f"""
            CREATE TABLE `{precompute_row_table}` (
                Key Int32 NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Key)
            );
            CREATE TABLE `{precompute_column_table}` (
                Key Int32 NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Key)
            ) WITH (
                STORE = COLUMN
            );
            CREATE TABLE `{output_table}` (
                Key Int32 NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Key, Value)
            );
        """)
        kikimr.ydb_client.query(f"""
            UPSERT INTO `{precompute_row_table}`
                (Key, Value)
            VALUES
                (1, "value-p-row");
            UPSERT INTO `{precompute_column_table}`
                (Key, Value)
            VALUES
                (1, "value-p-column");
        """)

        if additional_operator == "hop":
            process = """
                SELECT
                    Key,
                    SOME(Value) AS Value
                FROM $in
                GROUP BY
                    Key,
                    HOP(Ts, "PT10S", "PT10S", "PT10S")
            """

            expected_data1 = []
            expected_data2 = ["in1-value-p-row-value-p-column:1", "in1-value-p-row-value-p-column:2"]
        elif additional_operator == "mr":
            process = """
                SELECT * FROM $in MATCH_RECOGNIZE(
                    MEASURES
                        LAST(A.Key) as MatchKey
                    ALL ROWS PER MATCH
                    AFTER MATCH SKIP TO NEXT ROW
                    PATTERN ( A B )
                    DEFINE
                        A as A.Key = 1,
                        B as B.Key = 2
                );
            """

            expected_data1 = []
            expected_data2 = [
                "in1-value-p-row-value-p-column:1",
                "in1-value-p-row-value-p-column:2",
                "in2-value-p-row-value-p-column:1",
                "in2-value-p-row-value-p-column:2",
            ]
        elif additional_operator == "join":
            join_table = f"test_precompute_and_other_ops_join_table_{local_topics!s:.1}"
            kikimr.ydb_client.query(f"""
                CREATE TABLE `{join_table}` (
                    Key Int32 NOT NULL,
                    Value String NOT NULL,
                    PRIMARY KEY (Key)
                );
            """)
            kikimr.ydb_client.query(f"""
                UPSERT INTO `{join_table}`
                    (Key, Value)
                VALUES
                    (1, "value-j1"),
                    (2, "value-j2");
            """)

            process = f"""
                SELECT
                    i.Key AS Key,
                    i.Value || "-" || j.Value AS Value
                FROM $in AS i
                LEFT JOIN `{join_table}` AS j ON i.Key = j.Key
            """

            expected_data1 = ["in1-value-p-row-value-j1-value-p-column:1", "in1-value-p-row-value-j2-value-p-column:2"]
            expected_data2 = ["in2-value-p-row-value-j1-value-p-column:1", "in2-value-p-row-value-j2-value-p-column:2"]

        query_name = f"test_precompute_and_other_ops_query_{local_topics!s:.1}_{additional_operator}"
        kikimr.ydb_client.query(f"""
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                PRAGMA FeatureR010 = "prototype";

                $p_key = SELECT Key FROM `{precompute_row_table}`;
                $p_row = SELECT Value FROM `{precompute_row_table}`;
                $p_column = SELECT Value FROM `{precompute_column_table}`;

                $in = SELECT
                    Key,
                    Unwrap(Value || "-" || $p_row) AS Value,
                    Unwrap(CAST(Ts AS Timestamp)) AS Ts
                FROM {inp} WITH (
                    FORMAT = json_each_row,
                    SCHEMA = (
                        Key Int32 NOT NULL,
                        Value String NOT NULL,
                        Ts String NOT NULL
                    )
                )
                WHERE Key % $p_key == 0;

                $processed = {process};

                INSERT INTO {out}
                SELECT
                    Unwrap(Value || "-" || $p_column || ":" || CAST(Key AS String)) AS Value
                FROM $processed;

                UPSERT INTO `{output_table}` SELECT
                    Unwrap(Key) AS Key,
                    Unwrap(Value) AS Value
                FROM $processed;
            END DO;
        """)

        self.wait_completed_checkpoints(kikimr, query_name)

        def validate_table(expected, allow_extra_rows=False):
            result_sets = kikimr.ydb_client.query(f"""
                SELECT * FROM `{output_table}`
                ORDER BY Value || ":" || CAST(Key AS String);
            """)
            rows = result_sets[0].rows
            if not allow_extra_rows:
                assert len(rows) == len(expected)
                for row, expected_value in zip(rows, sorted(expected)):
                    value, key = expected_value.split(":")
                    assert value.startswith(row["Value"].decode("utf-8")), row["Value"].decode("utf-8") + " vs " + value
                    assert row["Key"] == int(key)
            else:
                for expected_value in sorted(expected):
                    value, key = expected_value.split(":")
                    assert any(
                        value.startswith(row["Value"].decode("utf-8")) and row["Key"] == int(key) for row in rows
                    ), f"expected {expected_value} in {rows}"

            result_sets = kikimr.ydb_client.query(f"""
                DELETE FROM `{output_table}`;
            """)

        self.write_stream(['{"Key": 1, "Value": "in1", "Ts": "2026-07-17T07:20:53.428176Z"}'], endpoint=endpoint)
        self.write_stream(['{"Key": 2, "Value": "in1", "Ts": "2026-07-17T08:20:53.428176Z"}'], endpoint=endpoint)
        if expected_data1:
            assert sorted(
                self.read_stream(len(expected_data1), topic_path=self.output_topic, endpoint=endpoint)
            ) == sorted(expected_data1)
            self.wait_completed_checkpoints(kikimr, query_name)
            validate_table(expected_data1)

        self.wait_completed_checkpoints(kikimr, query_name)
        kikimr.ydb_client.query(f"""
            ALTER STREAMING QUERY `{query_name}` SET (RUN = FALSE);
        """)

        self.write_stream(['{"Key": 1, "Value": "in2", "Ts": "2026-07-17T09:20:53.428176Z"}'], endpoint=endpoint)
        self.write_stream(['{"Key": 2, "Value": "in2", "Ts": "2026-07-17T10:20:53.428176Z"}'], endpoint=endpoint)

        kikimr.ydb_client.query(f"""
            ALTER STREAMING QUERY `{query_name}` SET (RUN = TRUE);
        """)

        assert sorted(self.read_stream(len(expected_data2), topic_path=self.output_topic, endpoint=endpoint)) == sorted(
            expected_data2
        )
        self.wait_completed_checkpoints(kikimr, query_name)
        # After restart the newly written records can reach the table while the
        # delayed records expected below are being validated.
        validate_table(expected_data2, allow_extra_rows=True)
        kikimr.ydb_client.query(f"""
            DROP STREAMING QUERY `{query_name}`;
        """)

    @link_test_case("#46139")
    @pytest.mark.parametrize("local_topics", [True, False])
    def test_alter_query_with_precompute(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        inp, out, endpoint = self.get_io_names(
            kikimr, f"test_alter_query_with_precompute_{local_topics!s:.1}", local_topics, entity_name
        )

        precompute_table = f"test_alter_query_with_precompute_table_{local_topics!s:.1}"
        kikimr.ydb_client.query(f"""
            CREATE TABLE `{precompute_table}` (
                Key Int32 NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Key)
            );
        """)
        kikimr.ydb_client.query(f"""
            UPSERT INTO `{precompute_table}`
                (Key, Value)
            VALUES
                (1, "value-p-row");
        """)

        query_name = f"test_alter_query_with_precompute_query_{local_topics!s:.1}"
        kikimr.ydb_client.query(f"""
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO {out}
                SELECT * FROM {inp}
            END DO;
        """)

        self.wait_completed_checkpoints(kikimr, query_name)

        expected_data = ["test_data1"]
        self.write_stream(expected_data, endpoint=endpoint)
        assert self.read_stream(len(expected_data), topic_path=self.output_topic, endpoint=endpoint) == expected_data

        self.wait_completed_checkpoints(kikimr, query_name)
        kikimr.ydb_client.query(f"""
            ALTER STREAMING QUERY `{query_name}` SET (FORCE = TRUE) AS
            DO BEGIN
                $p_value = SELECT Value FROM `{precompute_table}`;
                INSERT INTO {out}
                SELECT Unwrap(Data || $p_value) FROM {inp}
            END DO;
        """)

        self.wait_completed_checkpoints(kikimr, query_name)
        self.write_stream(["test_data2"], endpoint=endpoint)
        assert self.read_stream(1, topic_path=self.output_topic, endpoint=endpoint) == ["test_data2value-p-row"]

        self.wait_completed_checkpoints(kikimr, query_name)
        kikimr.ydb_client.query(f"""
            ALTER STREAMING QUERY `{query_name}` SET (FORCE = TRUE) AS
            DO BEGIN
                INSERT INTO {out}
                SELECT * FROM {inp}
            END DO;
        """)

        self.wait_completed_checkpoints(kikimr, query_name)
        expected_data = ["test_data3"]
        self.write_stream(expected_data, endpoint=endpoint)
        assert self.read_stream(len(expected_data), topic_path=self.output_topic, endpoint=endpoint) == expected_data

        kikimr.ydb_client.query(f"""
            DROP STREAMING QUERY `{query_name}`;
        """)

    @staticmethod
    def _pq_source_operators(kikimr: Kikimr, path: str) -> list[dict]:
        def sources(plan):
            if plan.get("Node Type") == "Source":
                yield from plan.get("Operators", [])
            for child in plan.get("Plans", []):
                yield from sources(child)

        result = kikimr.ydb_client.query(f"""SELECT Plan FROM `.sys/streaming_queries` WHERE Path = "{path}";""")
        assert len(result) == 1
        assert len(result[0].rows) == 1
        plan = json.loads(result[0].rows[0]["Plan"])["Plan"]
        operators = [op for op in sources(plan) if op.get("SourceType") == "pq"]
        assert operators, plan
        return operators

    @pytest.mark.parametrize("local_topics", [True, False])
    @pytest.mark.parametrize(
        "predicate, pushed_fragments, expected",
        [
            pytest.param("foo.baz[1] = 42", ["`baz`)[1]"], ["offset", "second"], id="indexed"),
            pytest.param("foo.baz[1] = 42 OR ListLength(foo.baz) > 2", [], ["long", "offset", "second"], id="fallback"),
            # A single use of ToIndexDict with index zero can be rewritten to ListHead.
            pytest.param("foo.baz[0] = 42", ["`baz`)[0]"], ["first", "short"], id="zero"),
            pytest.param(
                "COALESCE(foo.baz[0] = 42, false) AND COALESCE(ListLength(foo.baz) = 1, false) "
                "AND COALESCE(idx < 2ul, false)",
                ["`baz`)[0]", "`idx` < 2"],
                ["short"],
                id="partial_and",
            ),
            pytest.param("foo.baz[idx] = 42", ["`baz`)[`idx`]"], ["first", "second"], id="variable"),
            pytest.param("foo.baz[idx + 1ul] = 42", ["`baz`)[(`idx` + 1)]"], ["long", "offset"], id="expression"),
        ],
    )
    @pytest.mark.parametrize("kikimr", [{"enable_shared_reading_structured_json_parsing": True}], indirect=["kikimr"])
    def test_read_topic_shared_reading_list_lookup(
        self,
        kikimr: Kikimr,
        entity_name: Callable[[str], str],
        local_topics: bool,
        predicate: str,
        pushed_fragments: list[str],
        expected: list[str],
    ) -> None:
        name = entity_name("list_lookup_query")
        inp, out, endpoint = self.get_io_names(kikimr, "list_lookup", local_topics, entity_name, shared=True)

        kikimr.ydb_client.query(f"""
            CREATE STREAMING QUERY `{name}` AS
            DO BEGIN
                INSERT INTO {out}
                SELECT UNWRAP(label) AS label FROM {inp}
                WITH (FORMAT="json_each_row", SCHEMA=(foo Struct<baz: List<Int>?>, idx Uint64, label String))
                WHERE {predicate}
            END DO;
        """)
        try:
            self.wait_completed_checkpoints(kikimr, name)
            path = f"{kikimr.get_database_name()}/{name}"
            for operator in self._pq_source_operators(kikimr, path):
                if pushed_fragments:
                    pushed = operator["Filter (shared reading)"]
                    for fragment in pushed_fragments:
                        assert fragment in pushed
                    assert "ListLength" not in pushed
                else:
                    assert "Filter (shared reading)" not in operator

            data = [
                '{"foo":{"baz":[42,0]},"idx":0,"label":"first"}',
                '{"foo":{"baz":[]},"idx":0,"label":"empty"}',
                '{"foo":{},"idx":0,"label":"missing"}',
                '{"foo":{"baz":[42]},"idx":1,"label":"short"}',
                '{"foo":{"baz":[0,1,42]},"idx":1,"label":"long"}',
                '{"foo":{"baz":[0,42]},"idx":0,"label":"offset"}',
                '{"foo":{"baz":[0,42]},"idx":1,"label":"second"}',
            ]
            self.write_stream(data, endpoint=endpoint)
            assert self.read_stream(len(expected), topic_path=self.output_topic, endpoint=endpoint) == expected
        finally:
            kikimr.ydb_client.query(f"DROP STREAMING QUERY `{name}`;")

    @pytest.mark.parametrize("local_topics", [True, False])
    @pytest.mark.parametrize(
        "predicate, pushed_fragment, expected",
        [
            pytest.param('attrs.scores["foo"] = 42', '`scores`)["foo"]', ["foo", "both"], id="literal"),
            pytest.param("attrs.scores[k] = 42", "`scores`)[`k`]", ["bar", "both"], id="variable"),
            pytest.param('flags["обед"u]', '`flags`)["обед"]', ["bar", "both"], id="utf8_bool"),
            pytest.param(
                'COALESCE(attrs.scores["foo"] = 42, false) AND doc["foo"] IS NOT NULL',
                '`scores`)["foo"]',
                ["both"],
                id="json_partial_and",
            ),
        ],
    )
    @pytest.mark.parametrize("kikimr", [{"enable_shared_reading_structured_json_parsing": True}], indirect=["kikimr"])
    def test_read_topic_shared_reading_dict_lookup(
        self,
        kikimr: Kikimr,
        entity_name: Callable[[str], str],
        local_topics: bool,
        predicate: str,
        pushed_fragment: str,
        expected: list[str],
    ) -> None:
        name = entity_name("dict_lookup_query")
        inp, out, endpoint = self.get_io_names(kikimr, "dict_lookup", local_topics, entity_name, shared=True)
        kikimr.ydb_client.query(f"""
            CREATE STREAMING QUERY `{name}` AS
            DO BEGIN
                INSERT INTO {out}
                SELECT UNWRAP(label) AS label FROM {inp}
                WITH (FORMAT="json_each_row", SCHEMA=(
                    attrs Struct<scores: Dict<String, Int>?>, flags Dict<Utf8, Bool>, k String, doc Json, label String
                ))
                WHERE {predicate}
            END DO;
        """)
        try:
            self.wait_completed_checkpoints(kikimr, name)
            path = f"{kikimr.get_database_name()}/{name}"
            for operator in self._pq_source_operators(kikimr, path):
                pushed = operator["Filter (shared reading)"]
                assert pushed_fragment in pushed
                # JSON bracket access uses a Yson lookup UDF and must stay local.
                assert "`doc`" not in pushed

            data = [
                '{"attrs":{},"flags":{},"k":"foo","doc":{},"label":"missing"}',
                '{"attrs":{"scores":{}},"flags":{"other":true},"k":"foo","doc":{"foo":1},"label":"empty"}',
                '{"attrs":{"scores":{"foo":42,"bar":0}},"flags":{"обед":false},"k":"bar","doc":{},"label":"foo"}',
                '{"attrs":{"scores":{"bar":42}},"flags":{"обед":true},"k":"bar","doc":{"foo":1},"label":"bar"}',
                '{"attrs":{"scores":{"foo":42}},"flags":{"обед":true},"k":"foo","doc":{"foo":1},"label":"both"}',
            ]
            self.write_stream(data, endpoint=endpoint)
            assert self.read_stream(len(expected), topic_path=self.output_topic, endpoint=endpoint) == expected
        finally:
            kikimr.ydb_client.query(f"DROP STREAMING QUERY `{name}`;")

    @pytest.mark.parametrize("required", [True, False], ids=["required_containers", "optional_containers"])
    @pytest.mark.parametrize("kikimr", [{"enable_shared_reading_structured_json_parsing": True}], indirect=["kikimr"])
    def test_read_topic_shared_reading_lookup_types(
        self, kikimr: Kikimr, entity_name: Callable[[str], str], required: bool
    ) -> None:
        name = entity_name("lookup_types_query")
        inp, out, endpoint = self.get_io_names(
            kikimr, "lookup_types", local_topics=False, entity_name=entity_name, shared=True
        )
        constraint = "NOT NULL" if required else ""
        indices = ["u64", "opt_u64", "u32", "opt_u32", "i32", "opt_i32", "i64", "opt_i64"]
        keys = ["k", "opt_k"]
        lookups = [("items", idx) for idx in indices] + [("scores", key) for key in keys]
        # A failed conversion or a missing key must produce NULL, which deliberately matches here.
        predicate = " OR ".join(f"COALESCE({column}[{key}], 42) = 42" for column, key in lookups)
        kikimr.ydb_client.query(f"""
            CREATE STREAMING QUERY `{name}` AS
            DO BEGIN
                INSERT INTO {out}
                SELECT label FROM {inp}
                WITH (FORMAT="json_each_row", SCHEMA=(
                    items List<Int> {constraint}, scores Dict<String, Int> {constraint},
                    u64 Uint64 NOT NULL, opt_u64 Uint64, u32 Uint32 NOT NULL, opt_u32 Uint32,
                    i32 Int32 NOT NULL, opt_i32 Int32, i64 Int64 NOT NULL, opt_i64 Int64,
                    k String NOT NULL, opt_k String, label String NOT NULL
                ))
                WHERE {predicate}
            END DO;
        """)
        try:
            self.wait_completed_checkpoints(kikimr, name)
            path = f"{kikimr.get_database_name()}/{name}"
            for operator in self._pq_source_operators(kikimr, path):
                pushed = operator["Filter (shared reading)"]
                for column, key in lookups:
                    assert f"(`{column}`)[`{key}`]" in pushed

            # Each matching row changes a single input field from the nonmatching baseline.
            # Neither index zero nor the last element should match if a bad index wraps.
            base = {
                "items": [0, 42, 0],
                "scores": {"a": 0, "b": 42},
                "k": "a",
                "opt_k": "a",
                **dict.fromkeys(indices, 0),
            }
            cases = {idx: {idx: 1} for idx in indices}
            cases.update({key: {key: "b"} for key in keys})
            cases.update({f"null_{key}": {key: None} for key in [*indices, *keys] if key.startswith("opt_")})
            cases.update(negative={"i32": -1}, optional_negative={"opt_i64": -1}, wide={"i64": 1 << 32})
            if not required:
                cases.update(null_list={"items": None}, null_dict={"scores": None})

            data = [json.dumps(dict(base, label="no_match"))]
            data.extend(json.dumps(dict(base, label=label, **changes)) for label, changes in cases.items())
            self.write_stream(data, endpoint=endpoint)
            assert self.read_stream(len(cases), topic_path=self.output_topic, endpoint=endpoint) == list(cases)
        finally:
            kikimr.ydb_client.query(f"DROP STREAMING QUERY `{name}`;")

    @pytest.mark.parametrize("local_topics", [True, False])
    @pytest.mark.parametrize("kikimr", [{"enable_shared_reading_structured_json_parsing": True}], indirect=["kikimr"])
    def test_read_topic_shared_reading_structured_parsing(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        inp, out, endpoint = self.get_io_names(
            kikimr,
            f"structured_json{local_topics!s:.1}",
            local_topics,
            entity_name,
            partitions_count=1,
            shared=True,
        )

        sql = R'''
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                $in = SELECT * FROM {inp}
                WITH (
                    FORMAT="json_each_row",
                    SCHEMA=(
                        foo Struct<
                            bar: String?,
                            baz: List<Int>?,
                            bat: Tuple<Int, String?>?,
                            bet: Dict<String, Int>?,
                            bum: Dict<Utf8, Bool?>?>?,
                        test String
                    )
                )
                WHERE foo.bar regexp "lunch" and foo.bat.`0` > 0
                      {comment_for_pushdown} OR ListLength(foo.baz) > 5
                ;
                $in = SELECT foo.bar AS bar, foo.baz AS baz, foo.bat AS bat, foo.bet AS bet, foo.bum AS bum, test FROM $in;
                -- $in = SELECT * FROM $in FLATTEN LIST BY baz; -- prevents pushdown
                INSERT INTO {out}
                SELECT "{query_name}:" || ToBytes(UNWRAP(Yson::SerializeJson(Yson::From(TableRow())))) FROM $in;
            END DO;'''

        query_name1 = f"test_structured_json1_{local_topics!s:.1}"
        query_name2 = f"test_structured_json2_{local_topics!s:.1}"
        kikimr.ydb_client.query(sql.format(query_name=query_name1, inp=inp, out=out, comment_for_pushdown='--'))
        kikimr.ydb_client.query(sql.format(query_name=query_name2, inp=inp, out=out, comment_for_pushdown=''))
        path1 = f"{kikimr.get_database_name()}/{query_name1}"
        path2 = f"{kikimr.get_database_name()}/{query_name2}"
        self.wait_completed_checkpoints(kikimr, query_name1)
        self.wait_completed_checkpoints(kikimr, query_name2)

        # Check that streaming.query.tasks.count metric exists for both queries
        self.wait_streaming_query_metric(kikimr, query_name1, "streaming.query.tasks.count", expected_value=1)
        self.wait_streaming_query_metric(kikimr, query_name2, "streaming.query.tasks.count", expected_value=1)

        longstr = '23456789876543212345678987654321'  # so that it won't fit SSO/embedded
        data = [
            # Only the second query accepts six elements. Neither accepts exactly five.
            '{"foo":{"bar":"before lunch", "bat":[0]}}',
            '{"foo":{"bar":"before lunch", "bat":[0], "baz":[1,2,3,4,5]}}',
            '{"foo":{"bar":"before lunch", "bat":[0,"x"], "baz":[1,2,3,4,5,6], "bet":{}, "bum":{}},"test":"list-only"}',
            '{"fo\\u006f":{"bar":"lunch time", "baz":[1,2], "bat":[1,"{longstr}"],"bet":{"a":1,"b{longstr}c":2},"bum":{"\\u043fолдни\\u043a":null,"обед":true}},"test":"xy{longstr}z"}',
            '{"foo":{"bar":"after lunch", "baz":[], "bat":[2,"t{longstr}a"],"bet":{"a":2,"c{longstr}d":3},"bum":{"supper":false}},"test":"x{longstr}yz"}',
        ]
        data = [*map(lambda x: x.replace('{longstr}', longstr), data)]
        expected_data = [
            '{"bar":"lunch time","bat":[1,"{longstr}"],"baz":[1,2],"bet":{"a":1,"b{longstr}c":2},"bum":{"обед":true,"полдник":null},"test":"xy{longstr}z"}',
            '{"bar":"after lunch","bat":[2,"t{longstr}a"],"baz":[],"bet":{"a":2,"c{longstr}d":3},"bum":{"supper":false},"test":"x{longstr}yz"}',
        ]
        # Both readers write to the same topic. Identify the producer of each result.
        expected_data = [
            f"{query}:{row.replace('{longstr}', longstr)}"
            for query in (query_name1, query_name2)
            for row in expected_data
        ]
        expected_data.append(
            query_name2
            + ':{"bar":"before lunch","bat":[0,"x"],"baz":[1,2,3,4,5,6],"bet":{},"bum":{},"test":"list-only"}'
        )

        self.write_stream(data, endpoint=endpoint)
        assert sorted(self.read_stream(len(expected_data), topic_path=self.output_topic, endpoint=endpoint)) == sorted(
            expected_data
        )

        for operator in self._pq_source_operators(kikimr, path1):
            pushed = operator["Filter (shared reading)"]
            assert "`bar`" in pushed
            assert "`bat`" in pushed
        for operator in self._pq_source_operators(kikimr, path2):
            assert "Filter (shared reading)" not in operator

        sql = R'''DROP STREAMING QUERY `{query_name}`;'''
        kikimr.ydb_client.query(sql.format(query_name=query_name1))
        kikimr.ydb_client.query(sql.format(query_name=query_name2))

    @pytest.mark.parametrize("local_topics", [True, False])
    @pytest.mark.parametrize(
        "kikimr",
        [{"enable_shared_reading_structured_json_parsing": True}],
        indirect=["kikimr"],
    )
    def test_structured_json_skip_errors_nested(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        inp, out, endpoint = self.get_io_names(
            kikimr,
            f"structured_json_skip_errors_nested{local_topics!s:.1}",
            local_topics,
            entity_name,
            partitions_count=1,
            shared=True,
        )

        name = f"test_structured_json_skip_errors_nested_{local_topics!s:.1}"
        sql = R'''
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                $in = SELECT * FROM {inp}
                WITH (
                    FORMAT = "json_each_row",
                    `skip.json.errors` = "true",
                    SCHEMA = (
                        top Struct<
                            a: List<Int>?,
                            b: Tuple<Int, String?>?,
                            c: Dict<String, Int>?,
                            d: Int?,
                            e: String?
                        >,
                        req Struct<
                            id: Int,
                            name: String?
                        >,
                        note String
                    )
                );
                INSERT INTO {out} SELECT UNWRAP(Yson::SerializeJson(Yson::From(TableRow()))) FROM $in;
            END DO;'''

        kikimr.ydb_client.query(sql.format(query_name=name, inp=inp, out=out))
        self.wait_completed_checkpoints(kikimr, name)

        messages = [
            # Valid row with all nested containers (also validates Dict key unescape, \u006b is 'k')).
            '{"top":{"a":[1,2],"b":[3,"s"],"c":{"\\u006b":1},"d":4,"e":"x"},"req":{"id":10,"name":"y"},"note":"ok"}',
            # Errors: missing required nested field.
            '{"req":{"name":"no"},"note":"skip-missing-req"}',
            # Errors: top-level structured field has wrong type.
            '{"top":"bad","note":"skip-top-type"}',
            # Errors: list element type mismatch.
            '{"top":{"a":[1,"bad"]},"note":"skip-list-element"}',
            # Errors: null list element for non-optional Int.
            '{"top":{"a":[null]},"note":"skip-list-null"}',
            # Errors: tuple too short, missing non-optional first element.
            '{"top":{"b":[]},"note":"skip-tuple-short"}',
            # Errors: null first tuple element, first element is non-optional.
            '{"top":{"b":[null,"x"]},"note":"skip-tuple-null"}',
            # Errors: dict payload type mismatch.
            '{"top":{"c":{"k":"bad"}},"note":"skip-dict-payload"}',
            # Errors: null dict payload for non-optional Int.
            '{"top":{"c":{"k":null}},"note":"skip-dict-null"}',
            # Errors: nested required scalar wrong type.
            '{"req":{"id":"bad"},"note":"skip-req-type"}',
            # Errors: nested required scalar null.
            '{"req":{"id":null},"note":"skip-req-null"}',
            # Errors: invalid escaped unicode in top-level field name
            '{"foo\\ud800":42,"note":"skip-top-broken-escape"}',
            # Errors: invalid escaped unicode in Struct field name
            '{"top":{"bar\\ud800":42},"note":"skip-struct-broken-escape"}',
            # Errors: invalid escaped unicode in Dict field name
            '{"top":{"c":{"bar\\ud800":42}},"note":"skip-dict-broken-escape"}',
            # Valid: tuple has extra elements, extra tuple elements are ignored (also validates toplevel key unescape, \u006f is 'o').
            '{"t\\u006fp":{"b":[5,"t","extra"]},"req":{"id":1},"note":"ok-extra"}',
            # Valid: explicit nulls for optional top-level structs.
            '{"top":null,"req":null,"note":"ok-nulls"}',
            # Valid: optional top-level structs omitted.
            '{"note":"ok-omitted"}',
            # Valid: empty list and empty dict.
            '{"top":{"a":[],"c":{}},"note":"ok-empty"}',
            # Valid: only one nested scalar present.
            '{"top":{"d":101},"note":"ok-only-d"}',
            # Valid: tuple trailing optional element omitted (also validates Struct key unescape, \u0062 is 'b').
            '{"top":{"\\u0062":[7]},"note":"ok-tuple-trailing-optional"}',
            # Valid: explicit null for optional list.
            '{"top":{"a":null},"note":"ok-list-null"}',
            # Valid: unknown top-level and nested keys are ignored.
            '{"top":{"extra":"ignored"},"extra":"ignored","note":"ok-extra-keys"}',
        ]

        self.write_stream(messages, endpoint=endpoint)

        expected_notes = {
            "ok",
            "ok-extra",
            "ok-nulls",
            "ok-omitted",
            "ok-empty",
            "ok-only-d",
            "ok-tuple-trailing-optional",
            "ok-list-null",
            "ok-extra-keys",
        }

        rows = [
            *map(json.loads, self.read_stream(len(expected_notes), topic_path=self.output_topic, endpoint=endpoint))
        ]
        assert len(rows) == len(expected_notes)

        parsed = {row["note"]: row for row in rows}
        assert set(parsed) == expected_notes

        # Fully populated valid row.
        assert parsed["ok"]["top"] == {
            "a": [1, 2],
            "b": [3, "s"],
            "c": {"k": 1},
            "d": 4,
            "e": "x",
        }
        assert parsed["ok"]["req"] == {"id": 10, "name": "y"}

        # Extra tuple elements are ignored.
        extra_top = parsed["ok-extra"]["top"]
        assert extra_top == {"a": None, "b": [5, "t"], "c": None, "d": None, "e": None}

        extra_req = parsed["ok-extra"]["req"]
        assert extra_req == {"id": 1, "name": None}

        # Explicit optional nulls.
        assert parsed["ok-nulls"].get("top") is None
        assert parsed["ok-nulls"].get("req") is None

        # Omitted optional top-level structs.
        assert parsed["ok-omitted"].get("top") is None
        assert parsed["ok-omitted"].get("req") is None

        # Empty containers are valid.
        empty_top = parsed["ok-empty"]["top"]
        assert empty_top == {"a": [], "b": None, "c": {}, "d": None, "e": None}

        # Only one scalar field present.
        only_d_top = parsed["ok-only-d"]["top"]
        assert only_d_top == {"a": None, "b": None, "c": None, "d": 101, "e": None}
        assert parsed["ok-only-d"].get("req") is None

        # Tuple trailing optional element omitted.
        trailing_b = parsed["ok-tuple-trailing-optional"]["top"].get("b")
        assert trailing_b == [7, None]

        # Explicit null optional list.
        ok_list_top = parsed["ok-list-null"]["top"]
        assert ok_list_top is not None
        assert ok_list_top.get("a") is None
        assert parsed["ok-list-null"].get("req") is None

        # Unknown keys were ignored and the row was still emitted.
        assert "ok-extra-keys" in parsed
        ok_extra_keys = parsed["ok-extra-keys"]["top"]
        assert ok_extra_keys == {"a": None, "b": None, "c": None, "d": None, "e": None}

        kikimr.ydb_client.query(f"DROP STREAMING QUERY `{name}`;")

    @pytest.mark.parametrize("local_topics", [True, False])
    @pytest.mark.parametrize(
        "kikimr",
        [{"enable_shared_reading_structured_json_parsing": True}],
        indirect=["kikimr"],
    )
    def test_structured_json_skip_errors_required_top_level(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        inp, out, endpoint = self.get_io_names(
            kikimr,
            f"structured_json_skip_errors_required{local_topics!s:.1}",
            local_topics,
            entity_name,
            partitions_count=1,
            shared=True,
        )

        name = f"test_structured_json_skip_errors_required_{local_topics!s:.1}"
        sql = R'''
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                $in = SELECT * FROM {inp}
                WITH (
                    FORMAT = "json_each_row",
                    `skip.json.errors` = "true",
                    SCHEMA = (
                        payload Struct<
                            id: Int,
                            name: String?
                        > NOT NULL,
                        note String
                    )
                );
                INSERT INTO {out} SELECT UNWRAP(Yson::SerializeJson(Yson::From(TableRow()))) FROM $in;
            END DO;'''

        kikimr.ydb_client.query(sql.format(query_name=name, inp=inp, out=out))
        self.wait_completed_checkpoints(kikimr, name)

        # Put the valid row after several invalid rows to ensure the parser recovers.
        messages = [
            '{"note":"skip-missing-payload"}',
            '{"payload":null,"note":"skip-null-payload"}',
            '{"payload":{"name":"b"},"note":"skip-missing-id"}',
            '{"payload":{"id":"bad"},"note":"skip-id-type"}',
            '{"payload":{"id":null},"note":"skip-id-null"}',
            '{"payload":{"id":1,"name":"a"},"note":"ok"}',
        ]

        self.write_stream(messages, endpoint=endpoint)

        rows = [*map(json.loads, self.read_stream(1, topic_path=self.output_topic, endpoint=endpoint))]
        assert len(rows) == 1

        row = rows[0]
        assert row["note"] == "ok"
        assert row["payload"] == {"id": 1, "name": "a"}

        kikimr.ydb_client.query(f"DROP STREAMING QUERY `{name}`;")

    @pytest.mark.parametrize("local_topics", [True, False])
    @pytest.mark.parametrize(
        "kikimr",
        [{"enable_shared_reading_structured_json_parsing": True}],
        indirect=["kikimr"],
    )
    def test_structured_json_skip_errors_invalid_documents(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        inp, out, endpoint = self.get_io_names(
            kikimr,
            f"structured_json_skip_errors_docs{local_topics!s:.1}",
            local_topics,
            entity_name,
            partitions_count=1,
            shared=True,
        )

        name = f"test_structured_json_skip_errors_docs_{local_topics!s:.1}"
        sql = R'''
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                $in = SELECT * FROM {inp}
                WITH (
                    FORMAT = "json_each_row",
                    `skip.json.errors` = "true",
                    SCHEMA = (
                        payload Struct<
                            id: Int
                        >,
                        note String
                    )
                );
                INSERT INTO {out} SELECT UNWRAP(Yson::SerializeJson(Yson::From(TableRow()))) FROM $in;
            END DO;'''

        kikimr.ydb_client.query(sql.format(query_name=name, inp=inp, out=out))
        self.wait_completed_checkpoints(kikimr, name)

        messages = [
            # Malformed JSON document.
            "not json",
            # Valid JSON documents, but not JSON objects, are invalid for json_each_row.
            "[1,2] ",
            '"scalar" ',
            "42 ",
            "true ",
            # Valid object with all optional fields omitted.
            '{"note":"valid-empty"}',
            # Valid object.
            '{"payload":{"id":1},"note":"valid1"}',
        ]

        self.write_stream(messages, endpoint=endpoint)

        expected_notes = {"valid-empty", "valid1"}

        rows = [
            *map(json.loads, self.read_stream(len(expected_notes), topic_path=self.output_topic, endpoint=endpoint))
        ]
        assert len(rows) == len(expected_notes)

        parsed = {row["note"]: row for row in rows}
        assert set(parsed) == expected_notes

        assert parsed["valid1"]["payload"] == {"id": 1}
        assert parsed["valid-empty"].get("payload") is None
        assert parsed["valid-empty"]["note"] == "valid-empty"

        kikimr.ydb_client.query(f"DROP STREAMING QUERY `{name}`;")

    @pytest.mark.parametrize("local_topics", [True, False])
    def test_read_topic_shared_reading_pushdown(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        inp, out, endpoint = self.get_io_names(
            kikimr,
            f"shared_pushdown{local_topics!s:.1}",
            local_topics,
            entity_name,
            partitions_count=1,
            shared=True,
        )

        # YQ-5708, YQ-5727
        sql = R'''
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                $in = SELECT * FROM {inp}
                WITH (
                    FORMAT="json_each_row",
                    SCHEMA=(
                        str1 String,
                        str2 String,
                        d Date, -- YQ-5737
                        ts Timestamp, -- YQ-5738
                        i Interval,
                        ev String
                    )
                )
                WHERE COALESCE(str1, str2) IS DISTINCT FROM "DONE"
                  AND CAST(str1 AS Utf8) NOT REGEXP "foobar" -- YQ-5727
                  AND CAST(str1 AS Utf8) NOT LIKE "%foo%bar%" -- YQ-4054
                  AND str1 NOT LIKE "%foo%bar%" -- YQ-4054
                  AND str1 NOT ILIKE "%FOO%BAR%" -- YQ-4054
                  AND str1 NOT ILIKE "%Foo%Bar!%" ESCAPE "!" -- YQ-4054
                  AND (CAST(CAST(d AS String) AS Date) = Date("1984-01-01"))
                  AND (i < Interval("PT3600S"))
                  AND (i > Interval("-PT1S"))
                  AND (ts = Timestamp("1991-08-19T05:00:00.123456Z"))
                  AND (str1??"x" <= MAX_OF(str1??"x", str2??"x"))
                  AND (str2??"y" >= MIN_OF(str2??"y", str1??"y"))
                  AND (str1??"y" IN ("xop","xep","y"))
                  AND (str1??"tep" LIKE "%p")
                  AND (str1??"xar" LIKE "x%")
                  AND (str1??"pat" LIKE "%p%")
                  AND (str1??"xyp" LIKE "x%p")
                  AND (str1??"xtp" LIKE "%x%p")
                  AND (CAST(str1 AS Datetime) >= CAST(str2 AS Datetime) OR ev != "foobar") -- YQ-5747
                  AND (Unwrap(COALESCE(str1, Just(ev), str2)) IS DISTINCT FROM "DONE"
                    OR ToBytes(COALESCE(CAST(str1 AS Utf8), CAST(ev AS Utf8))) IS NOT DISTINCT FROM "DONE")
                ;
                $in = SELECT * WITHOUT d, ts, i FROM $in;
                INSERT INTO {out} SELECT UNWRAP(Yson::SerializeJson(Yson::From(TableRow()))) FROM $in;
            END DO;'''

        query_name = f"test_shared_pushdown_{local_topics!s:.1}"
        kikimr.ydb_client.query(sql.format(query_name=query_name, inp=inp, out=out))
        path = f"{kikimr.get_database_name()}/{query_name}"
        self.wait_completed_checkpoints(kikimr, query_name)

        # Check that streaming.query.tasks.count metric exists
        self.wait_streaming_query_metric(kikimr, query_name, "streaming.query.tasks.count", expected_value=1)

        data = [
            '{"str1":null,"str2":"DONE","ev":"skipped","d":"1990-01-01","ts":"2012-01-01T12:13:14Z","i":"PT10S"}',
            '{"str1":"xop","str2":"DONE","ev":"xep","d":"1984-01-01","ts":"1991-08-19T05:00:00.123456Z","i":"PT360S"}',
            '{"str1":"foobar","str2":"DONE","ev":"xin","d":"1984-01-01","ts":"1991-08-19T05:00:00.123456Z","i":"PT102S"}',
            '{"str1":null,"str2":null,"ev":"xap","d":"1984-01-01","ts":"1991-08-19T05:00:00.123456Z","i":"PT104S"}',
            '{"str1":"xep","str2":"xip","ev":"xup","d":"1984-01-01","ts":"1991-08-19T05:00:00.123456Z","i":"PT1055S"}',
        ]
        expected_data = [
            '{"ev":"xep","str1":"xop","str2":"DONE"}',
            '{"ev":"xap","str1":null,"str2":null}',
            '{"ev":"xup","str1":"xep","str2":"xip"}',
        ]

        self.write_stream(data, endpoint=endpoint)
        assert sorted(self.read_stream(len(expected_data), topic_path=self.output_topic, endpoint=endpoint)) == sorted(
            expected_data
        )

        def collect_plan_nodes(plan, nodeType):
            if plan.get("Node Type", None) == nodeType:
                yield plan
            for sub_plan in plan.get("Plans", []):
                yield from collect_plan_nodes(sub_plan, nodeType)

        # verify pushdown in query
        pushdown_key = "Filter (shared reading)"
        result_sets = kikimr.ydb_client.query(f"""SELECT Plan FROM `.sys/streaming_queries` WHERE Path = "{path}";""")
        assert len(result_sets) == 1
        assert len(result_sets[0].rows) == 1

        sources = 0
        for source in collect_plan_nodes(json.loads(result_sets[0].rows[0]["Plan"])["Plan"], "Source"):
            for operator in source.get("Operators", []):
                if operator.get("SourceType", None) == "pq":
                    assert pushdown_key in operator
                    filter = operator[pushdown_key]
                    logger.debug(filter)
                    assert "`str1`" in filter
                    assert "`str2`" in filter
                    assert " REGEXP " in filter
                    assert " LIKE " in filter
                    assert " ILIKE " in filter
                    assert " ESCAPE " in filter
                    assert " IN (" in filter
                    assert ">= MIN_OF(" in filter
                    assert "<= MAX_OF(" in filter
                    assert "1984-01-01" in filter
                    assert "1991-08-19" in filter
                    assert '"PT3600S"' in filter
                    assert '"-PT1S"' in filter
                    # validate simplified LIKE
                    assert "EndsWith(" in filter
                    assert "StartsWith(" in filter
                    assert "Contains(" in filter
                    assert '"tep"' in filter
                    assert '"xar"' in filter
                    assert '"pat"' in filter
                    assert '"xyp"' in filter
                    assert '"xtp"' in filter
                    sources += 1
        assert sources > 0

        sql = R'''DROP STREAMING QUERY `{query_name}`;'''
        kikimr.ydb_client.query(sql.format(query_name=query_name))

    @pytest.mark.parametrize("local_topics", [True, False])
    @pytest.mark.parametrize("kikimr", [{"enable_discovery": False, "lease_duration_sec": "30"}], indirect=["kikimr"])
    def test_streaming_query_stop_after_restart(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        inp, out, endpoint = self.get_io_names(
            kikimr, f"test_stop_after_restart_{local_topics!s:.1}", local_topics, entity_name
        )

        path = f"{kikimr.get_database_name()}/{entity_name(f'test_stop_after_restart_query_{local_topics!s:.1}')}"
        kikimr.ydb_client.query(f"""
            CREATE STREAMING QUERY `{path}` AS DO BEGIN
                INSERT INTO {out}
                SELECT * FROM {inp}
            END DO;
        """)

        self.wait_completed_checkpoints(kikimr, entity_name(f'test_stop_after_restart_query_{local_topics!s:.1}'))

        expected_data = ["test_data1"]
        self.write_stream(expected_data, endpoint=endpoint)
        assert self.read_stream(len(expected_data), topic_path=self.output_topic, endpoint=endpoint) == expected_data

        self.wait_completed_checkpoints(kikimr, entity_name(f'test_stop_after_restart_query_{local_topics!s:.1}'))
        logger.info("Query checked")

        kikimr.ydb_client.stop()
        kikimr.first_node.stop()
        kikimr.first_node.set_log_file_prefix("logfile_restarted_")
        kikimr.first_node.start()
        logger.info("Node with query restarted")
        kikimr.ydb_client = kikimr._setup_ydb_client(kikimr.endpoint, enable_discovery=False)

        second_node = list(kikimr.cluster.slots.values())[1]
        second_ydb_client = YdbClient.from_driver_config(
            database=kikimr.endpoint.database,
            endpoint=f"grpc://{second_node.host}:{second_node.port}",
            enable_discovery=False,
        )
        second_ydb_client.query(
            f"""
            ALTER STREAMING QUERY `{path}` SET (RUN = FALSE);
        """,
            fail_fast=True,
        )
        logger.info("Query stopped")

        time.sleep(5)
        expected_data = ["test_data2"]
        self.write_stream(expected_data, endpoint=endpoint)

        second_ydb_client.query(f"""
            ALTER STREAMING QUERY `{path}` SET (RUN = TRUE);
        """)
        assert self.read_stream(len(expected_data), topic_path=self.output_topic, endpoint=endpoint) == expected_data
        second_ydb_client.query(f"""
            DROP STREAMING QUERY `{path}`;
        """)

    @link_test_case("#47255")
    @pytest.mark.parametrize("local_topics", [True, False])
    @pytest.mark.parametrize("additional_operator", ["hop", "mr", "multi_output"])
    def test_join_and_other_ops(
        self: StreamingTestBase,
        kikimr: Kikimr,
        entity_name: Callable[[str], str],
        local_topics: bool,
        additional_operator: str,
    ) -> None:
        inp, out, endpoint = self.get_io_names(
            kikimr, f"test_join_and_other_ops_{local_topics!s:.1}_{additional_operator}", local_topics, entity_name
        )

        join_row_table = f"test_join_and_other_ops_join_row_table_{local_topics!s:.1}_{additional_operator}"
        join_column_table = f"test_join_and_other_ops_join_column_table_{local_topics!s:.1}_{additional_operator}"
        output_table = f"test_join_and_other_ops_output_table_{local_topics!s:.1}_{additional_operator}"

        def create_empty_table(name: str, primary_key: list[str], store: str) -> None:
            # The SDK retries the whole query, even when a CREATE has already taken effect.
            kikimr.ydb_client.query(f"""
                CREATE TABLE IF NOT EXISTS `{name}` (
                    Key Int32 NOT NULL,
                    Value String NOT NULL,
                    PRIMARY KEY ({", ".join(primary_key)})
                ) WITH (STORE = {store});
            """)
            path = f"{kikimr.get_database_name()}/{name}"
            table = kikimr.ydb_client.driver.table_client.describe_table(path)
            columns = {column.name: column.type for column in table.columns}
            assert columns == {"Key": ydb.PrimitiveType.Int32, "Value": ydb.PrimitiveType.String}, path
            assert table.primary_key == primary_key, path
            assert table.is_column_table() == (store == "COLUMN"), path
            assert not kikimr.ydb_client.query(f"SELECT * FROM `{name}` LIMIT 1")[0].rows, path

        create_empty_table(join_row_table, ["Key"], "ROW")
        create_empty_table(join_column_table, ["Key"], "COLUMN")
        create_empty_table(output_table, ["Key", "Value"], "ROW")
        kikimr.ydb_client.query(f"""
            UPSERT INTO `{join_row_table}`
                (Key, Value)
            VALUES
                (1, "value-j-row"),
                (2, "value-j-row");
            UPSERT INTO `{join_column_table}`
                (Key, Value)
            VALUES
                (1, "value-j-column"),
                (2, "value-j-column");
        """)

        if additional_operator == "hop":
            process = """
                SELECT
                    Key,
                    SOME(Value) AS Value
                FROM $joined
                GROUP BY
                    Key,
                    HOP(Ts, "PT10S", "PT10S", "PT10S")
            """

            expected_data1 = []
            expected_data2 = ["in1-value-j-row-value-j-column:1", "in1-value-j-row-value-j-column:2"]
        elif additional_operator == "mr":
            process = """
                SELECT * FROM $joined MATCH_RECOGNIZE(
                    MEASURES
                        LAST(A.Key) as MatchKey
                    ALL ROWS PER MATCH
                    AFTER MATCH SKIP TO NEXT ROW
                    PATTERN ( A B )
                    DEFINE
                        A as A.Key = 1,
                        B as B.Key = 2
                );
            """

            expected_data1 = []
            expected_data2 = [
                "in1-value-j-row-value-j-column:1",
                "in1-value-j-row-value-j-column:2",
                "in2-value-j-row-value-j-column:1",
                "in2-value-j-row-value-j-column:2",
            ]
        elif additional_operator == "multi_output":
            process = "SELECT * FROM $joined"

            expected_data1 = ["in1-value-j-row-value-j-column:1", "in1-value-j-row-value-j-column:2"]
            expected_data2 = ["in2-value-j-row-value-j-column:1", "in2-value-j-row-value-j-column:2"]

        query_name = f"test_join_and_other_ops_query_{local_topics!s:.1}_{additional_operator}"
        kikimr.ydb_client.query(f"""
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                PRAGMA FeatureR010 = "prototype";

                $in = SELECT
                    Key,
                    Value,
                    Unwrap(CAST(Ts AS Timestamp)) AS Ts
                FROM {inp} WITH (
                    FORMAT = json_each_row,
                    SCHEMA = (
                        Key Int32 NOT NULL,
                        Value String NOT NULL,
                        Ts String NOT NULL
                    )
                );

                $joined = SELECT
                    i.Key AS Key,
                    Unwrap(i.Value || "-" || jr.Value || "-" || jc.Value) AS Value,
                    i.Ts AS Ts
                FROM $in AS i
                LEFT JOIN `{join_row_table}` AS jr ON i.Key = jr.Key
                LEFT JOIN `{join_column_table}` AS jc ON i.Key = jc.Key;

                $processed = {process};

                INSERT INTO {out}
                SELECT
                    Unwrap(Value || ":" || CAST(Key AS String)) AS Value
                FROM $processed;

                UPSERT INTO `{output_table}` SELECT
                    Unwrap(Key) AS Key,
                    Unwrap(Value) AS Value
                FROM $processed;
            END DO;
        """)

        self.wait_completed_checkpoints(kikimr, query_name)

        def validate_table(expected, allow_extra_rows=False):
            result_sets = kikimr.ydb_client.query(f"""
                SELECT * FROM `{output_table}`
                ORDER BY Value || ":" || CAST(Key AS String);
            """)
            rows = result_sets[0].rows
            if not allow_extra_rows:
                assert len(rows) == len(expected)
                for row, expected_value in zip(rows, sorted(expected)):
                    value, key = expected_value.split(":")
                    assert value.startswith(row["Value"].decode("utf-8")), row["Value"].decode("utf-8") + " vs " + value
                    assert row["Key"] == int(key)
            else:
                for expected_value in sorted(expected):
                    value, key = expected_value.split(":")
                    assert any(
                        value.startswith(row["Value"].decode("utf-8")) and row["Key"] == int(key) for row in rows
                    ), f"expected {expected_value} in {rows}"

            result_sets = kikimr.ydb_client.query(f"""
                DELETE FROM `{output_table}`;
            """)

        self.write_stream(['{"Key": 1, "Value": "in1", "Ts": "2026-07-17T07:20:53.428176Z"}'], endpoint=endpoint)
        self.write_stream(['{"Key": 2, "Value": "in1", "Ts": "2026-07-17T08:20:53.428176Z"}'], endpoint=endpoint)
        if expected_data1:
            assert sorted(
                self.read_stream(len(expected_data1), topic_path=self.output_topic, endpoint=endpoint)
            ) == sorted(expected_data1)
            self.wait_completed_checkpoints(kikimr, query_name)
            validate_table(expected_data1)

        self.wait_completed_checkpoints(kikimr, query_name)
        kikimr.ydb_client.query(f"""
            ALTER STREAMING QUERY `{query_name}` SET (RUN = FALSE);
        """)

        self.write_stream(['{"Key": 1, "Value": "in2", "Ts": "2026-07-17T09:20:53.428176Z"}'], endpoint=endpoint)
        self.write_stream(['{"Key": 2, "Value": "in2", "Ts": "2026-07-17T10:20:53.428176Z"}'], endpoint=endpoint)

        kikimr.ydb_client.query(f"""
            ALTER STREAMING QUERY `{query_name}` SET (RUN = TRUE);
        """)

        assert sorted(self.read_stream(len(expected_data2), topic_path=self.output_topic, endpoint=endpoint)) == sorted(
            expected_data2
        )
        self.wait_completed_checkpoints(kikimr, query_name)
        # After restart, records written before the query was stopped can be
        # persisted while the expected delayed records are being validated.
        validate_table(expected_data2, allow_extra_rows=True)
        kikimr.ydb_client.query(f"""
            DROP STREAMING QUERY `{query_name}`;
        """)

    @link_test_case("#47257")
    @pytest.mark.parametrize("local_topics", [True, False])
    def test_alter_query_with_join(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        inp, out, endpoint = self.get_io_names(
            kikimr, f"test_alter_query_with_join_{local_topics!s:.1}", local_topics, entity_name
        )

        join_table = f"test_alter_query_with_join_table_{local_topics!s:.1}"
        kikimr.ydb_client.query(f"""
            CREATE TABLE `{join_table}` (
                Data String NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Data)
            );
        """)
        kikimr.ydb_client.query(f"""
            UPSERT INTO `{join_table}`
                (Data, Value)
            VALUES
                ("test_data2", "-value-j");
        """)

        query_name = f"test_alter_query_with_join_query_{local_topics!s:.1}"
        kikimr.ydb_client.query(f"""
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO {out}
                SELECT * FROM {inp}
            END DO;
        """)

        self.wait_completed_checkpoints(kikimr, query_name)

        expected_data = ["test_data1"]
        self.write_stream(expected_data, endpoint=endpoint)
        assert self.read_stream(len(expected_data), topic_path=self.output_topic, endpoint=endpoint) == expected_data

        self.wait_completed_checkpoints(kikimr, query_name)
        kikimr.ydb_client.query(f"""
            ALTER STREAMING QUERY `{query_name}` SET (FORCE = TRUE) AS
            DO BEGIN
                INSERT INTO {out}
                SELECT Unwrap(i.Data || j.Value) FROM {inp} AS i
                LEFT JOIN `{join_table}` AS j ON i.Data = j.Data
            END DO;
        """)

        self.wait_completed_checkpoints(kikimr, query_name)
        self.write_stream(["test_data2"], endpoint=endpoint)
        assert self.read_stream(1, topic_path=self.output_topic, endpoint=endpoint) == ["test_data2-value-j"]

        self.wait_completed_checkpoints(kikimr, query_name)
        kikimr.ydb_client.query(f"""
            ALTER STREAMING QUERY `{query_name}` SET (FORCE = TRUE) AS
            DO BEGIN
                INSERT INTO {out}
                SELECT * FROM {inp}
            END DO;
        """)

        self.wait_completed_checkpoints(kikimr, query_name)
        expected_data = ["test_data3"]
        self.write_stream(expected_data, endpoint=endpoint)
        assert self.read_stream(len(expected_data), topic_path=self.output_topic, endpoint=endpoint) == expected_data

        kikimr.ydb_client.query(f"""
            DROP STREAMING QUERY `{query_name}`;
        """)

    @link_test_case("#48468")
    @pytest.mark.parametrize("local_topics", [True, False])
    def test_alter_query_outputs(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        inp, out, endpoint = self.get_io_names(
            kikimr, f"test_alter_query_outputs_{local_topics!s:.1}", local_topics, entity_name
        )

        output_table = f"test_alter_query_outputs_table_{local_topics!s:.1}"
        kikimr.ydb_client.query(f"""
            CREATE TABLE `{output_table}` (
                Data String NOT NULL,
                PRIMARY KEY (Data)
            );
        """)

        def table_rows():
            result_sets = kikimr.ydb_client.query(f"""
                SELECT * FROM `{output_table}` ORDER BY Data;
            """)
            return [row["Data"].decode("utf-8") for row in result_sets[0].rows]

        query_name = f"test_alter_query_outputs_query_{local_topics!s:.1}"
        # 1. Single output (topic)
        kikimr.ydb_client.query(f"""
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO {out}
                SELECT * FROM {inp}
            END DO;
        """)

        self.wait_completed_checkpoints(kikimr, query_name)

        expected_data = ["test_data1"]
        self.write_stream(expected_data, endpoint=endpoint)
        assert self.read_stream(len(expected_data), topic_path=self.output_topic, endpoint=endpoint) == expected_data

        # 2. Add a second output (table)
        self.wait_completed_checkpoints(kikimr, query_name)
        kikimr.ydb_client.query(f"""
            ALTER STREAMING QUERY `{query_name}` SET (FORCE = TRUE) AS
            DO BEGIN
                $in = SELECT * FROM {inp};
                INSERT INTO {out} SELECT * FROM $in;
                UPSERT INTO `{output_table}` SELECT Unwrap(Data) AS Data FROM $in;
            END DO;
        """)

        self.wait_completed_checkpoints(kikimr, query_name)
        self.write_stream(["test_data2"], endpoint=endpoint)
        assert self.read_stream(1, topic_path=self.output_topic, endpoint=endpoint) == ["test_data2"]
        self.wait_completed_checkpoints(kikimr, query_name)
        assert table_rows() == ["test_data2"]

        # 3. Remove the second output (back to single topic output)
        kikimr.ydb_client.query(f"""
            ALTER STREAMING QUERY `{query_name}` SET (FORCE = TRUE) AS
            DO BEGIN
                INSERT INTO {out}
                SELECT * FROM {inp}
            END DO;
        """)

        self.wait_completed_checkpoints(kikimr, query_name)
        expected_data = ["test_data3"]
        self.write_stream(expected_data, endpoint=endpoint)
        assert self.read_stream(len(expected_data), topic_path=self.output_topic, endpoint=endpoint) == expected_data
        # Table output was removed, so it must not receive test_data3
        assert table_rows() == ["test_data2"]

        # 4. Drop query
        kikimr.ydb_client.query(f"""
            DROP STREAMING QUERY `{query_name}`;
        """)

    @pytest.mark.parametrize("local_topics", [True, False])
    @pytest.mark.parametrize("kikimr", [{"enable_discovery": False}], indirect=["kikimr"])
    def test_streaming_query_issues_after_restart(
        self: StreamingTestBase, kikimr: Kikimr, entity_name: Callable[[str], str], local_topics: bool
    ) -> None:
        inp, out, endpoint = self.get_io_names(
            kikimr, f"test_issues_after_restart_{local_topics!s:.1}", local_topics, entity_name
        )

        join_table = f"test_issues_after_restart_table_{local_topics!s:.1}"
        kikimr.ydb_client.query(f"""
            CREATE TABLE `{join_table}` (
                Key Int32 NOT NULL,
                Value String,
                PRIMARY KEY (Key)
            );
        """)
        kikimr.ydb_client.query(f"""
            UPSERT INTO `{join_table}`
                (Key, Value)
            VALUES
                (1, "value-j-row"),
                (2, NULL);
        """)

        path = f"{kikimr.get_database_name()}/{entity_name(f'test_issues_after_restart_query_{local_topics!s:.1}')}"
        kikimr.ydb_client.query(f"""
            CREATE STREAMING QUERY `{path}` AS DO BEGIN
                INSERT INTO {out}
                SELECT Unwrap(j.Value) FROM {inp} AS i
                LEFT JOIN `{join_table}` AS j ON CAST(i.Data AS Int32) = j.Key;
            END DO;
        """)

        self.wait_completed_checkpoints(kikimr, entity_name(f'test_issues_after_restart_query_{local_topics!s:.1}'))
        self.write_stream(["1"], endpoint=endpoint)
        assert self.read_stream(1, topic_path=self.output_topic, endpoint=endpoint) == ["value-j-row"]
        self.wait_completed_checkpoints(kikimr, entity_name(f'test_issues_after_restart_query_{local_topics!s:.1}'))
        logger.info("Query checked")

        def get_issues(client=None):
            """Fetch issues from .sys/streaming_queries"""
            if client is None:
                client = kikimr.ydb_client

            result_sets = client.query(f"""
                SELECT
                    Issues
                FROM `.sys/streaming_queries`
                WHERE Path = "{path}"
            """)
            assert len(result_sets) == 1
            result_set_rows = result_sets[0].rows
            assert len(result_set_rows) == 1
            return result_set_rows[0].Issues

        def check_issues(query_issues: str, substring: str):
            """Validate issues structure and content."""
            assert substring in query_issues, query_issues
            assert query_issues.count("Previous query retries") == 1, query_issues
            depth = max_json_depth(json.loads(query_issues))
            assert depth <= 10, f"Issues JSON depth {depth} exceeds limit: {query_issues}"

        self.write_stream(["2"], endpoint=endpoint)
        assert wait_for(
            lambda: "Previous query retries" in get_issues(), timeout_seconds=60, step_seconds=1
        ), "Failed to wait for Previous query retries"
        check_issues(get_issues(), "Failed to unwrap")

        kikimr.ydb_client.query(f"""
            UPSERT INTO `{join_table}`
                (Key, Value)
            VALUES
                (2, "value-second"),
                (3, "value-third");
        """)
        assert self.read_stream(1, topic_path=self.output_topic, endpoint=endpoint) == ["value-second"]
        self.wait_completed_checkpoints(kikimr, entity_name(f'test_issues_after_restart_query_{local_topics!s:.1}'))
        logger.info("Query fixed")

        kikimr.ydb_client.stop()
        # Restart the node hosting the streaming query to trigger lease expiration.
        self.restart_streaming_node(kikimr)
        kikimr.ydb_client = kikimr._setup_ydb_client(kikimr.endpoint, enable_discovery=False)
        time.sleep(5)
        assert wait_for(
            lambda: "Lease expired" in get_issues(), timeout_seconds=30, step_seconds=1
        ), "Failed to trigger lease expiration after restarting streaming node"

        self.write_stream(["3"], endpoint=endpoint)
        assert self.read_stream(1, topic_path=self.output_topic, endpoint=endpoint) == ["value-third"]
        logger.info("Query checked after restart")

        second_node = list(kikimr.cluster.slots.values())[1]
        second_ydb_client = YdbClient.from_driver_config(
            database=kikimr.endpoint.database,
            endpoint=f"grpc://{second_node.host}:{second_node.port}",
            enable_discovery=False,
        )
        check_issues(get_issues(client=second_ydb_client), "Lease expired")
        kikimr.ydb_client.query(f"""
            DROP STREAMING QUERY `{path}`;
        """)

    @pytest.mark.parametrize(
        argnames="table_role,table_store,kikimr",
        argvalues=[
            ("join", "row", {}),
            ("join", "column", {}),
            ("native_join", "row", {"enable_kqp_constraints_transformer": False}),
            ("output", "row", {}),
            ("output", "column", {}),
        ],
        indirect=["kikimr"],
        ids=[
            "join-row",
            "join-column",
            "native_join-row",
            "output-row",
            "output-column",
        ],
    )
    @pytest.mark.parametrize(argnames="table_change", argvalues=["alter", "recreate", "drop"])
    def test_query_after_table_change(self, kikimr, entity_name, table_store, table_role, table_change):
        """Table changes must preserve progress or restart execution on a table error."""
        name = f"table_change_{table_store}_{table_role}_{table_change}"
        inp, out, endpoint = self.get_io_names(kikimr, name=name, local_topics=True, entity_name=entity_name)
        table_name = entity_name(name=f"{name}_table")
        query_name = entity_name(name=f"{name}_query")
        query_path = f"{kikimr.get_database_name()}/{query_name}"
        timeout = plain_or_under_sanitizer(plain=180, sanitized=300)

        def create_table():
            storage = "WITH (STORE = COLUMN)" if table_store == "column" else ""
            kikimr.ydb_client.query(statement=f"""
                CREATE TABLE `{table_name}` (
                    Key Int32 NOT NULL,
                    Value String,
                    PRIMARY KEY (Key)
                ) {storage};
            """)

        def fill_join_table(value):
            if table_role != "output":
                kikimr.ydb_client.query(statement=f"""
                    UPSERT INTO `{table_name}` (Key, Value)
                    VALUES (1, "{value}"), (2, "{value}");
                """)

        def query_state():
            rows = kikimr.ydb_client.query(statement=f"""
                SELECT Status, Issues, RetryCount, LastExecutionId
                FROM `.sys/streaming_queries`
                WHERE Path = "{query_path}";
            """)[0].rows
            assert len(rows) == 1, rows
            return rows[0]

        def execution_generation(execution_id):
            rows = kikimr.ydb_client.query(statement=f"""
                SELECT lease_generation FROM `.metadata/script_executions`
                WHERE execution_id = "{execution_id}";
            """)[0].rows
            assert len(rows) == 1, rows
            return rows[0]["lease_generation"]

        def write_input(key, value):
            self.write_stream(data=[json.dumps(obj={"Key": key, "Value": value})], endpoint=endpoint)

        def check_output(key, value):
            if table_role != "output":
                assert self.read_stream(messages_count=1, endpoint=endpoint, timeout=timeout) == [value]
            else:
                expected = {"Key": key}
                if value is not None:
                    expected["Value"] = value.encode()

                def has_row():
                    rows = kikimr.ydb_client.query(statement=f"""
                        SELECT * FROM `{table_name}` WHERE Key = {key};
                    """)[0].rows
                    return rows == [expected]

                assert wait_for(predicate=has_row, timeout_seconds=timeout, step_seconds=1), query_state()

        create_table()
        try:
            fill_join_table(value="before")
            pragma = ""
            if table_role == "output":
                statement = f"UPSERT INTO `{table_name}` SELECT Key, Value FROM $input;"
            elif table_role == "native_join":
                # Pin the native runtime lookup instead of materializing the table.
                pragma = """
                    PRAGMA ydb.OptValidateStreamingConstraints = "false";
                    PRAGMA ydb.OptimizerHints = @@ JoinType(i t Lookup) @@;
                """
                statement = f"""
                    INSERT INTO {out} SELECT t.Value ?? "missing" AS Data
                    FROM $input AS i LEFT JOIN `{table_name}` AS t ON i.Key = t.Key;
                """
            else:
                # Exercise the lookup source with its fullscan/cache disabled.
                statement = f"""
                    INSERT INTO {out} SELECT t.Value ?? "missing" AS Data
                    FROM $input AS i
                    LEFT JOIN /*+ streamlookup(FullscanLimit 0 MaxCachedRows 0) */
                        ANY `{table_name}` AS t ON i.Key = t.Key;
                """

            kikimr.ydb_client.query(statement=f"""
                CREATE STREAMING QUERY `{query_name}` AS DO BEGIN
                    {pragma}
                    $input = SELECT * FROM {inp} WITH (
                        FORMAT = json_each_row,
                        SCHEMA = (Key Int32 NOT NULL, Value String NOT NULL)
                    );
                    {statement}
                END DO;
            """)
            try:
                self.wait_completed_checkpoints(kikimr, query_name)
                write_input(key=1, value="before")
                check_output(key=1, value="before")
                self.wait_completed_checkpoints(kikimr, query_name)

                before = query_state()
                assert before["Status"] == "RUNNING", before
                assert before["Issues"] == "{}", before
                if table_role != "output":
                    lookup = "KqpCnStreamLookup" if table_role == "native_join" else "DqCnStreamLookup"
                    ast = kikimr.ydb_client.query(statement=f"""
                        SELECT Ast FROM `.sys/streaming_queries`
                        WHERE Path = "{query_path}";
                    """)[0].rows[0]["Ast"]
                    assert lookup in ast, ast

                generation_before = execution_generation(before["LastExecutionId"])
                if table_change == "alter":
                    # Remove a referenced column from the current schema.
                    kikimr.ydb_client.query(statement=f"ALTER TABLE `{table_name}` DROP COLUMN Value;")
                else:
                    kikimr.ydb_client.query(statement=f"DROP TABLE `{table_name}`;")
                    if table_change == "recreate":
                        # Same path and schema, but a different physical table.
                        create_table()
                        fill_join_table(value="after")

                # A new key forces a fresh lookup/write after the DDL has completed.
                write_input(key=2, value="after")

                # The lookup source queries by path and can read a recreated table.
                # Column sinks can keep writing with a known older schema version;
                # only Key remains visible after dropping Value.
                lookup_recreated = table_role == "join" and table_change == "recreate"
                column_sink_altered = table_role == "output" and table_store == "column" and table_change == "alter"
                if lookup_recreated or column_sink_altered:
                    check_output(key=2, value=None if column_sink_altered else "after")
                    self.wait_completed_checkpoints(kikimr, query_name)
                    after = query_state()
                    assert after == before, (before, after)
                    assert execution_generation(before["LastExecutionId"]) == generation_before
                    return

                last_state = before

                def has_table_error_and_retry():
                    nonlocal last_state
                    last_state = query_state()
                    issues = last_state["Issues"]
                    descriptions = (
                        "scheme changed",
                        "schema changed",
                        "schema was updated",
                        "schema version",
                        "wrong schemaversion",
                        "unknown column",
                        "column not found",
                        "member not found",
                        "too many table resolve attempts",
                        "failed to get partitioning for table",
                        "cannot find table",
                        "path does not exist",
                        "table does not exist",
                        "table not found",
                        "the table may have been dropped or recreated, or its schema may have changed",
                    )
                    return (
                        last_state["RetryCount"] > before["RetryCount"]
                        and "Previous query retries" in issues
                        and "will be restarted" in issues
                        and any(description in issues.lower() for description in descriptions)
                    )

                # Shard-write retries followed by table-resolution retries can take
                # over a minute. A bounded wait also catches infinite local retries.
                assert wait_for(
                    predicate=has_table_error_and_retry,
                    timeout_seconds=timeout,
                    step_seconds=1,
                ), f"No table error and whole-query retry after {table_change}: {last_state}"

                assert wait_for(
                    predicate=lambda: execution_generation(before["LastExecutionId"]) > generation_before,
                    timeout_seconds=timeout,
                    step_seconds=1,
                ), f"Retry was scheduled but execution did not restart: {query_state()}"

                if table_role == "output" and table_change != "alter":
                    table_path = f"{kikimr.get_database_name()}/{table_name}"
                    expected_issue = re.compile(
                        rf"Failed to resolve table `{re.escape(table_path)}` "
                        r"by saved tableId \[\d+:\d+:\d+\], status: PathError(?:NotExist|Unknown)\. "
                        r"The table may have been dropped or recreated, or its schema may have changed\."
                    )
                    assert wait_for(
                        predicate=lambda: expected_issue.search(query_state()["Issues"]) is not None,
                        timeout_seconds=timeout,
                        step_seconds=1,
                    ), query_state()

            finally:
                kikimr.ydb_client.query(statement=f"DROP STREAMING QUERY `{query_name}`;")
        finally:
            kikimr.ydb_client.query(statement=f"DROP TABLE IF EXISTS `{table_name}`;")

    @pytest.mark.parametrize(
        "local_topics, shared_reading",
        [(True, False), (False, False), (False, True)],
        ids=["local_pq_read_actor", "external_pq_read_actor", "topic_session"],
    )
    def test_restart_query_after_input_topic_recreation(
        self: StreamingTestBase,
        kikimr: Kikimr,
        entity_name: Callable[[str], str],
        local_topics: bool,
        shared_reading: bool,
    ) -> None:
        inp, out, endpoint = self.get_io_names(
            kikimr,
            f"test_restart_after_topic_recreation_{local_topics!s:.1}_{shared_reading!s:.1}",
            local_topics,
            entity_name,
            shared=shared_reading,
        )

        query_name = f"test_restart_after_topic_recreation_{local_topics!s:.1}_{shared_reading!s:.1}"
        kikimr.ydb_client.query(f'''
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                $input = SELECT Data FROM {inp};
                INSERT INTO {out} SELECT Data FROM $input;
            END DO;
        ''')
        try:
            self.wait_completed_checkpoints(kikimr, query_name)

            expected_data = ["first", "second"]
            self.write_stream(expected_data, endpoint=endpoint)
            assert (
                self.read_stream(len(expected_data), topic_path=self.output_topic, endpoint=endpoint) == expected_data
            )
            self.wait_completed_checkpoints(kikimr, query_name)

            kikimr.ydb_client.query(f"ALTER STREAMING QUERY `{query_name}` SET (RUN = FALSE);")
            time.sleep(0.5)
            delete_stream(self.input_topic, default_endpoint=endpoint)
            create_stream(self.input_topic, default_endpoint=endpoint)

            kikimr.ydb_client.query(f"ALTER STREAMING QUERY `{query_name}` SET (RUN = TRUE);")
            query_path = f"{kikimr.get_database_name()}/{query_name}"

            def get_query_issues() -> str:
                result_sets = kikimr.ydb_client.query(f'''
                    SELECT Issues
                    FROM `.sys/streaming_queries`
                    WHERE Path = "{query_path}"
                ''')
                assert len(result_sets) == 1
                assert len(result_sets[0].rows) == 1
                return result_sets[0].rows[0].Issues

            def has_missing_offsets_issue() -> bool:
                issues = get_query_issues().lower()
                return (
                    "offset" in issues
                    and "do not exist in the topic" in issues
                    and "recreat" in issues
                    and "streaming query" in issues
                )

            assert wait_for(has_missing_offsets_issue, timeout_seconds=60, step_seconds=1), get_query_issues()
        finally:
            kikimr.ydb_client.query(f"DROP STREAMING QUERY `{query_name}`;")

    @pytest.mark.parametrize(
        "max_tasks_per_stage, expected_actor_count",
        [(1, 1), (0, 6), (5, 5)],
        ids=["max_tasks_1", "default", "max_tasks_50"],
    )
    def test_pq_source_actor_count(
        self: StreamingTestBase,
        kikimr: Kikimr,
        entity_name: Callable[[str], str],
        max_tasks_per_stage: int,
        expected_actor_count: int,
    ) -> None:

        partitions_count = 100
        test_name = f"test_pq_source_actor_count_{max_tasks_per_stage or 'default'}"
        inp, out, _ = self.get_io_names(
            kikimr,
            test_name,
            True,
            entity_name,
            partitions_count=partitions_count,
        )
        query_name = test_name
        path = f"{kikimr.get_database_name()}/{query_name}"

        kikimr.ydb_client.query(f"""
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                {f'PRAGMA ydb.MaxTasksPerStage = "{max_tasks_per_stage}";' if max_tasks_per_stage else ''}
                INSERT INTO {out} SELECT Data FROM {inp};
            END DO;
            """)
        self.wait_completed_checkpoints(kikimr, query_name)

        def streaming_query_tasks_count():
            return sum(
                get_sensors(kikimr.cluster, node_id, "kqp").find_sensor(
                    {"path": path, "subsystem": "streaming_queries", "sensor": "streaming.query.tasks.count"}
                )
                or 0
                for node_id in kikimr.cluster.slots
            )

        assert wait_for(
            lambda: streaming_query_tasks_count() == expected_actor_count, timeout_seconds=60, step_seconds=1
        ), f"Expected {expected_actor_count} streaming query tasks, got {streaming_query_tasks_count()}"

        kikimr.ydb_client.query(f"DROP STREAMING QUERY `{query_name}`;")

    @pytest.mark.parametrize("local_topics", [True, False])
    @pytest.mark.parametrize(
        "max_tasks_per_stage, should_restart",
        [(None, True), (2, False)],
        ids=["default", "max_tasks_per_stage_2"],
    )
    def test_read_tasks_are_rebalanced_to_new_slots(
        self: StreamingTestBase,
        kikimr: Kikimr,
        entity_name: Callable[[str], str],
        local_topics: bool,
        max_tasks_per_stage: int | None,
        should_restart: bool,
    ) -> None:
        inp, out, _ = self.get_io_names(
            kikimr,
            "test_read_tasks_are_rebalanced_to_new_slots",
            local_topics,
            entity_name,
            partitions_count=100,
        )

        query_name = (
            f"test_read_tasks_are_rebalanced_to_new_slots" f"_{local_topics!s:.1}_{max_tasks_per_stage or 'default'}"
        )

        # Wait for resource exchange before creating the query.
        original_node_count = len(counter_nodes(kikimr.cluster))
        kikimr.wait_kqp_node_count(original_node_count)

        kikimr.ydb_client.query(f"""
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                {f'PRAGMA ydb.MaxTasksPerStage = "{max_tasks_per_stage}";' if max_tasks_per_stage else ''}
                $in = SELECT Data FROM {inp};
                INSERT INTO {out} SELECT Data FROM $in;
            END DO;
        """)
        self.wait_completed_checkpoints(kikimr, query_name)

        path = f"{kikimr.get_database_name()}/{query_name}"

        def streaming_query_tasks_count():
            return sum(
                get_sensors(kikimr.cluster, node_id, "kqp").find_sensor(
                    {"path": path, "subsystem": "streaming_queries", "sensor": "streaming.query.tasks.count"}
                )
                or 0
                for node_id in kikimr.cluster.slots
            )

        assert wait_for(
            lambda: streaming_query_tasks_count() > 0, timeout_seconds=60, step_seconds=1
        ), "Streaming query tasks did not appear after creation"
        tasks_before_scaling = streaming_query_tasks_count()
        assert tasks_before_scaling > 0

        def query_state():
            result_sets = kikimr.ydb_client.query(f"""
                SELECT RetryCount, Status, LastFailAt, LastExecutionId, Issues
                FROM `.sys/streaming_queries` WHERE Path = "{path}";
            """)
            assert len(result_sets) == 1
            assert len(result_sets[0].rows) == 1
            return {"observed_at": datetime.now(timezone.utc).isoformat(), **result_sets[0].rows[0]}

        before = query_state()
        last_state = before

        def has_new_retry() -> bool:
            nonlocal last_state
            last_state = query_state()
            return last_state["RetryCount"] > before["RetryCount"]

        added_slots = kikimr.cluster.register_and_start_slots(kikimr.get_database_name(), count=3)
        try:
            slots_started_at = datetime.now(timezone.utc)
            kikimr.cluster.wait_tenant_up(kikimr.get_database_name(), token="root@builtin")
            tenant_up_at = datetime.now(timezone.utc)
            assert len(kikimr.cluster.slots) == 5

            retried = wait_for(
                has_new_retry,
                timeout_seconds=60 if should_restart else 30,
                step_seconds=1,
            )
            diagnostics = (
                f"{path} had {tasks_before_scaling} tasks before scaling\n"
                f"Slots {[slot.node_id for slot in added_slots]} started at {slots_started_at}\n"
                f"Tenant ready at {tenant_up_at}\n"
                f"Before scaling {before}\nLast poll {last_state}"
            )
            if should_restart:
                assert retried, f"Streaming query RetryCount did not increase after adding slots\n{diagnostics}"
            else:
                assert not retried, f"Streaming query restarted after adding slots\n{diagnostics}"

            # TODO
            # assert wait_for(
            #     lambda: streaming_query_tasks_count() > tasks_before_scaling,
            #     timeout_seconds=60,
            #     step_seconds=1
            # ), "The total number of streaming query tasks did not increase after adding slots"

            # def read_tasks_are_on_every_slot() -> bool:
            #     for node_id in kikimr.cluster.slots:
            #         sensor = get_sensors(kikimr.cluster, node_id, "kqp").find_sensor(
            #             {"subsystem": "DqSourceTracker", "source": "PqRead", "sensor": "InFlyAsyncInputData"}
            #         )
            #         if sensor is None:
            #             return False
            #     return True

            # assert wait_for(read_tasks_are_on_every_slot,
            #     timeout_seconds=60,
            #     step_seconds=1
            # ), "Read tasks were not placed on every tenant slot"

        finally:
            try:
                kikimr.ydb_client.query(f"DROP STREAMING QUERY `{query_name}`;")
            finally:
                kikimr.cluster.unregister_and_stop_slots(added_slots)

                # The fixture is shared: stopping processes does not immediately remove them
                # from KQP placement snapshots. Wait before the next case creates a query.
                kikimr.wait_kqp_node_count(original_node_count)

    @pytest.mark.parametrize("kikimr", [{"max_message_size": 136314880}], indirect=True)
    @pytest.mark.parametrize("local_topics", [True, False], ids=["local", "external"])
    def test_read_large_topic_message(
        self: StreamingTestBase,
        kikimr: Kikimr,
        entity_name: Callable[[str], str],
        local_topics: bool,
    ) -> None:
        max_message_size = 136314880
        partition_write_speed = 50 * 1024 * 1024
        timeout = plain_or_under_sanitizer(60, 300)
        source_name = entity_name("large_topic_message")
        self.init_topics(source_name, endpoint=kikimr.endpoint)
        input_name = f"`{self.input_topic}`"
        output_name = f"`{self.output_topic}`"
        if not local_topics:
            # Use the same cluster through gRPC to exercise the C++ SDK driver limits.
            self.create_source(kikimr, source_name, endpoint=kikimr.endpoint)
            input_name = f"`{source_name}`.{input_name}"
            output_name = f"`{source_name}`.{output_name}"

        driver_config = ydb.DriverConfig(
            endpoint=kikimr.endpoint.endpoint,
            database=kikimr.get_database_name(),
            auth_token="root@builtin",
            channel_options=[
                ("grpc.max_receive_message_length", max_message_size),
                ("grpc.max_send_message_length", max_message_size),
            ],
        )
        with ydb.Driver(driver_config) as driver:
            driver.wait(timeout=10, fail_fast=True)
            topic_client = driver.topic_client
            for topic in (self.input_topic, self.output_topic):
                topic_client.alter_topic(
                    topic,
                    set_partition_write_speed_bytes_per_second=partition_write_speed,
                    set_partition_write_burst_bytes=partition_write_speed,
                )

            future = kikimr.ydb_client.query_async(
                f"""
                    INSERT INTO {output_name}
                    SELECT Data FROM {input_name} WITH (
                        STREAMING = "TRUE",
                        FORMAT = "raw",
                        SCHEMA = (Data String NOT NULL)
                    )
                    LIMIT 1;
                """,
                timeout=timeout,
            )
            data = b"x" * 130000000
            writer = topic_client.writer(self.input_topic, codec=ydb.TopicCodec.RAW)
            try:
                writer.write_with_ack(data, timeout=timeout)
            finally:
                writer.close(flush=False, timeout=timeout)

            with topic_client.reader(self.output_topic, consumer=self.consumer_name) as reader:
                message = reader.receive_message(timeout=timeout)
                assert len(message.data) == len(data)
                # Keep assertion diagnostics from printing the entire 130 MB payload.
                contents_match = message.data == data
                assert contents_match, "Large topic message contents differ"
                reader.commit_with_ack(message, timeout=timeout)
            future.result(timeout=timeout)

    @pytest.mark.parametrize("skip1, skip2", [(True, False), (False, True)])
    def test_streamlookup_join_with_token(
        self: StreamingTestBase,
        kikimr: Kikimr,
        entity_name: Callable[[str], str],
        skip1: bool,
        skip2: bool,
        local_topics: bool = True,
    ) -> None:
        assert not (skip1 and skip2)
        timeout = plain_or_under_sanitizer(plain=60, sanitized=300)
        base = f"test_slj_local_with_token{local_topics!s:.1}{skip1!s:.1}{skip2!s:.1}"
        # Use two overly long user name that triggered protobuf parsing error
        usernames = [*map(lambda x: (x * 128) + "@builtin", "ab")]
        inp, out, endpoint = self.get_io_names(kikimr, base, local_topics, entity_name)
        database = kikimr.get_database_name()

        join_table = f"{base}_table"
        join_table2 = f"{base}_table2"
        kikimr.ydb_client.query(f"""
            CREATE TABLE `{join_table}` (
                Data String NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Data)
            );
            CREATE TABLE `{join_table2}` (
                Data String NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Data)
            );
        """)

        def grant_permissions(username: str) -> None:
            kikimr.ydb_client.query(f"""
                GRANT SELECT ROW ON {inp} TO `{username}`;
                GRANT UPDATE ROW ON {out} TO `{username}`;
                GRANT SELECT ROW ON {join_table} TO `{username}`;
                GRANT SELECT ROW ON {join_table2} TO `{username}`;
                GRANT DESCRIBE SCHEMA ON {inp} TO `{username}`;
                GRANT DESCRIBE SCHEMA ON {out} TO `{username}`;
                GRANT DESCRIBE SCHEMA ON {join_table} TO `{username}`;
                GRANT DESCRIBE SCHEMA ON {join_table2} TO `{username}`;
                GRANT CREATE TABLE ON `{database}` TO `{username}`;
                GRANT 'ydb.database.connect' ON `{database}` TO `{username}`;
            """)

        def revoke_permissions(username: str, what: str, skip1: bool = False, skip2: bool = False) -> None:
            if not skip1:
                # Note: revoking only SELECT ROW results in Retrievable error;
                # Eventually, it fails query, but it takes too much time to complete test
                kikimr.ydb_client.query(f"""
                    REVOKE {what} ON {join_table} FROM `{username}`;
                """)
            if not skip2:
                kikimr.ydb_client.query(f"""
                    REVOKE {what} ON {join_table2} FROM `{username}`;
                """)

        def get_is_revoked(client: YdbClient, skip1: bool, skip2: bool) -> Callable[[], bool]:
            def inner() -> bool:
                if not skip1:
                    try:
                        client.query(f"SELECT * FROM {join_table}")
                        return False
                    except (ydb.issues.Unauthorized, ydb.issues.SchemeError, ydb.issues.Aborted) as ex:
                        logger.debug("expected error: %r", ex)
                if not skip2:
                    try:
                        client.query(f"SELECT * FROM {join_table2}")
                        return False
                    except (ydb.issues.Unauthorized, ydb.issues.SchemeError, ydb.issues.Aborted) as ex:
                        logger.debug("expected error: %r", ex)
                # Note that ACL propagation wait is still racy and impossible to perform properly
                # (e.g. SELECT check may pass on one node, but still ACL remain cached on other, and lookup will be performed by other node)
                # (and this `sleep` is also insufficient)
                time.sleep(1)
                return True

            return inner

        grant_permissions(usernames[0])
        kikimr.ydb_client.query(f"""
            UPSERT INTO `{join_table}`
                (Data, Value)
            VALUES
                ("test_data4", "-Value-j"),
                ("test_data2", "-value-j");
            UPSERT INTO `{join_table2}`
                (Data, Value)
            VALUES
                ("TEST_DATA4", "-vALUE-J"),
                ("TEST_DATA2", "-VALUE-J");
        """)

        query_name = f"{base}_q"
        query_path = f"{database}/{query_name}"
        client = YdbClient.from_driver_config(endpoint=kikimr.endpoint.endpoint, database=database, token=usernames[0])
        # Two JOIN, because one may land in Sink stage; validate token updated for intermediate stage too
        client.query(f"""
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                PRAGMA ydb.CostBasedOptimizationLevel="0"; -- TODO YQ-5898
                INSERT INTO {out}
                SELECT i.Data || (db.Value ?? "NULL") || (db2.Value ?? "NULL")
                  FROM {inp} AS i
                  LEFT JOIN /*+streamlookup(MaxCachedRows 0)*/ {join_table} AS db
                         ON i.Data = db.Data
                  LEFT JOIN /*+streamlookup(MaxCachedRows 0)*/ ANY {join_table2} AS db2
                         ON String::AsciiToUpper(i.Data) = db2.Data
            END DO;
        """)

        def query_state():
            rows = kikimr.ydb_client.query(statement=f"""
                SELECT Status, Issues, RetryCount, LastExecutionId
                FROM `.sys/streaming_queries`
                WHERE Path = "{query_path}";
            """)[0].rows
            assert len(rows) == 1, rows
            return rows[0]

        self.wait_completed_checkpoints(kikimr, query_name)

        self.write_stream(["test_data2"], endpoint=endpoint)

        assert self.read_stream(1, topic_path=self.output_topic, endpoint=endpoint) == ["test_data2-value-j-VALUE-J"]

        assert wait_for(lambda: query_state()['Status'] == 'RUNNING', timeout_seconds=timeout, step_seconds=1)
        self.wait_completed_checkpoints(kikimr, query_name)

        # Validate internal retries and Retries counter
        # Potentially unstable:
        # Relies on revoking SELECT ROW premission result in retriable errors
        def get_retries():
            return sum(
                get_sensors(kikimr.cluster, node_id, "kqp")
                .find_sensors(
                    labels={"subsystem": "DqLookup", "component": "LookupSrc"},
                    key_label="sensor",
                    combine=add,
                )
                .get("Retries", 0)
                for node_id in kikimr.cluster.slots
            )

        before = get_retries()
        logger.debug("Retries before: %r", before)  # informational only, cannot assert

        revoke_permissions(usernames[0], 'SELECT ROW', skip1, skip2)
        assert wait_for(get_is_revoked(client, skip1, skip2), timeout_seconds=timeout, step_seconds=1)
        self.wait_completed_checkpoints(kikimr, query_name)

        self.write_stream(["test_data4"], endpoint=endpoint)

        assert wait_for(lambda: get_retries() > before, timeout_seconds=timeout, step_seconds=1)
        logger.debug("Retries after: %r", get_retries())
        grant_permissions(usernames[0])
        assert self.read_stream(1, topic_path=self.output_topic, endpoint=endpoint) == ["test_data4-Value-j-vALUE-J"]

        assert wait_for(lambda: query_state()['Status'] == 'RUNNING', timeout_seconds=timeout, step_seconds=1)

        # Revoke permission and (somewhat) ensure ACL change propagated
        revoke_permissions(usernames[0], 'SELECT ROW', skip1, skip2)
        revoke_permissions(usernames[0], 'DESCRIBE SCHEMA', skip1, skip2)
        assert wait_for(get_is_revoked(client, skip1, skip2), timeout_seconds=timeout, step_seconds=1)
        client.stop()

        self.write_stream(["test_data3"], endpoint=endpoint)

        # Validate that query is fails after revoke
        def query_is_suspended() -> bool:
            state = query_state()
            logger.debug(state)
            if state['Status'] != 'SUSPENDED':
                return False
            assert 'because it does not exist or you do not have access permissions.' in state['Issues']
            return True

        assert wait_for(query_is_suspended, timeout_seconds=timeout, step_seconds=1)

        kikimr.ydb_client.query(f"""
            ALTER STREAMING QUERY `{query_name}` SET(RUN=FALSE)
        """)
        assert wait_for(lambda: query_state()['Status'] == 'STOPPED', timeout_seconds=timeout, step_seconds=1)

        # Validate that query is executed under the user that invoked ALTER
        grant_permissions(usernames[1])
        kikimr.ydb_client.query(f"""
            GRANT ALL ON `{database}/{query_name}` TO `{usernames[1]}`;
        """)
        kikimr.ydb_client.query(f"""
            UPSERT INTO `{join_table}`
                (Data, Value)
            VALUES
                ("test_data3", "-value-J");
        """)
        client = YdbClient.from_driver_config(endpoint=kikimr.endpoint.endpoint, database=database, token=usernames[1])
        client.query(f"""
            ALTER STREAMING QUERY `{query_name}` SET(RUN=TRUE)
        """)
        assert wait_for(lambda: query_state()['Status'] == 'RUNNING', timeout_seconds=timeout, step_seconds=1)

        self.wait_completed_checkpoints(kikimr, query_name)

        assert self.read_stream(1, topic_path=self.output_topic, endpoint=endpoint) == ["test_data3-value-JNULL"]

        assert wait_for(lambda: query_state()['Status'] == 'RUNNING', timeout_seconds=timeout, step_seconds=1)
        self.wait_completed_checkpoints(kikimr, query_name)

        # Revoke permission and (somewhat) ensure ACL change propagated
        revoke_permissions(usernames[1], 'SELECT ROW', skip1, skip2)
        revoke_permissions(usernames[1], 'DESCRIBE SCHEMA', skip1, skip2)
        assert wait_for(get_is_revoked(client, skip1, skip2), timeout_seconds=timeout, step_seconds=1)
        client.stop()

        # Validate that query fails after revoke
        # (query won't notice anything before it has something to lookup)
        kikimr.ydb_client.query(f"""
            UPSERT INTO `{join_table}`
                (Data, Value)
            VALUES
                ("test_data4", "-Value-J");
        """)
        self.write_stream(["test_data4"], endpoint=endpoint)

        assert wait_for(query_is_suspended, timeout_seconds=timeout, step_seconds=1)

        # Validate query was resumed (and processed request) after re-grant
        kikimr.ydb_client.query(f"""
            UPSERT INTO `{join_table2}`
                (Data, Value)
            VALUES
                ("TEST_DATA4", "-VALUE-j");
        """)
        grant_permissions(usernames[1])
        assert wait_for(lambda: query_state()['Status'] == 'RUNNING', timeout_seconds=timeout, step_seconds=1)
        assert self.read_stream(1, topic_path=self.output_topic, endpoint=endpoint) == ["test_data4-Value-J-VALUE-j"]

        kikimr.ydb_client.query(f"""
            DROP STREAMING QUERY `{query_name}`;
        """)

    def test_streamlookup_join_backpressure(self, kikimr: Kikimr, entity_name: Callable[[str], str]) -> None:
        inp, out, endpoint = self.get_io_names(kikimr, "slj_backpressure", True, entity_name)
        table = entity_name("lookup")
        query = entity_name("slj")
        copies = 64
        data = "x" * 1024

        query_path = f"{kikimr.get_database_name()}/{query}"

        def transform_stats(execution_id):
            # The transform buffer records the bytes charged against free space even after
            # the rows have been consumed. Source and channel bytes don't measure this.
            stats = {}
            for node_id in counter_nodes(kikimr.cluster):
                # The dump's Type field can be empty. DqLookup counters identify
                # the lookup transform by query path, task and input index.
                counters = get_sensors(kikimr.cluster, node_id, "kqp")
                lookups = {
                    (labels["task_id"], labels["input"])
                    for labels in (sensor["labels"] for sensor in counters.data)
                    if labels.get("subsystem") == "DqLookup"
                    and labels.get("tx_id") == query_path
                    and labels.get("component") == "Lookup"
                }
                if not lookups:
                    continue
                url = monitoring_endpoint(kikimr.cluster, node_id) + "/actors/kqp_node"
                headers = {"Authorization": "root@builtin"}
                response = requests.get(url, headers=headers, timeout=5)
                response.raise_for_status()
                actors = set()
                for link in re.findall(r'href=["\']?([^"\'\s>]+)', response.text, re.IGNORECASE):
                    actors.update(parse_qs(urlsplit(unescape(link)).query).get("ca", []))
                for actor in actors:
                    response = requests.get(url, params={"ca": actor, "view": "dump"}, headers=headers, timeout=5)
                    response.raise_for_status()
                    transforms = response.text.partition("<h3>InputTransform</h3>")[2].partition("<h3>")[0]
                    for block in transforms.split("<h4>Input Transform Id: ")[1:]:
                        input_id, _, body = block.partition("</h4>")
                        prefix = body.partition("<br />")[0]
                        if f" CurrentExecutionId : {execution_id}. " not in prefix:
                            continue
                        task = re.search(r", task: (\d+)\.", prefix)
                        if not task or (task[1], input_id) not in lookups:
                            continue
                        fields = dict(re.findall(r"DqInputBuffer\.(Rows|Bytes):\s*(\d+)", block))
                        if int(fields.get("Rows", 0)):
                            stats[actor, input_id] = (int(fields["Rows"]), int(fields["Bytes"]))
            return stats

        run = kikimr.ydb_client.query
        run(f"CREATE TABLE `{table}` (K Uint64 NOT NULL, V String, PRIMARY KEY (K));")
        try:
            run(f'UPSERT INTO `{table}` (K, V) VALUES ({copies}, "matched");')
            run(f"""
                CREATE STREAMING QUERY `{query}` AS DO BEGIN
                    $input = SELECT ListReplicate(Data, {copies}) AS items FROM {inp};
                    $keys = SELECT items, ListLength(items) AS K FROM $input;
                    INSERT INTO {out} (Data)
                    SELECT Unwrap(t.V || ListConcat(i.items))
                    FROM $keys AS i
                    LEFT JOIN /*+ streamlookup(FullscanLimit 0 MaxCachedRows 0) */
                        ANY `{table}` AS t ON i.K = t.K;
                END DO;
            """)
            try:
                self.wait_completed_checkpoints(kikimr, query)
                state = run(f"""
                    SELECT Ast, LastExecutionId FROM `.sys/streaming_queries`
                    WHERE Path = "{query_path}";
                """)[0].rows[0]
                assert "DqCnStreamLookup" in state["Ast"], state["Ast"]
                assert state["LastExecutionId"]
                self.write_stream([data], endpoint=endpoint)
                assert self.read_stream(1, endpoint=endpoint) == ["matched" + data * copies]

                stats = transform_stats(state["LastExecutionId"])
                assert sum(rows for rows, _ in stats.values()) == 1, stats
                assert sum(size for _, size in stats.values()) >= len(data) * copies, stats
            finally:
                run(f"DROP STREAMING QUERY `{query}`;")
        finally:
            run(f"DROP TABLE `{table}`;")

    @pytest.mark.parametrize("scenario", ["lru", "negative_ttl", "disabled"])
    def test_streamlookup_cache(self, kikimr: Kikimr, entity_name: Callable[[str], str], scenario: str) -> None:
        inp, out, endpoint = self.get_io_names(kikimr, "slj_cache", True, entity_name)
        table = entity_name("lookup")
        query = entity_name("slj")
        capacity = 0 if scenario == "disabled" else 2
        ttl = 10 if scenario == "negative_ttl" else 300
        run = kikimr.ydb_client.query

        def probe(key, value, reads):
            # One completed output per probe prevents batching from hiding cache misses.
            self.write_stream([key], endpoint=endpoint)
            assert self.read_stream(1, endpoint=endpoint) == [f"{key}:{value}"]
            totals = {}
            for node in counter_nodes(kikimr.cluster):
                counters = get_sensors(kikimr.cluster, node, "kqp").find_sensors(
                    labels={
                        "subsystem": "DqLookup",
                        "tx_id": f"{kikimr.get_database_name()}/{query}",
                        "component": "LookupSrc",
                    },
                    key_label="sensor",
                    combine=lambda a, b: a + b,
                )
                for name, count in counters.items():
                    totals[name] = totals.get(name, 0) + count
            assert totals["Keys"] == totals["Reqs"] == reads, (key, totals)
            assert totals.get("Fullscans", 0) == 0, totals

        run(f"CREATE TABLE `{table}` (K String NOT NULL, V String, PRIMARY KEY (K));")
        try:
            run(f'UPSERT INTO `{table}` (K, V) VALUES ("A", "one"), ("B", "two"), ("C", "three");')
            run(f"""
                CREATE STREAMING QUERY `{query}` AS DO BEGIN
                    $input = SELECT Data, IF(Data != "null", Data) AS K FROM {inp};
                    INSERT INTO {out} (Data)
                    SELECT i.Data || ":" || (t.V ?? "missing")
                    FROM $input AS i
                    LEFT JOIN /*+ streamlookup(FullscanLimit 0 MaxCachedRows {capacity} TTL {ttl}) */
                        ANY `{table}` AS t ON i.K = t.K;
                END DO;
            """)
            try:
                self.wait_completed_checkpoints(kikimr, query)
                if scenario == "lru":
                    probe("A", "one", 1)
                    probe("B", "two", 2)
                    probe("A", "one", 2)
                    probe("C", "three", 3)
                    probe("B", "two", 4)
                elif scenario == "negative_ttl":
                    probe("D", "missing", 1)
                    probe("D", "missing", 1)
                    run(f'UPSERT INTO `{table}` (K, V) VALUES ("D", "four");')
                    probe("D", "missing", 1)
                    time.sleep(ttl)
                    probe("D", "four", 2)
                else:
                    probe("A", "one", 1)
                    probe("A", "one", 2)
                    probe("null", "missing", 2)
                    probe("D", "missing", 3)
                    probe("D", "missing", 4)
            finally:
                run(f"DROP STREAMING QUERY `{query}`;")
        finally:
            run(f"DROP TABLE `{table}`;")
