#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
Integration tests for Parquet min/max predicate pushdown in S3 Federated Query.

Tests cover timestamp and UUID predicates.
"""

from uuid import UUID

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import yatest

import ydb.tests.fq.s3.s3_helpers as s3_helpers

UUID_TARGET = "00112233-4455-4677-8899-aabbccddeeff"


class TestS3ParquetPushdown:
    """Integration tests for Parquet min/max predicate pushdown."""

    def _upload_uuid_fixture(self, s3, client, unique_prefix, filename, uuid_columns):
        # PyArrow 5 reads UUID annotations but cannot write them. See test_format_data/generate_uuid_parquet.py.
        base_path = "ydb/tests/fq/s3/test_format_data"
        metadata = pq.read_metadata(yatest.common.source_path(f"{base_path}/{filename}"))
        for name in uuid_columns:
            index = metadata.schema.names.index(name)
            column = metadata.schema.column(index)
            assert (column.physical_type, column.length, column.logical_type.type) == (
                "FIXED_LEN_BYTE_ARRAY",
                16,
                "UUID",
            )
            for i in range(metadata.num_row_groups):
                group = metadata.row_group(i)
                stats = group.column(index).statistics
                assert stats is not None and (stats.has_min_max or stats.null_count == group.num_rows), (name, i)
        s3_helpers.create_bucket_and_upload_file(filename, s3.s3_url, "fbucket", base_path)
        return client.create_external_data_source(unique_prefix + "conn", "fbucket").name

    def setup_s3_and_connection(self, s3, client, unique_prefix, filename, table):
        """Create S3 bucket, upload parquet file, and create storage connection."""
        pq.write_table(table, yatest.common.work_path(filename), row_group_size=2)
        s3_helpers.create_bucket_and_upload_file(filename, s3.s3_url, "fbucket", yatest.common.work_path())
        return client.create_external_data_source(unique_prefix + "conn", "fbucket").name

    def _assert_pushdown_correctness(self, client, sql, expected_rows, column_names=None):
        """
        Run SQL with predicate pushdown, verify results are correct.
        Note: IngressBytes assertion is omitted because the metric is unreliable
        for small test files. Unit tests verify the pushdown logic.
        """
        sql_with_pushdown = 'pragma s3.UsePredicatePushdown = "true";\n' + sql
        query = client.execute(sql_with_pushdown)
        query.check()
        data = query.result_set(index=0, limit=1000)
        rows_with = [tuple(row[i] for i in range(len(row))) for row in data.rows]
        assert sorted(rows_with) == sorted(expected_rows), f"With pushdown: {rows_with}"

    def _explain_s3_source(self, client, sql):
        plan = client.execute(sql, explain=True).check().statistics
        source_ops = []
        nodes = [plan["Plan"]]
        while nodes:
            node = nodes.pop()
            nodes.extend(node.get("Plans", []))
            source_ops.extend(op for op in node.get("Operators", []) if op.get("SourceType") == "s3")
        assert len(source_ops) == 1, plan
        return source_ops[0]

    @pytest.mark.parametrize(
        "predicate, pushed_columns",
        [
            pytest.param('COALESCE(ts != Timestamp("2024-06-14T00:00:00Z"), false)', ("ts",), id="timestamp_ne"),
            pytest.param('COALESCE(Timestamp("2024-06-14T00:00:00Z") != ts, false)', ("ts",), id="reversed_ne"),
            pytest.param(
                'NOT (id1 = Uuid("00000000-0000-4000-8000-000000000001") '
                'AND id2 = Uuid("00000000-0000-4000-8000-000000000002"))',
                ("id1", "id2"),
                id="not_and",
            ),
            pytest.param(
                'id1 = Uuid("00000000-0000-4000-8000-000000000003") '
                'AND COALESCE(ts != Timestamp("2024-06-14T00:00:00Z"), false)',
                ("ts",),
                id="partial",
            ),
        ],
    )
    def test_s3_push_down_parquet_mixed_row_group(self, s3, client, unique_prefix, predicate, pushed_columns):
        filename = "uuid_mixed.parquet"
        conn = self._upload_uuid_fixture(s3, client, unique_prefix, filename, ("id1", "id2"))
        for enabled in (False, True):
            uuid_enabled = enabled and "id1" in pushed_columns
            sql = f'''
                PRAGMA s3.UsePredicatePushdown = "{str(enabled).lower()}";
                PRAGMA s3.UseUuidPredicatePushdown = "{str(uuid_enabled).lower()}";
                SELECT n
                FROM `{conn}`.`/{filename}`
                WITH (FORMAT="parquet", SCHEMA=(n Int32 NOT NULL, ts Timestamp, id1 Uuid NOT NULL, id2 Uuid NOT NULL))
                WHERE {predicate};
                '''
            source = self._explain_s3_source(client, sql)
            for name in ("ts", "id1", "id2"):
                assert (name in source.get("Filter", "")) == (enabled and name in pushed_columns), source

            rows = client.execute(sql).result_set().rows
            assert [row[0] for row in rows] == [2], sql

    # =========================================================================
    # UUID pushdown tests
    # =========================================================================

    @pytest.mark.parametrize("enabled", [False, True], ids=["disabled", "enabled"])
    def test_s3_push_down_parquet_uuid_pragma(self, s3, client, unique_prefix, enabled):
        filename = "uuid.parquet"
        conn = self._upload_uuid_fixture(s3, client, unique_prefix, filename, ("event_id",))
        sql = f'''
            PRAGMA s3.UsePredicatePushdown = "false";
            PRAGMA s3.UseUuidPredicatePushdown = "{str(enabled).lower()}";
            SELECT CAST(event_id AS Utf8)
            FROM `{conn}`.`/{filename}`
            WITH (FORMAT="parquet", SCHEMA=(event_id Uuid))
            WHERE event_id = Uuid("{UUID_TARGET}");
            '''

        source = self._explain_s3_source(client, sql)
        if enabled:
            assert "event_id" in source["Filter"], source
        else:
            assert "Filter" not in source, source
        rows = client.execute(sql).result_set().rows
        assert [row[0] for row in rows] == [UUID_TARGET, UUID_TARGET]

    def test_s3_push_down_parquet_uuid_pragma_with_timestamp(self, s3, client, unique_prefix):
        filename = "uuid_mixed.parquet"
        conn = self._upload_uuid_fixture(s3, client, unique_prefix, filename, ("id1", "id2"))
        sql = f'''
            SELECT *
            FROM `{conn}`.`/{filename}`
            WITH (FORMAT="parquet", SCHEMA=(id1 Uuid NOT NULL, ts Timestamp NOT NULL))
            WHERE id1 = Uuid("00000000-0000-4000-8000-000000000001") AND ts >= Timestamp("1970-01-02T00:00:00Z");
            '''

        for global_setting, uuid_setting in (
            ('true', None),
            ('true', 'false'),
            ('true', 'true'),
            ('false', 'true'),
            ('false', 'false'),
        ):
            pragmas = f'PRAGMA s3.UsePredicatePushdown = "{global_setting}";\n'
            if uuid_setting is not None:
                pragmas += f'PRAGMA s3.UseUuidPredicatePushdown = "{uuid_setting}";\n'
            source = self._explain_s3_source(client, pragmas + sql)
            pushed_filter = source.get("Filter", "")
            assert ("ts" in pushed_filter) == (global_setting == 'true'), source
            assert ("id1" in pushed_filter) == (uuid_setting == 'true'), source

        uuid_only_pragmas = (
            'PRAGMA s3.UsePredicatePushdown = "false";\n' 'PRAGMA s3.UseUuidPredicatePushdown = "true";\n'
        )
        source = self._explain_s3_source(client, uuid_only_pragmas + sql.replace(' AND ', ' OR '))
        assert "Filter" not in source, source

        timestamp_only_sql = f'''
            SELECT ts
            FROM `{conn}`.`/{filename}`
            WITH (FORMAT="parquet", SCHEMA=(ts Timestamp NOT NULL))
            WHERE ts >= Timestamp("1970-01-02T00:00:00Z");
            '''
        source = self._explain_s3_source(client, uuid_only_pragmas + timestamp_only_sql)
        assert "Filter" not in source, source

    def test_s3_push_down_parquet_uuid_nullable(self, s3, client, unique_prefix):
        filename = "uuid.parquet"
        conn = self._upload_uuid_fixture(s3, client, unique_prefix, filename, ("event_id",))
        # Neither IS NULL nor an integer comparison requires a UUID literal.
        sql = f'''
            SELECT attempt
            FROM `{conn}`.`/{filename}`
            WITH (FORMAT="parquet", SCHEMA=(event_id Uuid, attempt Int32 NOT NULL))
            WHERE event_id IS NULL AND attempt = 1;
            '''

        for general, uuid in (('true', 'false'), ('false', 'true')):
            pragmas = (
                f'PRAGMA s3.UsePredicatePushdown = "{general}";\n' f'PRAGMA s3.UseUuidPredicatePushdown = "{uuid}";\n'
            )
            source = self._explain_s3_source(client, pragmas + sql)
            assert ("event_id" in source["Filter"]) == (uuid == 'true'), source
            assert ("attempt" in source["Filter"]) == (general == 'true'), source

            rows = client.execute(pragmas + sql).result_set().rows
            assert [row[0] for row in rows] == [1]

    @pytest.mark.parametrize(
        "predicate, expected, ingress_rows",
        [
            pytest.param(f'event_id = Uuid("{UUID_TARGET}")', [7, 8], 4, id="eq"),
            pytest.param('event_id = Uuid("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee")', [], 2, id="miss"),
            pytest.param(
                f'event_id != Uuid("{UUID_TARGET}")',
                [3, 4, 5, 6, 9, 10, 11, 12, 13, 14],
                12,
                id="ne",
            ),
            pytest.param(
                f'event_id BETWEEN Uuid("{UUID_TARGET}") AND Uuid("00112233-4455-4677-8899-aabbccddef00")',
                [7, 8],
                14,
                id="between",
            ),
        ],
    )
    def test_s3_push_down_parquet_uuid(self, s3, client, unique_prefix, predicate, expected, ingress_rows):
        # Seven two-row groups. The all-NULL group has no bounds and is always read.
        # Only group 3 matches UUID_TARGET. Group 2 contains its byte-swapped counterpart.
        filename = "uuid.parquet"
        conn = self._upload_uuid_fixture(s3, client, unique_prefix, filename, ("event_id",))
        for enabled in (False, True):
            sql = f'''
                PRAGMA s3.UsePredicatePushdown = "false";
                PRAGMA s3.UseUuidPredicatePushdown = "{str(enabled).lower()}";
                PRAGMA s3.ArrowParallelRowGroupCount = "5";
                PRAGMA s3.ArrowRowGroupReordering = "true";
                SELECT attempt
                FROM `{conn}`.`/{filename}`
                WITH (FORMAT="parquet", SCHEMA=(event_id Uuid, attempt Int32 NOT NULL))
                WHERE {predicate};
                '''
            query = client.execute(sql).check()
            rows = query.result_set().rows
            assert sorted(row[0] for row in rows) == expected, sql
            assert query.metric("IngressRows") == (ingress_rows if enabled else 14), sql

    def test_s3_push_down_parquet_uuid_unannotated_reads_all_groups(self, s3, client, unique_prefix):
        # Legacy files store YQL bytes without a logical type. Both groups must be read.
        values = [UUID(UUID_TARGET).bytes_le] * 2 + [bytes(16)] * 2
        table = pa.table({"event_id": pa.array(values, type=pa.binary(16))})
        filename = "uuid_unannotated.parquet"
        conn = self.setup_s3_and_connection(s3, client, unique_prefix, filename, table)
        metadata = pq.read_metadata(yatest.common.work_path(filename))
        assert metadata.schema.column(0).logical_type.type == "NONE"
        assert metadata.num_row_groups == 2
        assert all(metadata.row_group(i).column(0).statistics.has_min_max for i in range(2))
        sql = f'''
            PRAGMA s3.UsePredicatePushdown = "true";
            PRAGMA s3.UseUuidPredicatePushdown = "true";
            SELECT CAST(event_id AS Utf8)
            FROM `{conn}`.`/{filename}`
            WITH (FORMAT="parquet", SCHEMA=(event_id Uuid NOT NULL))
            WHERE event_id = Uuid("{UUID_TARGET}");
        '''
        # The optimizer sees Uuid in the SQL schema. The reader must ignore the unannotated file's bounds.
        source = self._explain_s3_source(client, sql)
        assert "event_id" in source["Filter"], source
        query = client.execute(sql).check()
        assert [row[0] for row in query.result_set().rows] == [UUID_TARGET, UUID_TARGET]
        assert query.metric("IngressRows") == metadata.num_rows

    def test_s3_push_down_parquet_skipped_row_group(self, kikimr, s3, client, unique_prefix):
        # Six timestamp groups, one skipped by min/max, plus an all-NULL group.
        # Five parallel readers must prefetch the sixth selected group afterwards.
        timestamps = [day * 86_400_000 for day in range(6) for _ in range(2)] + [None, None]
        fruits = [f"row-{i}" for i in range(len(timestamps))]
        table = pa.table(
            {
                'ts': pa.array(timestamps, type=pa.timestamp('ms')),
                'fruit': fruits,
            }
        )
        filename = 'skipped_row_group.parquet'
        conn = self.setup_s3_and_connection(s3, client, unique_prefix, filename, table)

        sql = f'''
            PRAGMA s3.ArrowParallelRowGroupCount = "5";
            PRAGMA s3.ArrowRowGroupReordering = "true";
            SELECT fruit
            FROM `{conn}`.`/{filename}`
            WITH (FORMAT="parquet", SCHEMA=(ts Timestamp, fruit Utf8 NOT NULL))
            WHERE ts != Timestamp("1970-01-04T00:00:00Z")
            '''
        # SQL filtering removes both the excluded timestamp group and NULLs.
        expected = [(fruits[i],) for i in range(12) if i // 2 != 3]
        self._assert_pushdown_correctness(client, sql, expected)

    # =========================================================================
    # DATE pushdown tests (T10)
    # =========================================================================
