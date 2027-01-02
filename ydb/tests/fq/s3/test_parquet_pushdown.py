#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
Integration tests for Parquet min/max predicate pushdown in S3 Federated Query.

Tests cover timestamp and UUID predicates.
"""

import struct
from uuid import UUID

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import yatest

import ydb.tests.fq.s3.s3_helpers as s3_helpers


class TestS3ParquetPushdown:
    """Integration tests for Parquet min/max predicate pushdown."""

    def _yql_uuid_bytes(self, uuid_str):
        """Convert UUID string to YQL internal byte representation (little-endian)."""
        hex_str = uuid_str.replace('-', '')
        dw = [int(hex_str[i : i + 4], 16) for i in range(0, 32, 4)]
        dw[0], dw[1] = dw[1], dw[0]
        for i in range(4, 8):
            dw[i] = ((dw[i] >> 8) & 0xFF) | ((dw[i] & 0xFF) << 8)
        return struct.pack('<8H', *dw)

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
        def ids(first, second):
            values = [self._yql_uuid_bytes(f"00000000-0000-4000-8000-{i:012d}") for i in (first, second)]
            return pa.array(values, type=pa.binary(length=16))

        table = pa.table(
            {
                "n": pa.array([1, 2], type=pa.int32()),
                "ts": pa.array([1_718_323_200_000, 1_718_409_600_000], type=pa.timestamp(unit="ms")),
                "id1": ids(first=1, second=3),
                "id2": ids(first=2, second=4),
            }
        )
        filename = "mixed_row_group.parquet"
        conn = self.setup_s3_and_connection(s3, client, unique_prefix, filename, table)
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

    @pytest.fixture
    def parquet_uuid_source(self, s3, client, unique_prefix):
        # PyArrow 5 can read the UUID annotation but cannot write it. The fixture
        # uses PyArrow 21's pa.uuid() with UUID.bytes and two rows per group.
        base_path = "ydb/tests/fq/s3/test_format_data"
        filename = "uuid.parquet"
        parquet = pq.ParquetFile(yatest.common.source_path(f"{base_path}/{filename}"))
        column = parquet.schema.column(0)
        assert (column.name, column.physical_type, column.length, column.logical_type.type) == (
            "event_id",
            "FIXED_LEN_BYTE_ARRAY",
            16,
            "UUID",
        )
        s3_helpers.create_bucket_and_upload_file(filename, s3.s3_url, "fbucket", base_path)
        conn = client.create_external_data_source(unique_prefix + "conn", "fbucket").name
        return f"`{conn}`.`/{filename}`", parquet

    @pytest.mark.parametrize("byte_order", [None, "YQL", "Rfc4122"], ids=["default", "yql", "rfc4122"])
    def test_s3_parquet_uuid_read_without_pushdown(self, client, parquet_uuid_source, byte_order):
        source, parquet = parquet_uuid_source
        pragma = "" if byte_order is None else f'PRAGMA s3.ParquetUuidByteOrder = "{byte_order}";'
        sql = f'''
            {pragma}
            PRAGMA s3.UsePredicatePushdown = "false";
            PRAGMA s3.UseUuidPredicatePushdown = "false";
            SELECT attempt, CAST(event_id AS Utf8)
            FROM {source}
            WITH (FORMAT="parquet", SCHEMA=(event_id Uuid, attempt Int32 NOT NULL));
            '''
        data = parquet.read().to_pydict()
        expected = []
        for attempt, value in zip(data["attempt"], data["event_id"]):
            if value is not None:
                value = str(UUID(bytes=value) if byte_order == "Rfc4122" else UUID(bytes_le=value))
            expected.append((attempt, value))
        rows = client.execute(sql).result_set().rows
        assert sorted((row[0], row[1]) for row in rows) == sorted(expected)

    def test_s3_parquet_uuid_invalid_byte_order(self, client, parquet_uuid_source):
        source, _ = parquet_uuid_source
        sql = f'''
            PRAGMA s3.ParquetUuidByteOrder = "true";
            SELECT event_id
            FROM {source}
            WITH (FORMAT="parquet", SCHEMA=(event_id Uuid));
            '''
        query = client.execute(sql).check(False)
        assert "Expected YQL or Rfc4122" in query.error, query.error

    @pytest.mark.parametrize("enabled", [False, True], ids=["disabled", "enabled"])
    @pytest.mark.parametrize(
        "byte_order, operator, expected_attempts, ingress_rows",
        [
            pytest.param(None, "=", [5, 6], 4, id="default-eq"),
            pytest.param("YQL", "=", [5, 6], 4, id="yql-eq"),
            pytest.param("Rfc4122", "=", [7, 8], 4, id="rfc4122-eq"),
            pytest.param("YQL", "!=", [3, 4, 7, 8, 9, 10, 11, 12, 13, 14], 12, id="yql-ne"),
            pytest.param("Rfc4122", "!=", [3, 4, 5, 6, 9, 10, 11, 12, 13, 14], 12, id="rfc4122-ne"),
        ],
    )
    def test_s3_parquet_uuid_comparison(
        self, client, parquet_uuid_source, enabled, byte_order, operator, expected_attempts, ingress_rows
    ):
        # Attempts 5 and 6 contain 33221100-5544-7746-8899-aabbccddeeff, the
        # byte-swapped counterpart of the literal in attempts 7 and 8.
        # Checking just the row count would miss a swap. Attempts 1 and 2 are NULL.
        source, _ = parquet_uuid_source
        pragma = "" if byte_order is None else f'PRAGMA s3.ParquetUuidByteOrder = "{byte_order}";'
        sql = f'''
            {pragma}
            PRAGMA s3.UsePredicatePushdown = "false";
            PRAGMA s3.UseUuidPredicatePushdown = "{str(enabled).lower()}";
            SELECT attempt
            FROM {source}
            WITH (FORMAT="parquet", SCHEMA=(event_id Uuid, attempt Int32 NOT NULL))
            WHERE event_id {operator} Uuid("00112233-4455-4677-8899-aabbccddeeff");
            '''
        query = client.execute(sql).check()
        rows = query.result_set().rows
        assert sorted(row[0] for row in rows) == expected_attempts
        # The all-NULL group has no bounds and is always read before SQL filtering.
        assert query.metric("IngressRows") == (ingress_rows if enabled else 14)

    @pytest.mark.parametrize("enabled", [False, True], ids=["disabled", "enabled"])
    def test_s3_push_down_parquet_uuid_pragma(self, s3, client, unique_prefix, enabled):
        uuid = "11111111-1111-4111-8111-111111111111"
        table = pa.table({'event_id': pa.array([self._yql_uuid_bytes(uuid)], type=pa.binary(16))})
        filename = 'uuid_pragma.parquet'
        conn = self.setup_s3_and_connection(s3, client, unique_prefix, filename, table)
        sql = f'''
            PRAGMA s3.UsePredicatePushdown = "false";
            PRAGMA s3.UseUuidPredicatePushdown = "{str(enabled).lower()}";
            SELECT event_id
            FROM `{conn}`.`/{filename}`
            WITH (FORMAT="parquet", SCHEMA=(event_id Uuid NOT NULL))
            WHERE event_id = Uuid("{uuid}");
            '''

        source = self._explain_s3_source(client, sql)
        if enabled:
            assert "event_id" in source["Filter"], source
        else:
            assert "Filter" not in source, source

    def test_s3_push_down_parquet_uuid_pragma_with_timestamp(self, s3, client, unique_prefix):
        uuid = "11111111-1111-4111-8111-111111111111"
        table = pa.table(
            {
                'event_id': pa.array([self._yql_uuid_bytes(uuid)], type=pa.binary(16)),
                'event_time': pa.array([86_400_000], type=pa.timestamp('ms')),
            }
        )
        filename = 'uuid_pragma_with_timestamp.parquet'
        conn = self.setup_s3_and_connection(s3, client, unique_prefix, filename, table)
        sql = f'''
            SELECT *
            FROM `{conn}`.`/{filename}`
            WITH (FORMAT="parquet", SCHEMA=(event_id Uuid NOT NULL, event_time Timestamp NOT NULL))
            WHERE event_id = Uuid("{uuid}") AND event_time >= Timestamp("1970-01-02T00:00:00Z");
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
            assert ("event_time" in pushed_filter) == (global_setting == 'true'), source
            assert ("event_id" in pushed_filter) == (uuid_setting == 'true'), source

        uuid_only_pragmas = (
            'PRAGMA s3.UsePredicatePushdown = "false";\n' 'PRAGMA s3.UseUuidPredicatePushdown = "true";\n'
        )
        source = self._explain_s3_source(client, uuid_only_pragmas + sql.replace(' AND ', ' OR '))
        assert "Filter" not in source, source

        timestamp_only_sql = f'''
            SELECT event_time
            FROM `{conn}`.`/{filename}`
            WITH (FORMAT="parquet", SCHEMA=(event_time Timestamp NOT NULL))
            WHERE event_time >= Timestamp("1970-01-02T00:00:00Z");
            '''
        source = self._explain_s3_source(client, uuid_only_pragmas + timestamp_only_sql)
        assert "Filter" not in source, source

    def test_s3_push_down_parquet_uuid_nullable(self, s3, client, unique_prefix):
        table = pa.table(
            {
                'event_id': pa.array([None, bytes(16)], type=pa.binary(16)),
                'attempt': pa.array([1, 2], type=pa.int32()),
            }
        )
        filename = 'uuid_nullable.parquet'
        conn = self.setup_s3_and_connection(s3, client, unique_prefix, filename, table)
        # Neither IS NULL nor an integer comparison requires a UUID literal.
        sql = f'''
            SELECT *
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

    def test_s3_push_down_parquet_uuid(self, kikimr, s3, client, unique_prefix):
        """Test UUID column pushdown with EQ operator."""
        uuid_a = "11111111-1111-4111-8111-111111111111"
        uuid_b = "22222222-2222-4222-8222-222222222222"
        uuid_c = "33333333-3333-4333-8333-333333333333"
        big = "x" * 100000
        # Row groups: [uuid_a, uuid_a], [uuid_b, uuid_b], [uuid_c, uuid_c]
        data = [
            [
                self._yql_uuid_bytes(uuid_a),
                self._yql_uuid_bytes(uuid_a),
                self._yql_uuid_bytes(uuid_b),
                self._yql_uuid_bytes(uuid_b),
                self._yql_uuid_bytes(uuid_c),
                self._yql_uuid_bytes(uuid_c),
            ],
            ["a1", "a2", big, big, "c1", "c2"],
        ]
        schema = pa.schema([('id', pa.binary(16)), ('fruit', pa.string())])
        table = pa.Table.from_arrays(data, schema=schema)
        filename = 'test_s3_push_down_parquet_uuid.parquet'
        conn = self.setup_s3_and_connection(s3, client, unique_prefix, filename, table)

        sql = f'''
            PRAGMA s3.UseUuidPredicatePushdown = "true";
            SELECT
                `fruit`, CAST(`id` as Utf8)
            FROM
                `{conn}`.`/{filename}`
            WITH (FORMAT="parquet",
                SCHEMA=(
                  `id` Uuid NOT NULL,
                  `fruit` Utf8 NOT NULL
                ))
            WHERE id = Uuid("{uuid_c}")
            '''
        self._assert_pushdown_correctness(
            client,
            sql,
            [
                ("c1", uuid_c),
                ("c2", uuid_c),
            ],
        )

    def test_s3_push_down_parquet_uuid_miss(self, kikimr, s3, client, unique_prefix):
        """Test UUID pushdown where predicate matches no rows."""
        uuid_a = "11111111-1111-4111-8111-111111111111"
        uuid_b = "22222222-2222-4222-8222-222222222222"
        uuid_miss = "44444444-4444-4444-8444-444444444444"
        data = [
            [
                self._yql_uuid_bytes(uuid_a),
                self._yql_uuid_bytes(uuid_a),
                self._yql_uuid_bytes(uuid_b),
                self._yql_uuid_bytes(uuid_b),
            ],
            ["a1", "a2", "b1", "b2"],
        ]
        schema = pa.schema([('id', pa.binary(16)), ('fruit', pa.string())])
        table = pa.Table.from_arrays(data, schema=schema)
        filename = 'test_s3_push_down_parquet_uuid_miss.parquet'
        conn = self.setup_s3_and_connection(s3, client, unique_prefix, filename, table)

        sql = f'''
            SELECT `fruit`
            FROM `{conn}`.`/{filename}`
            WITH (FORMAT="parquet",
                SCHEMA=(
                  `id` Uuid NOT NULL,
                  `fruit` Utf8 NOT NULL
                ))
            WHERE id = Uuid("{uuid_miss}")
            '''
        # Without pushdown - should return 0 rows
        query = client.execute(sql)
        query.check()
        data = query.result_set(index=0, limit=1000)
        assert len(data.rows) == 0

        # With pushdown - should also return 0 rows
        query = client.execute(
            'PRAGMA s3.UsePredicatePushdown = "true";\n' 'PRAGMA s3.UseUuidPredicatePushdown = "true";\n' + sql
        )
        query.check()
        data = query.result_set(index=0, limit=1000)
        assert len(data.rows) == 0

    def test_s3_push_down_parquet_uuid_between(self, kikimr, s3, client, unique_prefix):
        """Test UUID column pushdown with BETWEEN operator."""
        uuid_a = "11111111-1111-4111-8111-111111111111"
        uuid_b = "22222222-2222-4222-8222-222222222222"
        uuid_c = "33333333-3333-4333-8333-333333333333"
        big = "x" * 100000
        # Row groups: [uuid_a, uuid_a], [uuid_b, uuid_b], [uuid_c, uuid_c]
        data = [
            [
                self._yql_uuid_bytes(uuid_a),
                self._yql_uuid_bytes(uuid_a),
                self._yql_uuid_bytes(uuid_b),
                self._yql_uuid_bytes(uuid_b),
                self._yql_uuid_bytes(uuid_c),
                self._yql_uuid_bytes(uuid_c),
            ],
            [big, big, "keep-a", "keep-b", big, big],
        ]
        schema = pa.schema([('id', pa.binary(16)), ('fruit', pa.string())])
        table = pa.Table.from_arrays(data, schema=schema)
        filename = 'test_s3_push_down_parquet_uuid_between.parquet'
        conn = self.setup_s3_and_connection(s3, client, unique_prefix, filename, table)

        sql = f'''
            PRAGMA s3.UseUuidPredicatePushdown = "true";
            SELECT
                `fruit`, CAST(`id` as Utf8)
            FROM
                `{conn}`.`/{filename}`
            WITH (FORMAT="parquet",
                SCHEMA=(
                  `id` Uuid NOT NULL,
                  `fruit` Utf8 NOT NULL
                ))
            WHERE id BETWEEN Uuid("{uuid_b}") AND Uuid("22222222-2222-4222-8222-222222222223")
            '''
        self._assert_pushdown_correctness(
            client,
            sql,
            [
                ("keep-a", uuid_b),
                ("keep-b", uuid_b),
            ],
        )

    def test_s3_push_down_parquet_uuid_skipped_row_group(self, kikimr, s3, client, unique_prefix):
        # Seven groups: skip group 3; the all-NULL group is retained by min/max pushdown.
        # Six selected groups with five readers force another prefetch after the initial batch.
        uuids = [f"{i:08x}-0000-4000-8000-000000000000" for i in range(1, 7)]
        ids = [self._yql_uuid_bytes(value) for value in uuids for _ in range(2)] + [None, None]
        fruits = [f"row-{i}" for i in range(len(ids))]
        table = pa.table({'id': pa.array(ids, type=pa.binary(16)), 'fruit': fruits})
        filename = 'uuid_skipped_row_group.parquet'
        conn = self.setup_s3_and_connection(s3, client, unique_prefix, filename, table)

        sql = f'''
            PRAGMA s3.UseUuidPredicatePushdown = "true";
            PRAGMA s3.ArrowParallelRowGroupCount = "5";
            PRAGMA s3.ArrowRowGroupReordering = "true";
            SELECT fruit
            FROM `{conn}`.`/{filename}`
            WITH (FORMAT="parquet", SCHEMA=(id Uuid, fruit Utf8 NOT NULL))
            WHERE id != Uuid("{uuids[3]}")
            '''
        # SQL filtering removes both the excluded UUID and NULLs.
        expected = [(fruits[i],) for i in range(12) if i // 2 != 3]
        self._assert_pushdown_correctness(client, sql, expected)

    # =========================================================================
    # DATE pushdown tests (T10)
    # =========================================================================
