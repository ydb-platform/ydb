# -*- coding: utf-8 -*-
from ydb.tests.functional.ydb_cli.ydb_cli_helpers import BaseCliTestWithDatabase, ydb_bin

import pytest
import json
import logging
import os
import pty
import pexpect
import re
import pyarrow as pa
import pyarrow.parquet as pq
import yaml

import yatest

logger = logging.getLogger(__name__)

DATA = {}
DATA_ARRAY = {}
DATA_ARRAY_BAD_HEADER = {}
DATA_END_LINES = {}
DATA_EXCESS = {}

DATA["csv"] = """key,id,value
1,1111,"one"
2,2222,"two"
3,3333,"three"
5,5555,"five"
7,7777,"seven"
"""

DATA_EXCESS["csv"] = """key,id,value,excess
1,1111,"one",1
2,2222,"two",1
3,3333,"three",1
5,5555,"five",1
7,7777,"seven",1
"""

DATA_ARRAY["csv"] = ["""key,id,value
1,1111,"one"
2,2222,"two"
3,3333,"three"
5,5555,"five"
7,7777,"seven"
""", """key,id,value
11,1111,"one"
22,2222,"two"
33,3333,"three"
55,5555,"five"
77,7777,"seven"
""", """key,id,value
111,1111,"one"
222,2222,"two"
333,3333,"three"
555,5555,"five"
777,7777,"seven"
""", """key,id,value
1111,1111,"one"
2222,2222,"two"
3333,3333,"three"
5555,5555,"five"
7777,7777,"seven"
"""]

DATA_ARRAY_BAD_HEADER["csv"] = [data.replace("key,id,value", "a,b,c", 1) for data in DATA_ARRAY["csv"]]

DATA_END_LINES["csv"] = DATA["csv"].replace("\n", ",\n")

DATA["tsv"] = DATA["csv"].replace(',', '\t')
DATA_EXCESS["tsv"] = DATA_EXCESS["csv"].replace(',', '\t')

DATA_ARRAY["tsv"] = list(map(lambda s: s.replace(',', '\t'), DATA_ARRAY["csv"]))
DATA_ARRAY_BAD_HEADER["tsv"] = [data.replace("key\tid\tvalue", "a\tb\tc", 1) for data in DATA_ARRAY["tsv"]]

DATA_END_LINES["tsv"] = DATA["tsv"].replace('\n', '\t\n')

DATA["json"] = """{"key":1,"id":1111,"value":"one"}
{"key":2,"id":2222,"value":"two"}
{"key":3,"id":3333,"value":"three"}
{"key":5,"id":5555,"value":"five"}
{"key":7,"id":7777,"value":"seven"}
"""

DATA_EXCESS["json"] = """{"key":1,"id":1111,"value":"one","excess":1}
{"key":2,"id":2222,"value":"two","excess":1}
{"key":3,"id":3333,"value":"three","excess":1}
{"key":5,"id":5555,"value":"five","excess":1}
{"key":7,"id":7777,"value":"seven","excess":1}
"""

DATA_ARRAY["json"] = ["""{"key":1,"id":1111,"value":"one"}
{"key":2,"id":2222,"value":"two"}
{"key":3,"id":3333,"value":"three"}
{"key":5,"id":5555,"value":"five"}
{"key":7,"id":7777,"value":"seven"}
""", """{"key":11,"id":1111,"value":"one"}
{"key":22,"id":2222,"value":"two"}
{"key":33,"id":3333,"value":"three"}
{"key":55,"id":5555,"value":"five"}
{"key":77,"id":7777,"value":"seven"}
""", """{"key":111,"id":1111,"value":"one"}
{"key":222,"id":2222,"value":"two"}
{"key":333,"id":3333,"value":"three"}
{"key":555,"id":5555,"value":"five"}
{"key":667,"id":7777,"value":"seven"}
""", """{"key":1111,"id":1111,"value":"one"}
{"key":2222,"id":2222,"value":"two"}
{"key":3333,"id":3333,"value":"three"}
{"key":5555,"id":5555,"value":"five"}
{"key":7777,"id":7777,"value":"seven"}
"""]

FILES_COUNT = 3
DATASET_SIZE = 100000

ARRAYS = [pa.array([1, 2, 3, 5, 7], type=pa.uint32()), pa.array([1111, 2222, 3333, 5555, 7777], type=pa.uint64()), pa.array(["one", "two", "three", "five", "seven"], type=pa.string())]
ARRAY_NAMES = ['key', 'id', 'value']
DATA_PARQUET = pa.Table.from_arrays(ARRAYS, names=ARRAY_NAMES)

ALL_PARAMS = [("csv", []), ("csv", ["--newline-delimited"]), ("tsv", []), ("tsv", ["--newline-delimited"]), ("json", [])]
ONLY_CSV_TSV_PARAMS = [("csv", []), ("csv", ["--newline-delimited"]), ("tsv", []), ("tsv", ["--newline-delimited"])]

BOM_UTF8 = b'\xEF\xBB\xBF'


def create_table(session, path, table_type):
    partition_by = ""
    if table_type == "column":
        partition_by = "PARTITION BY HASH(key)"
    query = \
        """
        CREATE TABLE `{}` (
            key Uint32 NOT NULL,
            id Uint64,
            value Utf8,
            PRIMARY KEY(key)
        )
        {}
        WITH (
            STORE = {}
        )
        """.format(path, partition_by, table_type)
    session.execute_scheme(query)


def test_tools_infer_csv_quotes_identifiers(tmp_path):
    csv_path = tmp_path / "input.csv"
    csv_path.write_text("1,2\n3,4\n")
    result = yatest.common.execute([
        ydb_bin(), "tools", "infer", "csv", str(csv_path),
        "--columns", "key\az,qty", "--path", "sales??2026\\`archive\\",
    ])
    ddl = result.std_out.decode("utf-8")
    assert r"CREATE TABLE `sales??2026\x5C``archive\x5C`" in ddl
    assert r"`key\az` Int64 NOT NULL" in ddl
    assert r"PRIMARY KEY (`key\az`)" in ddl


class BaseImportTest(BaseCliTestWithDatabase):
    def _read_imported_rows(self):
        query = f"SELECT `key`, `id`, `value` FROM `{self.table_path}` ORDER BY `key`"
        result = self.execute_ydb_cli_command(["sql", "-s", query, "--format", "json-unicode-array"])
        return json.loads(result.stdout)


@pytest.mark.parametrize("table_type", ["row", "column"])
class TestImpex(BaseImportTest):

    @classmethod
    def setup_class(cls):
        super().setup_class()
        cls.session = cls.driver.table_client.session().create()

    def init_test(self, tmp_path, table_type, name):
        self.tmp_path = tmp_path
        self.table_type = table_type
        self.table_path = self.root_dir + "/" + name
        create_table(self.session, self.table_path, self.table_type)

    def write_array_to_files(self, arr, ftype):
        for i in range(len(arr)):
            with (self.tmp_path / "tempinput{}.{}".format(i, ftype)).open("w") as f:
                f.writelines(arr[i])

    @staticmethod
    def get_header_flag(ftype):
        if ftype == "csv" or ftype == "tsv":
            return ["--header"]
        return []

    @staticmethod
    def get_header(ftype):
        if ftype == "csv":
            return "key,id,value\n"
        if ftype == "tsv":
            return "key\tid\tvalue\n"
        return ""

    @staticmethod
    def get_row_in_format(ftype, key, id, value):
        if ftype == "csv":
            return '{},{},"{}"\n'.format(key, id, value)
        if ftype == "tsv":
            return '{}\t{}\t"{}"\n'.format(key, id, value)
        if ftype == "json":
            return '{' + '"key": {}, "id": {}, "value":"{}"'.format(key, id, value) + '}\n'
        raise RuntimeError("Not supported format used")

    def gen_dataset(self, rows, files, ftype):
        id_set = [10, 200, 300, 400, 500, 600, 700, 800, 900, 1000, 1100, 1200]
        value_set = ["", "aaaaaaaaaa", "bbbbbbbbbb", "ccccccccc", "ddddddd", "eeeeeeeee", "fffffffff"]
        for i in range(files):
            with (self.tmp_path / "tempinput{}.{}".format(i, ftype)).open("w") as f:
                f.write(TestImpex.get_header(ftype))
                for key in range(i * rows, (i + 1) * rows):
                    f.write(TestImpex.get_row_in_format(ftype, key, id_set[key % len(id_set)], value_set[key % len(value_set)]))

    def write_data_to_tmp_file(self, path, add_bom, data):
        if add_bom:
            with path.open("wb") as f:
                f.write(BOM_UTF8 + data.encode('utf-8'))
        else:
            with path.open("w") as f:
                f.writelines(data)

    def run_import(self, ftype, data, additional_args=[], add_bom=False, threads=2, verbose=False):
        path = self.tmp_path / "tempinput.{}".format(ftype)
        self.write_data_to_tmp_file(path, add_bom, data)
        thread_args = ["--threads", str(threads)] if threads is not None else []
        args = ["-v"] if verbose else []
        args += ["import", "file", ftype, "-p", self.table_path, "-i", str(path)]
        return self.execute_ydb_cli_command(args + self.get_header_flag(ftype) + thread_args + additional_args)

    def run_import_from_stdin(self, ftype, data, additional_args=[], add_bom=False, env=None):
        path = self.tmp_path / "tempinput.{}".format(ftype)
        self.write_data_to_tmp_file(path, add_bom, data)
        with (path).open("r") as f:
            self.execute_ydb_cli_command(["import", "file", ftype, "-p", self.table_path, "--threads", "2"] + self.get_header_flag(ftype) + additional_args, stdin=f, env=env)

    def run_import_multiple_files(self, ftype, files_count, additional_args=[]):
        args = ["import", "file", ftype, "-p", self.table_path, "--threads", "2"] + self.get_header_flag(ftype) + additional_args
        for i in range(files_count):
            args.append(str(self.tmp_path / "tempinput{}.{}".format(i, ftype)))
        self.execute_ydb_cli_command(args)

    def run_import_multiple_files_and_stdin(self, ftype, files_count, additional_args=[]):
        args = ["import", "file", ftype, "-p", self.table_path, "--threads", "2"] + self.get_header_flag(ftype) + additional_args
        for i in range(1, files_count):
            args.append(str(self.tmp_path / "tempinput{}.{}".format(i, ftype)))
        with (self.tmp_path / "tempinput0.{}".format(ftype)).open("r") as f:
            self.execute_ydb_cli_command(args, stdin=f)

    def run_export(self, format):
        if format == "json":
            format = "json-unicode"
        query = "SELECT `key`, `id`, `value` FROM `{}` ORDER BY `key`".format(self.table_path)
        output_file_name = str(self.tmp_path / "result.output")
        with open(os.devnull, "rb") as stdin:
            self.execute_ydb_cli_command(
                ["table", "query", "execute", "-q", query, "-t", "scan", "--format", format],
                stdin=stdin, stdout=output_file_name,
            )
        return yatest.common.canonical_file(output_file_name, local=True, universal_lines=True)

    def validate_gen_data(self):
        query = "SELECT count(*) FROM `{}`".format(self.table_path)
        output_file_name = str(self.tmp_path / "result.output")
        self.execute_ydb_cli_command(["table", "query", "execute", "-q", query, "-t", "scan"], stdout=output_file_name)
        return yatest.common.canonical_file(output_file_name, local=True, universal_lines=True)

    @pytest.mark.parametrize("ftype,additional_args", ALL_PARAMS)
    def test_simple(self, tmp_path, request, table_type, ftype, additional_args):
        self.init_test(tmp_path, table_type, request.node.name)
        # Keep default parallelism covered for both table types with plain CSV.
        threads = None if ftype == "csv" and not additional_args else 2
        self.run_import(ftype, DATA[ftype], additional_args, threads=threads)
        return self.run_export(ftype)

    @pytest.mark.parametrize("ftype,additional_args", ONLY_CSV_TSV_PARAMS)
    def test_delimeter_at_end_of_lines(self, tmp_path, request, table_type, ftype, additional_args):
        self.init_test(tmp_path, table_type, request.node.name)
        self.run_import(ftype, DATA_END_LINES[ftype], additional_args)
        return self.run_export(ftype)

    @pytest.mark.parametrize("ftype,additional_args", ALL_PARAMS)
    def test_excess_columns(self, tmp_path, request, table_type, ftype, additional_args):
        self.init_test(tmp_path, table_type, request.node.name)
        self.run_import(ftype, DATA_EXCESS[ftype], additional_args)
        return self.run_export(ftype)

    @pytest.mark.parametrize("ftype,additional_args", ALL_PARAMS)
    def test_stdin(self, tmp_path, request, table_type, ftype, additional_args):
        self.init_test(tmp_path, table_type, request.node.name)
        self.run_import_from_stdin(ftype, DATA[ftype], additional_args)
        return self.run_export(ftype)

    @pytest.mark.parametrize("ftype", ["csv", "tsv"])
    @pytest.mark.parametrize("existing_progress", [False, True])
    def test_stdin_does_not_persist_progress(self, tmp_path, request, table_type, ftype, existing_progress):
        self.init_test(tmp_path, table_type, request.node.name)
        cli_home = tmp_path / "home"
        cli_home.mkdir()
        progress_dir = cli_home / ".config" / "ydb" / "import_progress"
        progress_file = progress_dir / "std_input"
        saved_progress = "completed: true\nlast_imported_row: 3\n"
        if existing_progress:
            progress_dir.mkdir(parents=True)
            progress_file.write_text(saved_progress)

        env = os.environ.copy()
        env["HOME"] = str(cli_home)
        self.run_import_from_stdin(ftype, DATA[ftype], env=env)

        if existing_progress:
            # Another process may own an old stdin progress file. Do not
            # overwrite or delete it, even after a successful import.
            assert progress_file.read_text() == saved_progress
        else:
            # Checking the directory also catches a file created and then
            # removed during import, without relying on concurrent timing.
            assert not progress_dir.exists()

    @pytest.mark.parametrize("ftype,additional_args", ALL_PARAMS)
    def test_multiple_files(self, tmp_path, request, table_type, ftype, additional_args):
        self.init_test(tmp_path, table_type, request.node.name)
        batch = tmp_path / "batch"
        for index, contents in enumerate(DATA_ARRAY[ftype]):
            path = batch / f"day-{index // 2}" / f"part-{index}.{ftype.upper()}"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(contents)
        # An export directory may also contain metadata and unpublished parts.
        unpublished = self.get_header(ftype) + self.get_row_in_format(ftype, 999, 9999, "unpublished")
        (batch / "manifest.txt").write_text(unpublished)
        (batch / f".partial.{ftype}").write_text(unpublished)
        (batch / ".staging").mkdir()
        (batch / ".staging" / f"unpublished.{ftype}").write_text(unpublished)
        self.execute_ydb_cli_command([
            "import", "file", ftype, "-p", self.table_path, "--threads", "2",
        ] + self.get_header_flag(ftype) + additional_args + [str(batch)])
        return self.run_export(ftype)

    @pytest.mark.parametrize("ftype,additional_args", ALL_PARAMS)
    def test_multiple_files_and_stdin(self, tmp_path, request, table_type, ftype, additional_args):
        self.init_test(tmp_path, table_type, request.node.name)
        self.write_array_to_files(DATA_ARRAY[ftype], ftype)
        # Send each JSON record as its own batch, alongside the file inputs.
        args = additional_args + (["--batch-bytes", "1"] if ftype == "json" else [])
        self.run_import_multiple_files_and_stdin(ftype, len(DATA_ARRAY[ftype]), args)
        return self.run_export(ftype)

    @pytest.mark.parametrize("ftype,additional_args", ONLY_CSV_TSV_PARAMS)
    def test_multiple_files_and_columns_opt(self, tmp_path, request, table_type, ftype, additional_args):
        self.init_test(tmp_path, table_type, request.node.name)
        self.write_array_to_files(DATA_ARRAY_BAD_HEADER[ftype], ftype)
        # Override the source headers with a mapping copied from a CRLF file.
        column_names = self.get_header(ftype).rstrip("\n") + "\r\n"
        self.run_import_multiple_files(ftype, len(DATA_ARRAY_BAD_HEADER[ftype]), ["--columns", column_names] + additional_args)
        return self.run_export(ftype)

    @pytest.mark.parametrize("ftype,additional_args", ALL_PARAMS)
    def test_big_dataset(self, tmp_path, request, table_type, ftype, additional_args):
        self.init_test(tmp_path, table_type, request.node.name)
        self.gen_dataset(DATASET_SIZE, FILES_COUNT, ftype)
        # Force multiple batches for CSV, newline-delimited CSV and JSON. TSV uses the same readers as CSV.
        if table_type == "row" and ftype in ("csv", "json"):
            additional_args = additional_args + ["--batch-bytes", "524288"]
        self.run_import_multiple_files(ftype, FILES_COUNT, additional_args)
        return self.validate_gen_data()

    def test_parquet_import_in_terminal(self, tmp_path, request, table_type):
        self.init_test(tmp_path, table_type, request.node.name)
        path = tmp_path / "orders.parquet"
        pq.write_table(DATA_PARQUET, str(path), version="2.0")
        args = ["-e", self.grpc_endpoint(), "-d", self.root_dir,
                "import", "file", "parquet", "-p", self.table_path, str(path)]
        with pexpect.spawn(ydb_bin(), args, encoding="utf-8", dimensions=(24, 120), timeout=60) as cli:
            cli.expect_exact("100%")
            cli.expect_exact("completed")
            cli.expect(pexpect.EOF)
        assert cli.exitstatus == 0

        query = f"SELECT key, id, value FROM `{self.table_path}` ORDER BY key"
        result = self.execute_ydb_cli_command(["sql", "-s", query, "--format", "json-unicode-array"])
        rows = [(int(row["key"]), int(row["id"]), row["value"]) for row in json.loads(result.stdout)]
        assert rows == list(zip(*(column.to_pylist() for column in ARRAYS)))

        # Read the exported file with an independent reader, including the unsigned column types.
        if table_type == "row":
            exported = tmp_path / "export.parquet"
            with exported.open("wb") as output:
                self.execute_ydb_cli_command(["sql", "-s", query, "--format", "parquet"], stdout=output)
            result = pq.read_table(exported)
            assert result.schema.types == DATA_PARQUET.schema.types
            assert not result.schema.field("key").nullable
            assert result.to_pydict() == DATA_PARQUET.to_pydict()

    @pytest.mark.parametrize("arrow_type,ydb_type,value", [
        (pa.large_string(), "Utf8", "abc"),
        (pa.large_binary(), "String", b"abc"),
    ], ids=["large_string", "large_binary"])
    def test_parquet_large_offsets_report_server_error(self, tmp_path, request, table_type, arrow_type, ydb_type, value):
        table_path = self.root_dir + "/" + request.node.name
        partition_by = "PARTITION BY HASH(key)" if table_type == "column" else ""
        self.session.execute_scheme(f"""
            CREATE TABLE `{table_path}` (
                key {ydb_type} NOT NULL,
                PRIMARY KEY(key)
            )
            {partition_by}
            WITH (STORE = {table_type})
        """)

        # A single large-offset column with one nonempty row used to be counted
        # as zero bytes, causing division by zero before the BulkUpsert request.
        path = tmp_path / "large_offsets.parquet"
        data = pa.Table.from_arrays([pa.array([value], type=arrow_type)], names=["key"])
        pq.write_table(data, str(path), use_dictionary=False, version="2.0")
        assert pq.read_schema(str(path)).field("key").type == arrow_type

        master_fd, slave_fd = pty.openpty()
        try:
            with os.fdopen(slave_fd, "rb") as terminal:
                result = self.execute_ydb_cli_command([
                    "import", "file", "parquet", "--path", table_path,
                    "--threads", "1", str(path),
                ], stdin=terminal, check_exit_code=False)
        finally:
            os.close(master_fd)

        # BulkUpsert currently rejects large-offset Arrow types. The CLI must
        # report that server error and exit normally instead of crashing.
        assert result.exit_code == 1, result.stderr
        assert f"Cannot convert arrow type to ydb one: {arrow_type}" in result.stderr, result.stderr

    @pytest.mark.parametrize("arrow_type,ydb_type,value", [
        (pa.string(), "Utf8", "x"),
        (pa.binary(), "String", b"x"),
        (pa.large_string(), "Utf8", "x"),
        (pa.large_binary(), "String", b"x"),
    ], ids=["string", "binary", "large_string", "large_binary"])
    @pytest.mark.parametrize("rows", [1, 3])
    def test_parquet_oversized_rows(self, tmp_path, request, table_type, arrow_type, ydb_type, value, rows):
        table_path = self.root_dir + "/" + request.node.name
        partition_by = "PARTITION BY HASH(key)" if table_type == "column" else ""
        self.session.execute_scheme(f"""
            CREATE TABLE `{table_path}` (
                key Uint64 NOT NULL,
                value {ydb_type},
                PRIMARY KEY(key)
            )
            {partition_by}
            WITH (STORE = {table_type})
        """)

        # The value fills the byte limit, and the key makes each row exceed it.
        # The initial slice count must not exceed the number of rows.
        batch_bytes = 1024
        path = tmp_path / "oversized_rows.parquet"
        data = pa.Table.from_arrays([
            pa.array(range(rows), type=pa.uint64()),
            pa.array([value * batch_bytes] * rows, type=arrow_type),
        ], names=["key", "value"])
        pq.write_table(data, str(path), use_dictionary=False, version="2.0")
        assert pq.read_schema(str(path)).field("value").type == arrow_type

        master_fd, slave_fd = pty.openpty()
        try:
            with os.fdopen(slave_fd, "rb") as terminal:
                result = self.execute_ydb_cli_command([
                    "import", "file", "parquet", "--path", table_path,
                    "--batch-bytes", str(batch_bytes), "--threads", "1", str(path),
                ], stdin=terminal, check_exit_code=False, timeout=30)
        finally:
            os.close(master_fd)

        if pa.types.is_large_string(arrow_type) or pa.types.is_large_binary(arrow_type):
            assert result.exit_code == 1, result.stderr
            assert f"Cannot convert arrow type to ydb one: {arrow_type}" in result.stderr, result.stderr
        else:
            assert result.exit_code == 0, result.stderr
            query = f"SELECT COUNT(*) AS rows, SUM(LENGTH(value)) AS bytes FROM `{table_path}`"
            verification = self.execute_ydb_cli_command([
                "table", "query", "execute", "-q", query, "-t", "scan", "--format", "json-unicode-array",
            ])
            imported = json.loads(verification.stdout)[0]
            assert int(imported["rows"]) == rows
            assert int(imported["bytes"]) == rows * batch_bytes

    @pytest.mark.parametrize("rows", [0, 1])
    def test_parquet_zero_size_rows(self, tmp_path, request, table_type, rows):
        table_path = self.root_dir + "/" + request.node.name
        partition_by = "PARTITION BY HASH(key)" if table_type == "column" else ""
        self.session.execute_scheme(f"""
            CREATE TABLE `{table_path}` (
                key Utf8 NOT NULL,
                PRIMARY KEY(key)
            )
            {partition_by}
            WITH (STORE = {table_type})
        """)

        path = tmp_path / "zero_size_rows.parquet"
        data = pa.Table.from_arrays([pa.array([""] * rows, type=pa.string())], names=["key"])
        pq.write_table(data, str(path), use_dictionary=False, version="2.0")

        master_fd, slave_fd = pty.openpty()
        try:
            with os.fdopen(slave_fd, "rb") as terminal:
                self.execute_ydb_cli_command([
                    "import", "file", "parquet", "--path", table_path,
                    "--threads", "1", str(path),
                ], stdin=terminal, timeout=30)
        finally:
            os.close(master_fd)

        verification = self.execute_ydb_cli_command([
            "table", "query", "execute", "-q", f"SELECT COUNT(*) AS rows FROM `{table_path}`",
            "-t", "scan", "--format", "json-unicode-array",
        ])
        assert int(json.loads(verification.stdout)[0]["rows"]) == rows

    @pytest.mark.parametrize("files", [
        [("NONE", 64)],
        [("snappy", 64)],
        [("NONE", 0)],
        [("NONE", 32), ("snappy", 64), ("NONE", 0)],
    ], ids=["uncompressed", "compressed", "empty", "multiple"])
    def test_parquet_import_progress(self, tmp_path, request, table_type, files):
        self.init_test(tmp_path, table_type, request.node.name)
        paths = []
        total_rows = 0
        for index, (compression, rows) in enumerate(files):
            path = tmp_path / f"input{index}.parquet"
            data = pa.Table.from_arrays([
                pa.array(range(total_rows, total_rows + rows), type=pa.uint32()),
                pa.array(range(total_rows, total_rows + rows), type=pa.uint64()),
                pa.array(["x" * 65536] * rows, type=pa.string()),
            ], names=ARRAY_NAMES)
            pq.write_table(data, str(path), compression=compression, use_dictionary=False,
                           row_group_size=16, version="2.0")
            paths.append(path)
            total_rows += rows

        # A terminal stdin prevents the CLI from adding it as another input
        # file. Keep stderr redirected to get deterministic text-mode progress.
        master_fd, slave_fd = pty.openpty()
        try:
            with os.fdopen(slave_fd, "rb") as terminal:
                result = self.execute_ydb_cli_command([
                    "import", "file", "parquet", "--path", self.table_path,
                    "--batch-bytes", "128KiB", "--threads", "2", "--max-in-flight", "2",
                ] + [str(path) for path in paths], stdin=terminal)
        finally:
            os.close(master_fd)

        # Non-interactive output always contains the first and final updates;
        # no sleeps or assumptions about import speed are needed.
        progress = [line for line in result.stderr.splitlines() if re.match(r"\s*\d+%", line)]
        assert progress, result.stderr
        assert progress[-1].startswith("100%"), result.stderr
        if total_rows and len(paths) == 1:
            # Each row group contains a substantial part of the file. Counting
            # rows as bytes instead would round this initial read progress to 0%.
            assert re.search(r"\(\+ [1-9]\d*% in progress\)", progress[0]), result.stderr

        size_pattern = r"([0-9]+(?:\.[0-9]+)? (?:B|KiB|MiB|GiB))"
        final_sizes = re.search(r"\| " + size_pattern + r" / " + size_pattern, progress[-1])
        assert final_sizes, result.stderr
        assert final_sizes[1] == final_sizes[2], result.stderr
        summary_size = re.search(r"Total read size: " + size_pattern + r"\.", result.stderr)
        assert summary_size, result.stderr
        assert summary_size[1] == final_sizes[2], result.stderr
        number, unit = summary_size[1].split()
        displayed_bytes = float(number) * {"B": 1, "KiB": 1024, "MiB": 1024**2, "GiB": 1024**3}[unit]
        # The CLI rounds human-readable sizes to three significant digits.
        assert displayed_bytes == pytest.approx(sum(path.stat().st_size for path in paths), rel=0.005)

        query = f"SELECT COUNT(*) AS rows, SUM(LENGTH(value)) AS bytes FROM `{self.table_path}`"
        verification = self.execute_ydb_cli_command([
            "table", "query", "execute", "-q", query, "-t", "scan", "--format", "json-unicode-array",
        ])
        data = json.loads(verification.stdout)[0]
        assert int(data["rows"]) == total_rows
        assert int(data["bytes"] or 0) == total_rows * 65536

    @pytest.mark.parametrize("ftype,additional_args", ALL_PARAMS)
    def test_import_file_with_bom(self, tmp_path, request, table_type, ftype, additional_args):
        self.init_test(tmp_path, table_type, request.node.name)
        result = self.run_import(ftype, DATA[ftype], additional_args, add_bom=True, verbose=ftype != "json")
        if ftype != "json":
            assert "BOM detected and skipped" in result.stderr
        return self.run_export(ftype)

    @pytest.mark.parametrize("ftype,additional_args", ALL_PARAMS)
    def test_import_stdin_with_bom(self, tmp_path, request, table_type, ftype, additional_args):
        self.init_test(tmp_path, table_type, request.node.name)
        self.run_import_from_stdin(ftype, DATA[ftype], additional_args, True)
        return self.run_export(ftype)

    @pytest.mark.parametrize("ftype", ["csv"])
    def test_import_minimal_parallelism(self, tmp_path, request, table_type, ftype):
        """
        Tests import of 5 rows with minimal values for threads, max-in-flight, and batch-bytes.
        """
        self.init_test(tmp_path, table_type, request.node.name)
        # Use only the header and first 5 rows from DATA[ftype]
        data_lines = DATA[ftype].splitlines(keepends=True)
        data = ''.join(data_lines[:6])
        args = ["--max-in-flight", "1", "--batch-bytes", "1"]
        if table_type == "column":
            args += ["--send-format", "arrow"]
        self.run_import(ftype, data, additional_args=args, threads=1)
        return self.run_export(ftype)

    def test_import_resumes_after_missing_file(self, tmp_path, request, table_type):
        self.init_test(tmp_path, table_type, request.node.name)
        complete = tmp_path / "available.csv"
        missing = tmp_path / "delayed.csv"
        complete.write_text("key,id,value\n1,1111,original\n")
        cli_home = tmp_path / "home"
        cli_home.mkdir()
        env = dict(os.environ, HOME=str(cli_home))
        args = [
            "import", "file", "csv", "-p", self.table_path, "--header",
            "--threads", "2", str(complete), str(missing),
        ]
        result = self.execute_ydb_cli_command(args, env=env, check_exit_code=False)
        assert result.exit_code != 0, result.stdout
        assert f"File does not exist: {missing}" in result.stderr
        assert self._read_imported_rows() == [{"key": 1, "id": 1111, "value": "original"}]

        # The first part landed before the second became available. Keep a later
        # correction to that row when the operator reruns the same import.
        self.execute_ydb_cli_command([
            "sql", "-s", f'UPSERT INTO `{self.table_path}` (key, id, value) VALUES (1u, 1111ul, "corrected"u);',
        ])
        missing.write_text("key,id,value\n2,2222,delayed\n")
        result = self.execute_ydb_cli_command(args, env=env)
        assert "Skipping 1 file(s) that were fully imported" in result.stderr
        assert self._read_imported_rows() == [
            {"key": 1, "id": 1111, "value": "corrected"},
            {"key": 2, "id": 2222, "value": "delayed"},
        ]
        assert not list((cli_home / ".config" / "ydb" / "import_progress").iterdir())

    def test_tools_infer_csv_execute_already_exists(self, tmp_path, request, table_type):
        self.init_test(tmp_path, table_type, request.node.name)
        csv_path = tmp_path / "input.csv"
        csv_path.write_text(DATA["csv"])
        result = self.execute_ydb_cli_command([
            "tools", "infer", "csv",
            "-p", self.table_path,
            "--execute",
            "--header",
            str(csv_path),
        ], check_exit_code=False)
        assert "CREATE TABLE" in result.stderr
        assert "PRIMARY KEY" in result.stderr
        assert "key" in result.stderr
        assert "id" in result.stderr
        assert "value" in result.stderr
        assert "Status: GENERIC_ERROR" in result.stderr
        assert "error: path exist" in result.stderr or "is used to reference multiple tables" in result.stderr
        assert "terminate" not in result.stderr
        assert result.exit_code == 1


class TestCsvImport(BaseImportTest):
    def test_headerless_inventory_feed(self, tmp_path):
        table = f"{self.root_dir}/{tmp_path.name}"
        self.driver.table_client.session().create().execute_scheme(
            f"CREATE TABLE `{table}` (id Uint64 NOT NULL, sku Utf8, quantity Int32, PRIMARY KEY (id))"
        )
        args = ["import", "file", "csv", "-p", table, "--delimiter", "|", "--null-value", "N/A"]
        # Skip the service record and use the declared column order, which differs from alphabetical order.
        delivery = tmp_path / "inventory.csv"
        delivery.write_text("Warehouse 17\n1|ABC|0\n2|DEF|N/A\n")
        self.execute_ydb_cli_command([*args, "--skip-rows", "1", "--newline-delimited", str(delivery)])

        # A truncated correction in the supplier's alternate layout must not overwrite stock.
        correction = tmp_path / "correction.csv"
        correction.write_text("sku|id|quantity|\nXYZ|1|42\n")
        rejected = self.execute_ydb_cli_command([*args, "--header", str(correction)], check_exit_code=False)
        assert rejected.exit_code != 0
        assert "lines should end with a delimiter" in rejected.stderr

        rows = self.execute_ydb_cli_command([
            "sql", "-s", f"SELECT id, quantity, sku FROM `{table}` ORDER BY id", "--format", "json-unicode-array",
        ])
        assert json.loads(rows.stdout) == [
            {"id": 1, "quantity": 0, "sku": "ABC"},
            {"id": 2, "quantity": None, "sku": "DEF"},
        ]

    def test_import_resumes_after_csv_conversion_error(self, tmp_path):
        self.table_path = f"{self.root_dir}/{tmp_path.name}"
        create_table(self.driver.table_client.session().create(), self.table_path, "row")
        path = tmp_path / "orders.csv"
        path.write_text("1,1111,placed\n2,N/A,delayed\n")
        cli_home = tmp_path / "home"
        cli_home.mkdir()
        env = dict(os.environ, HOME=str(cli_home))
        args = [
            "import", "file", "csv", "-p", self.table_path, "--columns", "key,id,value",
            "--threads", "1", "--max-in-flight", "1", "--batch-bytes", "1", str(path),
        ]
        result = self.execute_ydb_cli_command(args, env=env, check_exit_code=False)
        assert result.exit_code == 1, result.stderr
        assert f"in column `id` in file `{path}`" in result.stderr
        assert 'received: "N/A"' in result.stderr
        assert self._read_imported_rows() == [{"key": 1, "id": 1111, "value": "placed"}]

        # A retry must preserve a later edit to the confirmed row and report the same bad record.
        self.execute_ydb_cli_command([
            "sql", "-s", f'UPSERT INTO `{self.table_path}` (key, id, value) VALUES (1u, 1111ul, "shipped"u);',
        ])
        retry = self.execute_ydb_cli_command(args, env=env, check_exit_code=False)
        assert retry.exit_code != 0
        assert "Continuing from line 1" in retry.stderr
        assert 'received: "N/A"' in retry.stderr
        assert self._read_imported_rows() == [{"key": 1, "id": 1111, "value": "shipped"}]

        # Replace the input with a corrected export. The CLI compares modification times in seconds.
        modified = int(path.stat().st_mtime) + 1
        path.write_text("1,1111,delivered\n2,2222,delayed\n")
        os.utime(path, (modified, modified))
        self.execute_ydb_cli_command(args, env=env)
        assert self._read_imported_rows() == [
            {"key": 1, "id": 1111, "value": "delivered"},
            {"key": 2, "id": 2222, "value": "delayed"},
        ]
        assert not list((cli_home / ".config" / "ydb" / "import_progress").iterdir())

    def test_tools_infer_csv_execute(self, tmp_path):
        self.table_path = f"{self.root_dir}/{tmp_path.name}"
        csv_path = tmp_path / "input.csv"
        csv_path.write_text(DATA["csv"])
        import_args = ["import", "file", "csv", "-p", self.table_path, "--header", "--threads", "2", str(csv_path)]
        missing_table = self.execute_ydb_cli_command(import_args, check_exit_code=False)
        assert missing_table.exit_code != 0, missing_table.stdout
        assert "Couldn't find a table by specified path" in missing_table.stderr
        assert f"ydb tools infer csv {csv_path} --path {self.table_path} --execute" in missing_table.stderr

        result = self.execute_ydb_cli_command([
            "-v", "tools", "infer", "csv",
            "-p", self.table_path,
            "--execute",
            str(csv_path),
        ])
        assert "key Int64 NOT NULL" in result.stderr
        assert "id Int64" in result.stderr
        assert "value Text" in result.stderr
        assert "PRIMARY KEY (`key`)" in result.stderr
        self.execute_ydb_cli_command(import_args)
        assert self._read_imported_rows() == [
            {"key": 1, "id": 1111, "value": "one"},
            {"key": 2, "id": 2222, "value": "two"},
            {"key": 3, "id": 3333, "value": "three"},
            {"key": 5, "id": 5555, "value": "five"},
            {"key": 7, "id": 7777, "value": "seven"},
        ]

    def test_tools_infer_csv_execute_with_profile(self, tmp_path):
        self.table_path = f"{self.root_dir}/{tmp_path.name}"
        csv_path = tmp_path / "input.csv"
        csv_path.write_text(DATA["csv"])

        profile_file = str(tmp_path / "profile.yaml")
        profile_content = {
            "profiles": {
                "test_profile": {
                    "endpoint": self.grpc_endpoint(),
                    "database": self.root_dir,
                },
            },
            "active_profile": "test_profile",
        }
        with open(profile_file, "w") as f:
            yaml.dump(profile_content, f)

        result = yatest.common.execute([
            ydb_bin(),
            "--profile-file", profile_file,
            "tools", "infer", "csv",
            "-p", self.table_path,
            "--execute",
            "--header",
            str(csv_path),
        ])

        result = result.std_err.decode("utf-8")
        assert "CREATE TABLE" in result
        assert "PRIMARY KEY" in result
        assert "key" in result
        assert "id" in result
        assert "value" in result
        assert self._read_imported_rows() == []


def test_tools_infer_csv_no_execute(tmp_path):
    # The first row contains valid identifiers but fits the inferred types just like the remaining data.
    path = tmp_path / "regions.csv"
    path.write_text("alpha,beta\nnorth,closed\nsouth,active\n")
    args = ["tools", "infer", "csv", "--path", "regions", str(path)]
    result = yatest.common.execute([ydb_bin(), "-v", *args])
    assert b"All values in the first row can be used as data" in result.std_err
    inferred = result.std_out
    assert b"CREATE TABLE regions" in inferred
    assert b"column0 Text NOT NULL" in inferred
    assert b"column1 Text" in inferred
    assert b"PRIMARY KEY (`column0`)" in inferred
    assert b"alpha Text" not in inferred
    assert yatest.common.execute([ydb_bin(), *args, "--gen-columns"]).std_out == inferred

    # A numerical identifier in the first record cannot be a column name.
    path.write_text("1,north\n2,south\n")
    inferred = yatest.common.execute([ydb_bin(), *args]).std_out
    assert b"column0 Int64 NOT NULL" in inferred
    assert b"column1 Text" in inferred
