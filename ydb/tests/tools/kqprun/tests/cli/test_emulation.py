import json

from library.python.port_manager import PortManager
import yatest.common

from ydb.tests.tools.kqprun.tests.cli.cli_fixture import KqpRunTest


class TestEmulation(KqpRunTest):
    def setUp(self):
        super().setUp()
        self.app_config = yatest.common.source_path("ydb/tests/tools/kqprun/configuration/app_config.conf")

    def topic_options(self, *topics):
        ports = PortManager()
        self.addCleanup(ports.release)
        port = ports.get_port()
        schema = (
            f"CREATE EXTERNAL DATA SOURCE pq WITH (SOURCE_TYPE='Ydb', LOCATION='localhost:{port}', "
            "DATABASE_NAME='/Root', AUTH_METHOD='NONE', SHARED_READING='false');\n"
        )
        (self.root / "schema.sql").write_text(schema + "\n".join(f"CREATE TOPIC {topic};" for topic in topics))
        options = ["-c", self.app_config, "-s", "schema.sql", "--grpc", port]
        for topic in topics:
            (self.root / f"{topic}.txt").touch()
            options.extend(["--emulate-pq", f"{topic}@{topic}.txt:1"])
        return options

    def test_yt_reads_mapped_file(self):
        (self.root / "table.yson").write_text('{"value"=617};\n')
        (self.root / "schema.sql").write_text(
            "CREATE EXTERNAL DATA SOURCE plato WITH (SOURCE_TYPE='YT', LOCATION='localhost', AUTH_METHOD='NONE')"
        )
        self.invoke(
            "-c",
            self.app_config,
            "-s",
            "schema.sql",
            "--emulate-yt=yt./Root/plato.input@table.yson",
            "--sql",
            "SELECT CAST(value AS Int32) AS answer FROM plato.input",
            "--result-file",
            "rows",
        )
        self.assertEqual(json.loads((self.root / "rows").read_text()), {"answer": 617})

    def test_pq_reads_mapped_file(self):
        options = self.topic_options("input")
        (self.root / "input.txt").write_text("cli-payload\n")
        self.invoke(
            *options,
            "--sql",
            "SELECT CAST(Data AS Utf8) AS payload FROM pq.input LIMIT 1",
            "--timeout",
            "20000",
            "--result-file",
            "rows",
        )
        self.assertEqual(json.loads((self.root / "rows").read_text()), {"payload": "cli-payload"})

    def test_streaming_cancellation(self):
        output = self.invoke(
            *self.topic_options("input", "output"),
            "-C",
            "streaming@cli_stream",
            "--ping-period",
            "100",
            "--cancel-after",
            "1000",
            "--sql",
            "INSERT INTO pq.output SELECT Data FROM pq.input",
            success=False,
        )
        self.assertIn("Cancelling streaming query", output)
        self.assertIn("invalid final status STOPPED", output)

    def test_topic_timeout_and_cancel_on_eof(self):
        opts = self.topic_options("input")
        read = "SELECT Data FROM pq.input WITH (STREAMING='TRUE')"
        expired = self.invoke(*opts, "--sql", read, "--timeout", "1000", success=False)
        self.assertIn("TIMEOUT", expired)
        eof = self.invoke(
            *opts, "--sql", read, "--emulate-pq-cancel-on-finish", "input", "--timeout", "20000", success=False
        )
        self.assertIn("PQ file topic was finished", eof)

    def test_streaming_writes_mapped_file_and_forgets_query(self):
        options = self.topic_options("input", "output")
        (self.root / "input.txt").write_text("cli-payload\n")
        idle_query = "WITH (RUN=FALSE) AS DO BEGIN INSERT INTO pq.output SELECT Data FROM pq.input END DO"
        output = self.invoke(
            *options,
            "-C",
            "query",
            "--sql",
            f"CREATE STREAMING QUERY streaming_query_1 {idle_query}",
            "-C",
            "streaming@copy_one",
            "--sql",
            "PRAGMA ydb.DisableCheckpoints='TRUE'; INSERT INTO pq.output SELECT Data FROM pq.input LIMIT 1",
            "--forget",
            "--ping-period",
            "200",
            "--cancel-after",
            "20000",
            "-C",
            "query",
            "--sql",
            f"CREATE STREAMING QUERY copy_one {idle_query}",
        )
        self.assertIn("Executing streaming query 'copy_one' 1", output)
        self.assertIn("Deleting streaming query", output)
        self.assertEqual((self.root / "output.txt").read_text().splitlines(), ["cli-payload"])

    def test_script_cancel_after(self):
        output = self.invoke(
            *self.topic_options("input"),
            "-C",
            "script",
            "--sql",
            "SELECT Data FROM pq.input WITH (STREAMING='TRUE')",
            "--ping-period",
            "100",
            "--cancel-after",
            "1000",
            success=False,
        )
        self.assertIn("Cancelling script execution", output)
        self.assertIn("CANCELLED", output)
