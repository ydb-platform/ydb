import json
import os
import sys
import unittest
import xml.etree.ElementTree as ET

import yatest.common

from ydb.tests.tools.kqprun.tests.cli.cli_fixture import KqpRunTest


class TestCli(KqpRunTest):
    def test_help_and_missing_input(self):
        help_text = self.invoke("--help")
        for option in ("--app-config", "--execution-case", "--script-query", "--storage-path", "--grpc"):
            self.assertIn(option, help_text)
        self.assertIn("Statistics collection mode (none, basic, full, profile)", " ".join(help_text.split()))
        revision = self.invoke("--svnrevision")
        self.assertTrue(revision.strip())
        self.assertNotIn("Initialization of kqp runner", revision)
        self.assertIn("Nothing to execute", self.invoke(success=False))

    def test_rejects_invalid_options_before_startup(self):
        invalid = (
            (["--unknown-option"], "unknown-option"),
            (["--threads", "0"], "threads less than one"),
            (["-N", "0"], "nodes less than one"),
            (["-N", "1:0"], "storage groups less than one"),
            (["--dc-count", "0"], "data centers less than one"),
            (["--dedicated", "d:0"], "tenant nodes less than one"),
            (["--shared", "s:1:0"], "storage groups less than one"),
            (["--dedicated", "d", "--serverless", "d@s"], "duplicated tenant name"),
            (["-F"], "Cannot format storage"),
            (["--disable-disk-mock", "-S", "-"], "with real PDisks"),
            (["--disable-disk-mock", "-N", "2"], "multi node"),
            (["--log", "KQP_YQL"], "expected form component=priority"),
            (["--log", "NOT_A_SERVICE=warn"], "Invalid kikimr service name"),
            (["--log", "KQP_YQL=debug", "--log", "KQP_YQL=warn"], "duplicated log service"),
            (["--backtrace", "invalid"], "invalid"),
            (["--param", "p"], "expected form name@file"),
            (["--template=KQPRUN_TEST_MISSING"], "cannot find value for variable"),
            (["--template=@file"], "Variable name should not be empty"),
            (["--emulate-yt=bad"], "expected form table@file"),
            (["--emulate-yt=t@a", "--emulate-yt=t@b"], "duplicated YT table"),
            (["--emulate-pq", "bad"], "expected form topic@path"),
            (["--emulate-pq", "t@file:0"], "partition count should be at least one"),
            (["--emulate-pq", "t@a", "--emulate-pq", "t@b"], "duplicated topic"),
            (["--emulate-pq-cancel-on-finish", "missing"], "topic settings for not existing topic"),
            (["--trace-level", "0"], "between 1 and 15"),
            (["--trace-level", "16"], "between 1 and 15"),
            (["--trace-opt=scheme"], "without scheme query"),
            (["--trace-opt=all:0"], "allowed only for trace opt type script"),
            (["--trace-opt=script:1"], "Invalid trace opt id"),
            (["--stats", "-"], "cannot be printed to stdout"),
            (["--timeline", "-"], "cannot be printed to stdout"),
            (["--scheme-ast-file", "-"], "without scheme query"),
            (["--result-format", "xml"], "xml"),
            (["--plan-format", "csv"], "csv"),
            (["--stats-mode", "unknown"], "collection mode"),
            (["--retry", "UNKNOWN_STATUS"], "Invalid status to retry"),
            (["--retry", "TIMEOUT", "--retry", "TIMEOUT"], "duplicated status"),
            (["-C", "query@name"], "Query name is not allowed"),
            (["-A", "invalid"], "invalid"),
            (["-C", "async", "--same-session"], "Same session cannot be used"),
            (["-C", "async", "--result-rows-limit", "1"], "Result rows limit cannot"),
            (["-C", "async", "--plan", "-"], "plan output cannot"),
            (["-C", "async", "--ast", "-"], "AST output cannot"),
            (["-C", "async", "--stats", "stats"], "statistics cannot"),
            (["-C", "yql-script", "--stats", "stats"], "statistics cannot"),
            (["-C", "yql-script", "--result-rows-limit", "1"], "Result rows limit cannot"),
            (["-C", "streaming", "--same-session"], "Same session cannot be used"),
            (["-C", "streaming", "--result-rows-limit", "1"], "Result rows limit cannot"),
            (["-C", "query", "--sql", "SELECT 2", "-C", "async", "--same-session"], "Same session cannot be used"),
            (["--inflight-limit", "1"], "without async queries"),
            (["--forget"], "without script queries"),
            (["--cancel-after", "100"], "without script queries"),
        )
        for args, diagnostic in invalid:
            with self.subTest(args=args):
                output = self.invoke("--sql", "SELECT 1", *args, success=False, env={"KQPRUN_TEST_MISSING": ""})
                self.assertIn(diagnostic, output)
                self.assertNotIn("Initialization of kqp runner", output)

    def test_per_query_option_counts(self):
        for option, value in (
            ("-C", "query"),
            ("-A", "execute"),
            ("-D", "/Root"),
            ("--trace-id", "id"),
            ("--pool", "default"),
            ("--user", "root@builtin"),
            ("--group", "g"),
            ("--timeout", "5000"),
            ("--stats-mode", "basic"),
            ("--ast", "-"),
            ("--plan", "-"),
            ("--timeline", "timeline.svg"),
            ("--stats", "stats.txt"),
        ):
            with self.subTest(option=option):
                output = self.invoke("--sql", "SELECT 1", option, value, option, value, success=False)
                self.assertIn("Specified 2, when number of script queries is 1", output)

    def test_templates_parameters_and_loops(self):
        (self.root / "term").write_text("7")
        (self.root / "param.pb").write_text("type { type_id: INT32 } value { int32_value: 11 }")
        (self.root / "create.sql").write_text("CREATE TABLE `${TABLE}` (id Int32, value Int32, PRIMARY KEY(id))")
        (self.root / "write.sql").write_text(
            "DECLARE $param AS Int32; UPSERT INTO `${TABLE}` (id, value) "
            "VALUES (${QUERY_ID}, ${LOOP_ID} + ${TERM} + $param);"
        )
        self.invoke(
            "--template=TABLE",
            "-t",
            "TERM@term",
            "--param",
            "param@param.pb",
            "-s",
            "create.sql",
            "-p",
            "write.sql",
            "--sql",
            "SELECT id, value FROM `${TABLE}` ORDER BY id",
            "--loop-count",
            "2",
            "--loop-delay",
            "1",
            "--query-delay",
            "1",
            "--same-session",
            "--result-file",
            "rows",
            env={"TABLE": "sample"},
        )
        rows = [json.loads(row) for row in (self.root / "rows").read_text().splitlines()]
        self.assertEqual(rows, [{"id": 0, "value": 18}, {"id": 2, "value": 19}])

    def test_predefined_templates_require_opt_in(self):
        template = "${YQL_TOKEN}/${QUERY_ID}/${LOOP_ID}/${QUERY_ID}/${UNREGISTERED}"
        sql = f"SELECT '{template}'u AS marker"
        env = {"YQL_TOKEN": "fixture-token", "UNREGISTERED": "unused"}
        (self.root / "queries").mkdir()
        (self.root / "queries" / "read.yql").write_text(sql)
        args = ["--sql", "SELECT 1", "--script-query-dir", "queries", "--loop-count", "2", "--result-file", "rows"]
        for flags, expected in (([], template), (["-t"], "fixture-token/3/1/3/${UNREGISTERED}")):
            with self.subTest(flags=flags):
                self.invoke(*flags, *args, env=env)
                self.assertEqual(json.loads((self.root / "rows").read_text()), {"marker": expected})

    def test_yql_token_in_scheme_and_script_inputs(self):
        (self.root / "schema.sql").write_text("CREATE TABLE `${YQL_TOKEN}` (id Int32, PRIMARY KEY(id))")
        for args in (["-s", "schema.sql"], ["--sql", "SELECT '${YQL_TOKEN}'u"]):
            with self.subTest(args=args):
                output = self.invoke("--template", *args, env={"YQL_TOKEN": ""}, success=False)
                self.assertIn("Failed to replace ${YQL_TOKEN}", output)
                self.assertNotIn("Initialization of kqp runner", output)
        self.invoke(
            "--template",
            "-s",
            "schema.sql",
            "--sql",
            "SELECT COUNT(*) AS n FROM fixture_table",
            "--result-file",
            "rows",
            env={"YQL_TOKEN": "fixture_table"},
        )
        self.assertEqual(int(json.loads((self.root / "rows").read_text())["n"]), 0)

    def test_file_templates_preserve_contents(self):
        (self.root / "empty").touch()
        (self.root / "expression with spaces").write_text("2 +\n 3")
        self.invoke(
            "--template=EMPTY@empty",
            "--template=TERM@expression with spaces",
            "--sql",
            "SELECT ${EMPTY} (${TERM}) * (${TERM}) AS answer",
            "--result-file",
            "rows",
        )
        self.assertEqual(json.loads((self.root / "rows").read_text()), {"answer": 25})

    def test_parameter_and_config_files(self):
        (self.root / "bad.conf").write_text("InvalidField: true")
        (self.root / "bad.pb").write_text("not a parameter")
        (self.root / "good.pb").write_text("type { type_id: INT32 } value { int32_value: 5 }")
        for args, error in (
            (["-c", "bad.conf"], "Bad format of app configuration"),
            (["--param", "p@bad.pb"], "Failed to parse query parameter"),
            (["--param", "p@good.pb", "--param", "p@good.pb"], "duplicated parameter"),
            (["--template=A@good.pb", "--template=A@good.pb"], "duplicated template"),
        ):
            with self.subTest(args=args):
                self.assertIn(error, self.invoke("--sql", "SELECT 1", *args, success=False))

    def test_same_session_keeps_temporary_table(self):
        self.config.write_text("TableServiceConfig { EnableTempTablesForUser: true }")
        queries = [
            "--sql",
            "CREATE TEMP TABLE tmp (id Int32, PRIMARY KEY(id))",
            "--sql",
            "UPSERT INTO tmp (id) VALUES (617)",
            "--sql",
            "SELECT id FROM tmp",
        ]
        self.invoke("--same-session", *queries, "--result-file", "rows")
        self.assertEqual(json.loads((self.root / "rows").read_text()), {"id": 617})
        self.assertIn("Query 1 failed", self.invoke(*queries, success=False))

    def test_user_group_controls_access(self):
        (self.root / "acl.sql").write_text(
            "CREATE TABLE restricted (id Int32, PRIMARY KEY(id)); "
            "GRANT CONNECT ON `/Root` TO cli_user; GRANT SELECT ON restricted TO cli_readers;"
        )
        args = ["-s", "acl.sql", "--user", "cli_user", "--sql", "SELECT COUNT(*) AS n FROM restricted"]
        self.invoke(*args, "--user-group", "all-users@well-known,cli_readers", "--result-file", "rows")
        self.assertEqual(int(json.loads((self.root / "rows").read_text())["n"]), 0)
        denied = self.invoke(*args, "--user-group", "all-users@well-known", success=False)
        self.assertIn("restricted", denied)
        self.assertIn("Query 0 failed", denied)

    def test_resource_pool_per_query(self):
        (self.root / "pool.sql").write_text("CREATE RESOURCE POOL closed_pool WITH (CONCURRENT_QUERY_LIMIT=0)")
        output = self.invoke(
            "-s",
            "pool.sql",
            "--continue-after-fail",
            "--sql",
            "SELECT 1",
            "--pool",
            "closed_pool",
            "--sql",
            "SELECT 61 AS answer",
            "--pool",
            "default",
            "--result-file",
            "rows",
            success=False,
        )
        self.assertIn("Resource pool closed_pool was disabled", output)
        self.assertEqual(json.loads((self.root / "rows").read_text()), {"answer": 61})

    def test_script_yql_and_result_formats(self):
        for mode, fmt in (("script", "full-json"), ("yql-script", "full-proto"), ("query", "rows")):
            with self.subTest(mode=mode):
                output = self.invoke(
                    "-C",
                    mode,
                    "--sql",
                    "SELECT 47 AS answer",
                    "-R",
                    fmt,
                    "--result-file",
                    "results",
                    *(["--ping-period", "20", "--forget"] if mode == "script" else []),
                )
                result = (self.root / "results").read_text()
                if mode == "script":
                    self.assertIn("Forgetting script execution", output)
                    self.assertEqual(json.loads(result)["columns"][0]["name"], "answer")
                    self.assertIn("47", result)
                elif mode == "yql-script":
                    self.assertIn('name: "answer"', result)
                    self.assertIn("int32_value: 47", result)
                else:
                    self.assertEqual(json.loads(result), {"answer": 47})

    def test_execute_and_explain_in_a_mixed_batch(self):
        (self.root / "schema.sql").write_text("CREATE TABLE seen (id Int32, PRIMARY KEY(id))")
        args = ["-S", "disk", "-s", "schema.sql", "-t", "--inflight-limit", "1", "--ping-period", "100"]
        for mode, stats in (("query", "none"), ("script", "basic"), ("yql-script", "full"), ("async", "profile")):
            for action in ("explain", "execute"):
                args.extend(
                    [
                        "-C",
                        mode,
                        "-A",
                        action,
                        "--stats-mode",
                        stats,
                        "--sql",
                        "UPSERT INTO seen (id) VALUES (${QUERY_ID})",
                    ]
                )
        output = self.invoke(*args)
        self.assertIn("completed: 2, failed: 0", output)
        self.invoke("-S", "disk", "--sql", "SELECT id FROM seen ORDER BY id", "--result-file", "rows")
        self.assertEqual([json.loads(row)["id"] for row in (self.root / "rows").read_text().splitlines()], [1, 3, 5, 7])

    def test_results_limit_and_explain_outputs(self):
        (self.root / "schema.sql").write_text("CREATE TABLE sample (id Int32, PRIMARY KEY(id))")
        self.invoke(
            "-s",
            "schema.sql",
            "--scheme-ast-file",
            "scheme.ast",
            "--sql",
            "SELECT 1 UNION ALL SELECT 2",
            "--result-file",
            "rows",
            "--result-rows-limit",
            "1",
        )
        self.assertEqual(len((self.root / "rows").read_text().splitlines()), 1)
        self.assertTrue((self.root / "scheme.ast").read_text().strip())
        self.invoke(
            "-s",
            "schema.sql",
            "-A",
            "explain",
            "--sql",
            "SELECT * FROM sample",
            "--ast",
            "query.ast",
            "--script-plan-file",
            "plan",
            "--plan-format",
            "json",
            "--script-statistics",
            "stats",
            "--stats-mode",
            "full",
            "--script-timeline-file",
            "timeline",
        )
        self.assertTrue((self.root / "query.ast").read_text().strip())
        self.assertTrue(json.loads((self.root / "plan").read_text()))
        self.assertIn("Script in progress statistics", (self.root / "stats").read_text())
        self.assertTrue(ET.parse(self.root / "timeline").getroot().tag.endswith("svg"))

    def test_trace_file(self):
        (self.root / "input.sql").write_text("SELECT 1")
        (self.root / "spans").write_text("old trace\n")
        self.invoke(
            "-p",
            "input.sql",
            "--sql",
            "SELECT 2",
            "--trace-id",
            "cli-test",
            "--trace-file",
            "spans",
            "--trace-level",
            "15",
            "--trace-dataset",
            "cli-tests",
        )
        labels = {}
        for line in (self.root / "spans").read_text().splitlines():
            resource = json.loads(line)["resourceSpans"][0]
            self.assertIn(
                {"key": "dataset.name", "value": {"stringValue": "cli-tests"}}, resource["resource"]["attributes"]
            )
            for span in resource["scopeSpans"][0]["spans"]:
                if span["name"] == "kqprun.query":
                    attrs = {entry["key"]: entry["value"] for entry in span["attributes"]}
                    labels[int(attrs["query.index"]["intValue"])] = attrs["query.name"]["stringValue"]
        self.assertEqual(labels, {0: "input.sql", 1: "1"})

    def test_per_query_outputs_across_loops(self):
        names = ("first_table", "second_table")
        (self.root / "schema.sql").write_text(
            ";\n".join(f"CREATE TABLE {name} (id Int32, PRIMARY KEY(id))" for name in names)
        )
        args = ["-t", "-s", "schema.sql", "-A", "explain", "--loop-count", "2", "-P", "pretty"]
        for name in names:
            args.extend(
                [
                    "--sql",
                    f"SELECT id AS {name}_round_${{LOOP_ID}} FROM {name}",
                    "--ast",
                    f"{name}.ast",
                    "--plan",
                    f"{name}.plan",
                ]
            )
        self.invoke(*args)
        for name in names:
            with self.subTest(name=name):
                ast = (self.root / f"{name}.ast").read_text()
                for loop in range(2):
                    self.assertIn(f"{name}_round_{loop}", ast)
                plan = (self.root / f"{name}.plan").read_text()
                self.assertIn(f"/Root/{name}", plan)
                other = next(table for table in names if table != name)
                self.assertNotIn(other, ast)
                self.assertNotIn(other, plan)

    def test_table_plan_format(self):
        (self.root / "schema.sql").write_text("CREATE TABLE sample (id Int32, PRIMARY KEY(id))")
        self.invoke(
            "-s", "schema.sql", "-A", "explain", "--sql", "SELECT * FROM sample", "-P", "table", "--plan", "plan"
        )
        plan = (self.root / "plan").read_text()
        self.assertIn("Operation", plan)
        self.assertIn("E-Rows", plan)
        self.assertIn("sample", plan)

    @unittest.skipUnless(os.path.exists("/dev/full"), "requires a device that reports a full filesystem")
    def test_trace_write_failure_reaches_cli(self):
        output = self.invoke("--sql", "SELECT 1", "--trace-file", "/dev/full", success=False)
        self.assertIn("Executing query", output)
        self.assertIn("can't write", output)
        self.assertIn("/dev/full", output)

    def test_logging_options(self):
        output = self.invoke(
            "--backtrace",
            "light",
            "--verbosity=0",
            "--log-default",
            "error",
            "--log-kqp",
            "error",
            "--log-runtime",
            "warn",
            "--log-tablets",
            "warn",
            "--log-blob-storage",
            "warn",
            "--log-fq",
            "warn",
            "--log-server-io",
            "warn",
            "--log",
            "KQP_PROXY=debug",
            "--sql",
            "SELECT 29 AS answer",
            "--result-file",
            "-",
        )
        self.assertIn('{"answer":29}', output.replace(" ", ""))
        self.assertIn("KQP_PROXY", (self.root / "server.log").read_text())

    def test_optimizer_trace(self):
        (self.root / "schema.sql").write_text("CREATE TABLE schema_marker (id Int32, PRIMARY KEY(id))")
        for flag, scheme, query in (
            ("--trace-opt=scheme", True, False),
            ("--trace-opt=script", False, True),
            ("-T", True, True),
            ("--trace-opt=disabled", False, False),
        ):
            with self.subTest(flag=flag):
                self.invoke("-s", "schema.sql", "--sql", "SELECT 617 AS query_marker", flag, "--log-default=error")
                log = (self.root / "server.log").read_text()
                self.assertEqual("schema_marker" in log, scheme)
                self.assertEqual("query_marker" in log, query)

    def test_optimizer_trace_id_in_unbounded_loop(self):
        (self.root / "schema.sql").write_text(
            "CREATE TABLE run_0 (id Int32, PRIMARY KEY(id)); CREATE TABLE run_1 (id Int32, PRIMARY KEY(id))"
        )
        output = self.invoke(
            "-s",
            "schema.sql",
            "-t",
            "--sql",
            "SELECT id AS trace_marker_${QUERY_ID} FROM run_${LOOP_ID}",
            "--loop-count",
            "0",
            "--trace-opt=script:1",
            "--log-default=error",
            success=False,
        )
        self.assertIn("run_2", output)
        trace_lines = [
            line for line in (self.root / "server.log").read_text().splitlines() if ":KQP_YQL TRACE:" in line
        ]
        self.assertTrue(any("trace_marker_1" in line for line in trace_lines))
        self.assertFalse(any("trace_marker_0" in line for line in trace_lines))

    def test_profile_output(self):
        enabled = os.environ.get("KQPRUN_PROFILE_MEMORY") == "1"
        output = self.invoke("--sql", "SELECT 1", "--profile-output", "profile", success=enabled)
        if enabled:
            self.assertTrue((self.root / "profile").read_text().strip())
        else:
            self.assertIn("Profile memory allocations disabled", output)

    def test_format_existing_storage(self):
        (self.root / "create.sql").write_text("CREATE TABLE sentinel (id Int32, PRIMARY KEY(id))")
        args = ["-S", "storage", "-s", "create.sql"]
        self.invoke(*args, "--storage-size", "32")
        self.assertIn("Cannot change disk size", self.invoke(*args, "--storage-size", "33", success=False))
        self.assertIn("Cannot change domain name", self.invoke(*args, "--domain", "Test", success=False))
        self.invoke(
            *args,
            "--format-storage",
            "--storage-size",
            "33",
            "--sql",
            "SELECT COUNT(*) AS n FROM sentinel",
            "--result-file",
            "rows",
        )
        self.assertEqual(int(json.loads((self.root / "rows").read_text())["n"]), 0)

    def test_single_node_without_disk_mock(self):
        self.invoke("--disable-disk-mock", "--sql", "SELECT 61 AS answer", "--result-file", "rows")
        self.assertEqual(json.loads((self.root / "rows").read_text()), {"answer": 61})

    def test_restart_restores_tenants_without_creation_flags(self):
        storage = ["--storage-path", "storage"]
        tenant = ["--database", "/Root/tenant"]
        self.invoke(
            *storage,
            "--node-count",
            "1:1",
            "--shared",
            "shared:1:1",
            "--serverless",
            "tenant",
            *tenant,
            "--sql",
            "CREATE TABLE sentinel (id Int32, PRIMARY KEY(id))",
            "--sql",
            "UPSERT INTO sentinel (id) VALUES (617)",
        )
        self.invoke(*storage, *tenant, "--sql", "SELECT id FROM sentinel", "--result-file", "rows")
        self.assertEqual(json.loads((self.root / "rows").read_text()), {"id": 617})
        self.assertIn("Cannot choose default database", self.invoke(*storage, "--sql", "SELECT 1", success=False))

    def test_async_drain(self):
        output = self.invoke(
            "-C",
            "async",
            "--sql",
            "SELECT 1",
            "--loop-count",
            "3",
            "--inflight-limit",
            "1",
            "--async-verbosity",
            "final",
        )
        self.assertIn("All async requests finished", output)
        self.assertIn("completed: 3, failed: 0, in flight: 0, max in flight: 1", output)

    def test_async_failure_report(self):
        output = self.invoke(
            "-C",
            "async",
            "--sql",
            "SELECT 1",
            "--sql",
            "SELECT * FROM missing_async_table",
            "--async-verbosity",
            "each-query",
            "--inflight-limit",
            "1",
        )
        self.assertIn("Request #1 completed", output)
        self.assertIn("Request #2 failed", output)
        self.assertIn("completed: 1, failed: 1, in flight: 0", output)

    def test_streaming_mode_diagnostics(self):
        output = self.invoke("--sql", "SELECT 1", "-C", "streaming@cli_stream", "-A", "explain", success=False)
        self.assertIn("Executing streaming query 'cli_stream'", output)
        self.assertIn("only allowed action is execute", output)

    def test_named_and_unnamed_streaming_queries_in_a_batch(self):
        output = self.invoke(
            "-A",
            "explain",
            "--continue-after-fail",
            "-C",
            "query",
            "--sql",
            "SELECT 1",
            "-C",
            "streaming",
            "--sql",
            "SELECT 2",
            "-C",
            "streaming@named",
            "--sql",
            "SELECT 3",
            "--sql",
            "SELECT 4",
            success=False,
        )
        for index, name in ((1, "streaming_query_1"), (2, "named"), (3, "streaming_query_3")):
            self.assertIn(f"Executing streaming query '{name}' {index}", output)
        self.assertIn("3 of 4 query requests failed", output)

    def test_tenant_routing(self):
        output = self.invoke(
            "--domain",
            "Test",
            "--real-interconnect",
            "--dc-count",
            "2",
            "--dedicated",
            "d:1:1",
            "--shared",
            "s:1:1",
            "--serverless",
            "v@s",
            "--sql",
            "CREATE TABLE location (id Int32, PRIMARY KEY(id))",
            "-D",
            "/Test/d",
            "--sql",
            "CREATE TABLE location (id Int32, PRIMARY KEY(id))",
            "--database",
            "/Test/v",
            "--sql",
            "UPSERT INTO location (id) VALUES (9)",
            "-D",
            "/Test/d",
            "--sql",
            "SELECT COUNT(*) AS n FROM location",
            "-D",
            "/Test/v",
            "--threads",
            "4",
            "--health-check-timeout",
            "45",
            "--health-check",
            "2",
            "--result-file",
            "rows",
        )
        self.assertIn("Creating dedicated tenant /Test/d", output)
        self.assertEqual(int(json.loads((self.root / "rows").read_text())["n"]), 0)

    def test_load_udf(self):
        library = "liblists_udf.dylib" if sys.platform == "darwin" else "liblists_udf.so"
        udf = yatest.common.binary_path(f"yql/essentials/udfs/examples/lists/{library}")
        for options in (["--udf", udf], ["--udfs-dir", str(self.root / "udfs"), "--exclude-linked-udfs"]):
            if "--udfs-dir" in options:
                (self.root / "udfs").mkdir()
                (self.root / "udfs" / library).symlink_to(udf)
            with self.subTest(options=options):
                self.invoke(
                    *options,
                    "--sql",
                    "SELECT ListLength(Lists::Numbers('Append', 3u)) AS count",
                    "--result-file",
                    "rows",
                )
                self.assertEqual(int(json.loads((self.root / "rows").read_text())["count"]), 3)
