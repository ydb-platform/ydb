# -*- coding: utf-8 -*-

import json
import logging
import os
import shlex
import shutil
import tarfile
import tempfile
import uuid

from ydb.tests.functional.ydb_cli.ydb_cli_helpers import BaseCliTestWithDatabase, ydb_bin

import pexpect
import yatest

logger = logging.getLogger(__name__)


def test_database_config_dry_run_requires_confirmation(tmp_path):
    config_path = tmp_path / "database.yaml"
    config_path.write_text("metadata: {kind: DatabaseConfig, database: /Root/db, version: 0}\nconfig: {}\n")
    args = ["-e", "grpc://127.0.0.1:1", "admin", "cluster", "config", "replace", "--dry-run", "-f", str(config_path)]
    with pexpect.spawn(ydb_bin(), args, encoding="utf-8", timeout=10) as child:
        child.expect_exact("[y/N]")
        child.send("n\r")
        child.expect(pexpect.EOF)
    assert child.exitstatus == 1


def test_version_checks_can_be_suspended_and_forced(tmp_path):
    # Simulate the release channel locally and count lookups across CLI invocations.
    curl = tmp_path / "curl"
    curl.write_text('#!/bin/sh\necho check >> "$HOME/lookups"\necho "$STABLE_VERSION"\n')
    curl.chmod(0o700)
    env = dict(os.environ, HOME=str(tmp_path), PATH=str(tmp_path), STABLE_VERSION="99.99.99")
    lookups = tmp_path / "lookups"
    config = tmp_path / "ydb/bin/config.json"

    def version(*args):
        return yatest.common.execute([ydb_bin(), "version", *args], env=env)

    version("--disable-checks")
    installed = version("--semantic").std_out.strip()
    assert installed and not lookups.exists()

    manual = version("--check")
    assert b"Latest recommended version available: \"99.99.99\"" in manual.std_err
    assert manual.std_out.strip() == b"YDB CLI " + installed
    assert json.loads(config.read_text())["check_version"] is False

    # Re-enabling automatic checks must respect the cached time of the manual check.
    version("--enable-checks")
    assert json.loads(config.read_text())["check_version"] is True
    assert version("--semantic").std_out.strip() == installed
    assert lookups.read_text().splitlines() == ["check"]

    env["STABLE_VERSION"] = installed.decode()
    assert b"Current version is up to date" in version("--check").std_err
    assert lookups.read_text().splitlines() == ["check", "check"]

    # Once the cached check expires, an ordinary invocation must refresh it.
    settings = json.loads(config.read_text())
    settings["last_check"] = 0
    config.write_text(json.dumps(settings))
    assert version("--semantic").std_out.strip() == installed
    assert lookups.read_text().splitlines() == ["check", "check", "check"]
    assert json.loads(config.read_text())["last_check"] > 0


def test_shell_completion_for_cli_commands(tmp_path):
    command = [ydb_bin(), "config", "completion"]
    env = dict(os.environ, SHELL="/usr/local/bin/bash")
    bash_completion = tmp_path / "ydb.bash"
    bash = yatest.common.execute(command, env=env)
    bash_completion.write_bytes(bash.std_out)

    # Supply the bash-completion helpers' inputs for simple, unquoted words.
    # Routing and candidate selection are performed by the generated script.
    complete_command = r"""
        source "$1" || exit
        shift
        complete -p ydb >/dev/null || exit
        COMP_WORDS=("$@")
        COMP_CWORD=$(($# - 1))
        _get_comp_words_by_ref() {
            words=("${COMP_WORDS[@]}")
            cword=$COMP_CWORD
            cur=${words[cword]}
            prev=${words[cword-1]}
        }
        __ltrim_colon_completions() { :; }
        _ydb
        printf '%s\n' "${COMPREPLY[@]}"
    """
    for words, expected in [
        (["config", "completion", ""], {"bash", "zsh"}),
        (["topic", "co"], {"consumer"}),
        (["topic", "read", "--format", "json-"], {"json-array", "json-stream-concat"}),
        (["topic", "create", "--retention-period", "24h", "--retention-"], {"--retention-storage-mb"}),
        (["admin", "tablet", "execute", "123", "--fi"], {"--file"}),
        (["admin", "tablet", "execute", "123", "--program", "example", "--fi"], set()),
        (["admin", "cluster", "bridge", "list", "--columns", "Group"], set()),
        (["admin", "cluster", "bridge", "list", "groups", "--columns", "Gr"], {"GroupId"}),
        (["admin", "cluster", "bridge", "list", "piles", "--columns", "Pile,Current"], {"Pile,CurrentOperation"}),
        (["admin", "cluster", "bridge", "list", "databases", "--pile", "groups", "--columns", "Database,Gr"],
         {"Database,GroupsSync", "Database,GroupsSyncing", "Database,GroupsPending", "Database,GroupsStatusUnavailable"}),
    ]:
        result = yatest.common.execute(
            ["bash", "--noprofile", "--norc", "-c", complete_command, "completion", str(bash_completion), ydb_bin(), *words],
            env=dict(os.environ, BASH_ENV=""),
        )
        # COMPREPLY contains shell-quoted words ready to insert into the command line.
        candidates = shlex.split(result.std_out.decode("utf-8"))
        assert set(candidates) == expected, words

    graph = json.loads(yatest.common.execute([*command, "json"]).std_out)
    tablet = graph["handlers"]["admin"]["handlers"]["tablet"]
    assert tablet["handlers"]["execute"]["options"]["--file"] == "file"

    # An explicit target overrides the login shell.
    zsh = yatest.common.execute([*command, "zsh"], env=env)
    script = zsh.std_out.decode("utf-8")
    assert script.startswith("#compdef ydb\n")
    assert "'consumer':" in script
    assert "'json-array':" in script
    assert "'json-stream-concat':" in script
    if zsh_binary := shutil.which("zsh"):
        zsh_completion = tmp_path / "_ydb"
        zsh_completion.write_bytes(zsh.std_out)
        yatest.common.execute([zsh_binary, "-f", "-n", str(zsh_completion)])


def test_shell_completion_errors():
    command = [ydb_bin(), "config", "completion"]
    env = os.environ.copy()
    env.pop("SHELL", None)
    # Keep redirected script files empty when auto-detection fails.
    for shell_env in (env, dict(env, SHELL="/bin/sh")):
        result = yatest.common.execute(command, env=shell_env, check_exit_code=False)
        assert result.exit_code != 0 and not result.std_out
        assert b"ydb config completion bash >" in result.std_err
        assert b"ydb config completion zsh >" in result.std_err

    result = yatest.common.execute([*command, "sh"], env=dict(env, SHELL="/bin/bash"), check_exit_code=False)
    assert result.exit_code != 0 and not result.std_out
    assert b"Unknown shell name" in result.std_err and b'"sh"' in result.std_err


def test_s3_item_mapping_and_encryption_errors():
    # Validate a selective transfer locally. Invalid options must fail before contacting either service.
    def rejected(command, args, expected, key=None):
        env = dict(os.environ, AWS_ACCESS_KEY_ID="test-id", AWS_SECRET_ACCESS_KEY="test-secret")
        env.pop("YDB_ENCRYPTION_KEY_FILE", None)
        env.pop("YDB_ENCRYPTION_KEY", None)
        if key:
            env["YDB_ENCRYPTION_KEY"] = key
        result = yatest.common.execute([
            ydb_bin(), "-e", "grpc://localhost:1", "-d", "/Root", command, "s3",
            "--s3-endpoint", "localhost:1", "--bucket", "backups", *args,
        ], env=env, check_exit_code=False)
        error = result.std_err.decode("utf-8")
        assert result.exit_code != 0 and expected in error, error
        if key:
            assert key not in error and key.encode() not in result.std_out

    # Both commands advertise the same mapping aliases, but the S3 prefix changes sides.
    for command in ("export", "import"):
        help_text = yatest.common.execute([ydb_bin(), command, "s3", "-hh"]).std_out.decode("utf-8")
        help_text = " ".join(help_text.split())
        source = "Source (aliases: source, src, s)"
        destination = "Destination (aliases: destination, dst, d)"
        prefix, table = (destination, source) if command == "export" else (source, destination)
        assert f"{prefix} [Required] S3 object key prefix" in help_text
        assert f"{table} [Required] Database path" in help_text

    rejected("export", ["--item", "src=orders"], 'Missing required property "Destination"')
    rejected("export", ["--item", "src=orders,dst=latest,destination=archive"], 'Duplicate value for "Destination"')
    mapping = ["--item", "src=latest,dst=orders_copy"]
    rejected("import", mapping + ["--list"], "Cannot use --item parameter with --list")
    rejected("import", mapping + ["--include", "orders"], "Both --item and --include")

    # The same malformed environment variable must be diagnosed without exposing its contents.
    invalid_key = "not-a-hexadecimal-key"
    rejected("export", ["--destination-prefix", "latest", "--encryption-algorithm", "AES-128-GCM"],
             "Failed to decode encryption key from hex", invalid_key)
    rejected("import", ["--source-prefix", "latest"], "Failed to decode encryption key from hex", invalid_key)


class TestConnectionDiagnostics(BaseCliTestWithDatabase):
    def test_collect_cluster_health_report(self, tmp_path):
        execute = self.execute_ydb_cli_command
        endpoints = execute(["discovery", "list"]).stdout.splitlines()
        assert any(line.split()[0].endswith(f":{self.grpc_port()}") for line in endpoints), endpoints

        identity = execute(["discovery", "whoami", "--all"], env=dict(os.environ, YDB_TOKEN="root@builtin")).stdout
        assert "User SID: root@builtin" in identity
        assert "Administration" in identity.split("Access levels:")[1].splitlines()

        summary = execute(["monitoring", "healthcheck", "--no-merge"])
        assert summary.stdout.startswith("Healthcheck status: ")
        status = summary.stdout.split(": ", 1)[1].strip()
        assert status in ("GOOD", "DEGRADED", "MAINTENANCE_REQUIRED", "EMERGENCY")
        if status != "GOOD":
            assert "--format json" in summary.stderr

        health = json.loads(execute(["monitoring", "healthcheck", "--verbose", "--no-cache", "--format", "json"]).stdout)
        assert health["self_check_result"] in ("GOOD", "DEGRADED", "MAINTENANCE_REQUIRED", "EMERGENCY")
        assert self.root_dir in [db["name"] for db in health["database_status"]]

        node_schema = execute(["scheme", "describe", ".sys/nodes", "--format", "proto-json-base64"]).stdout
        columns = {col["name"] for col in json.loads(node_schema)["columns"]}
        assert {"NodeId", "Host", "Port", "UpTime"} <= columns

        archive = tmp_path / "diagnostics.tar"
        execute(["admin", "cluster", "diagnostics", "collect", "--duration", "5", "--output", str(archive)])
        with tarfile.open(archive) as diagnostics:
            settings = json.load(diagnostics.extractfile("cluster_state_fetch_parameters.json"))
            assert settings["DurationSeconds"] == 5 and settings["PeriodSeconds"] == 0
            # The operator can hand off a compressed cluster snapshot without unpacking the whole archive.
            assert diagnostics.extractfile("cluster_state.json.zst").read(4) == bytes.fromhex("28 b5 2f fd")

    def test_compare_transport_latency_under_load(self):
        # Establish that the transport works before measuring it at two concurrency levels.
        ping = self.execute_ydb_cli_command(["debug", "ping", "--kind", "PlainGrpc", "--count", "3", "--interval", "0"])
        assert "Total: 3, failed: 0" in ping.stdout
        assert "From GRPC callback to this client:" in ping.stdout

        result = self.execute_ydb_cli_command([
            "debug", "latency", "--kind", "PlainGrpc", "--interval", "2",
            "--min-inflight", "1", "--max-inflight", "2", "--format", "CSV",
        ])
        samples = {}
        for section in result.stdout.strip().split("\n\n"):
            metric, header, values = section.splitlines()
            assert header == "Kind,1,2"
            kind, single, concurrent = values.split(",")
            assert kind == "PlainGrpc"
            assert metric not in samples, section
            samples[metric] = (int(single), int(concurrent))
        for i in range(2):
            assert 0 <= samples["Latencies, p50"][i] <= samples["Latencies, p90"][i] <= samples["Latencies, p99"][i]
            assert samples["Throughputs"][i] > 0

    def test_check_query_path_and_record_latency(self):
        result = self.execute_ydb_cli_command([
            "debug", "ping", "--kind", "Select1", "--count", "2", "--interval", "0",
        ])
        assert "Total: 2, failed: 0" in result.stdout, result.stdout

        # Record a baseline for a live endpoint without expecting machine-specific timings.
        result = self.execute_ydb_cli_command([
            "debug", "latency", "--kind", "Select1", "--interval", "3",
            "--min-inflight", "1", "--max-inflight", "1", "--percentile", "50", "--percentile", "99",
            "--format", "JSON",
        ])
        report = json.loads(result.stdout)
        sample, = report["RawResults"][0]["Select1"]
        assert sample["Inflight"] == 1
        assert 0 <= sample["p50"] <= sample["p99"]
        assert report["Throughputs"] == {"Select1": sample["Throughput"]}
        assert sample["Throughput"] > 0


class TestProfileWithInvalidCaFile:
    @classmethod
    def setup_class(cls):
        cls.profile_file = os.path.join(tempfile.gettempdir(), f"ydb_test_profile_{uuid.uuid4().hex}.yaml")
        cls.profile_name = "test"
        cls.invalid_ca_file = "/non/existent/ca/certificate.pem"
        result = cls.execute_ydb_cli_command(
            ["config", "profile", "create", cls.profile_name, "--ca-file", cls.invalid_ca_file]
        )
        assert result['exit_code'] == 0, f"Profile creation failed: {result['stderr']}"

    @classmethod
    def teardown_class(cls):
        if hasattr(cls, 'profile_file') and os.path.exists(cls.profile_file):
            os.remove(cls.profile_file)

    @classmethod
    def execute_ydb_cli_command(cls, args, stdin=None):
        full_args = ["--profile-file", cls.profile_file] + args
        execution = yatest.common.execute([ydb_bin()] + full_args, stdin=stdin, check_exit_code=False)
        result = {
            'stdout': execution.std_out.decode('utf-8') if execution.std_out else '',
            'stderr': execution.std_err.decode('utf-8') if execution.std_err else '',
            'exit_code': execution.exit_code
        }
        logger.debug("Command: %s", full_args)
        logger.debug("Exit code: %d", result['exit_code'])
        logger.debug("stdout:\n%s", result['stdout'])
        logger.debug("stderr:\n%s", result['stderr'])
        return result

    def test_local_command_with_invalid_ca_file_succeeds(self):
        result = self.execute_ydb_cli_command(
            ["-p", self.profile_name, "config", "profile", "get", self.profile_name]
        )
        assert result['exit_code'] == 0, f"Local command failed with exit code {result['exit_code']}: {result['stderr']}"
        assert "ca-file" in result['stdout'].lower() or self.invalid_ca_file in result['stdout']

    def test_connection_command_with_invalid_ca_file_fails(self):
        result = self.execute_ydb_cli_command(
            ["-p", self.profile_name, "sql", "-s", "SELECT 1"]
        )
        assert result['exit_code'] != 0, "Connection command should fail with invalid CA file"
        error_output = result['stderr'] + result['stdout']
        assert "ca" in error_output.lower() or "certificate" in error_output.lower()
