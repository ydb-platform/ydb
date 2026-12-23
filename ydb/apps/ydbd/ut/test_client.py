import os
import re
import socket
import subprocess

import pytest
import yatest.common


def _run(*args, binary=None, cwd=None, **env):
    return subprocess.run(
        [binary or yatest.common.binary_path("ydb/apps/ydbd/ydbd"), *args],
        cwd=cwd,
        env=dict(os.environ, NO_COLOR="1", YDB_TEST_DISABLE_MLOCK="1", **env),
        text=True,
        capture_output=True,
        timeout=30,
    )


def _help(*args):
    result = _run(*args)
    assert result.returncode == 0, result.stderr
    return result.stdout + result.stderr


def _commands(text):
    return re.findall(r"^[├└]─ (\S+)", text, re.MULTILINE)


@pytest.mark.parametrize("mode", ["-h", "--help", "-hh"])
def test_root_help_only_lists_public_commands(mode):
    assert _commands(_help(mode)) == ["server", "client", "tools"]


def test_legacy_root_options_only_in_detailed_help():
    short_help = _help("-h")
    detailed_help = _help("-hh")
    for option in (
        "server", "token", "token-file", "profile", "ca-file", "client-cert-file",
        "client-cert-key-file", "client-cert-key-password-file", "user", "password-file", "no-password",
        "allocator-info", "compatibility-info", "time", "progress",
    ):
        pattern = rf"--{option}(?![\w-])"
        assert not re.search(pattern, short_help), option
        assert re.search(pattern, detailed_help), option


@pytest.mark.parametrize(
    "path, commands",
    [
        ((), {"disk", "config", "scheme", "admin"}),
        (("disk",), {"info", "format", "obliterate"}),
        (("config",), {"validate"}),
        (("scheme",), {"execute"}),
        (("admin",), {"bs", "console"}),
    ],
)
def test_tools_help(path, commands):
    assert set(_commands(_help("tools", *path, "--help"))) == commands


def test_scheme_execute_connection_options_on_leaf(tmp_path):
    command = ("tools", "scheme", "execute")
    help_text = _help(*command, "--help")
    for option in ("--server", "--token-file", "--ca-file", "--txid"):
        assert option in help_text
    assert "Global options:" not in _help(*command, "-hh")

    # An empty TModifyScript exercises parsing without issuing any RPCs.
    script = tmp_path / "empty.textproto"
    script.write_text("# No operations.\n")
    endpoint = "grpc://127.0.0.1:1"
    missing_ca = str(tmp_path / "missing-ca.pem")
    current = _run(
        *command, "--server", endpoint, "-k", "test-token", "--txid", str(script),
        YDB_SERVER="grpcs://127.0.0.1:1", YDB_CA_FILE=missing_ca,
    )
    assert current.returncode == 0, current.stderr
    assert not current.stdout
    assert not current.stderr

    tls = _run(*command, str(script), YDB_SERVER="grpcs://127.0.0.1:1", YDB_CA_FILE=missing_ca)
    assert tls.returncode != 0
    assert "missing-ca.pem" in tls.stderr

    legacy = _run("-s", endpoint, "-k", "test-token", "db", "schema", "execute", "--txid", str(script))
    assert legacy.returncode == 0, legacy.stderr
    assert legacy.stdout == current.stdout
    assert " tools scheme execute instead." in legacy.stderr
    assert "test-token" not in legacy.stderr

    misplaced = _run("-s", endpoint, *command, str(script))
    assert misplaced.returncode != 0
    assert "after 'tools scheme execute'" in misplaced.stderr

    missing_token = str(tmp_path / "missing-token")
    invalid = _run(*command, "--token-file", missing_token, str(script))
    assert invalid.returncode != 0
    assert "missing-token" in invalid.stderr


def test_temporary_admin_tools_keep_root_connection_options():
    help_text = _help("-s", "grpc://127.0.0.1:1", "tools", "admin", "bs", "config", "--help")
    assert set(_commands(help_text)) == {"init", "invoke"}
    assert "Deprecated" not in help_text


@pytest.fixture
def run_alias(tmp_path):
    (tmp_path / "custom-ydb").symlink_to(yatest.common.binary_path("ydb/apps/ydbd/ydbd"))

    def run(*args):
        return _run(*args, binary="./custom-ydb", cwd=tmp_path)

    return run


def test_hidden_local_command_preserves_behavior_and_uses_actual_invocation(run_alias):
    args = ("config", "validate", "--current", "missing-current.yaml", "--candidate", "missing-candidate.yaml")
    current = run_alias("tools", *args)
    legacy = run_alias(*args)
    assert current.returncode != 0
    assert "missing-current.yaml" in current.stderr
    assert legacy.returncode == current.returncode
    assert legacy.stdout == current.stdout
    assert legacy.stderr == (
        "Warning: Deprecated; will be removed. Use ./custom-ydb tools config validate instead.\n" + current.stderr
    )


@pytest.mark.parametrize("sources, replacement", [
    (["--src", "/Root/one"], "scheme cp"),
    (["--src", "/Root/one", "--source", "/Root/two"], "tools copy"),
])
def test_legacy_copy_hint_uses_parsed_sources(run_alias, sources, replacement):
    # Missing destinations cause a local error before the RPC.
    result = run_alias("-s", "grpc://127.0.0.1:1", "db", "schema", "table", "copy", "--db", "/Root", *sources)
    assert result.returncode != 0
    assert f"Use ./custom-ydb client {replacement} instead" in result.stderr


@pytest.fixture
def run_legacy(run_alias):
    # Reserve the port without listening so no request can reach a database.
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        endpoint = f"grpc://127.0.0.1:{sock.getsockname()[1]}"

        def run(*args):
            result = run_alias("-s", endpoint, "-k", "private-token", *args)
            assert "private-token" not in result.stderr
            assert result.stderr.count("Warning: Deprecated") == 1
            return result

        yield run


@pytest.mark.parametrize("args, replacement", [
    (("db", "schema", "ls", "/Root"), "scheme ls"),
    (("db", "schema", "acl", "add", "/Root/table", "+R:alice"), "scheme permissions grant"),
    (("cms", "request", "restart", "service", "--user", "ops", "--host", "host-01", "--duration", "5", "storage"),
     "admin cluster maintenance lock host --node-type storage"),
])
def test_legacy_command_suggests_client_connection_help(run_legacy, args, replacement):
    result = run_legacy(*args)
    assert result.returncode != 0
    assert result.stderr.splitlines()[0] == (
        f"Warning: Deprecated; will be removed. Use ./custom-ydb client {replacement} instead. "
        "Connection options: ./custom-ydb client --help"
    )


@pytest.mark.parametrize("args", [
    ("cms", "request", "approve", "--user", "ops", "request-1"),
    ("db", "schema", "desc", "72075186232623600/1225"),
    ("db", "schema", "describe", "--tree", "/Root"),
    ("db", "schema", "acl", "add", "/Root/table", "+R:alice:-"),
    ("db", "schema", "access", "remove", "/Root/table", "+R:alice:C"),
    ("cms", "request", "replace", "device", "--user", "ops", "--host", "host-01", "--duration", "5",
     "--evict-vdisks", "/dev/disk1"),
    ("cms", "request", "restart", "host", "--user", "ops", "--duration", "5", "--tenant-policy", "none", "host-01"),
])
def test_legacy_command_without_equivalent_suggests_support(run_legacy, args):
    # Legacy describe can report connection failures on stderr with exit code 0.
    assert run_legacy(*args).stderr.splitlines()[0] == (
        "Warning: Deprecated; will be removed. If you still need this command, contact YDB support."
    )


@pytest.mark.parametrize("mode", ["-h", "-hh"])
def test_interconnect_not_listed_in_legacy_help(mode):
    assert "debug" not in _commands(_help("admin", mode))
    assert "interconnect" not in _commands(_help("admin", "debug", mode))


@pytest.mark.parametrize("name", ["interconnect", "ic"])
@pytest.mark.parametrize("args", [
    ("closeinputsession", "--node", "2"),
    ("closepeersocket", "--node", "2"),
    ("poisonsession", "--node", "2"),
    ("load", "--hops", "1,2", "--infly", "1", "--duration", "1s"),
    ("slowpoke", "--num-actors", "1", "--pool-id", "0", "--duration", "1s",
     "--sleep-min", "1ms", "--sleep-max", "2ms", "--reschedule-min", "1ms", "--reschedule-max", "2ms"),
])
def test_interconnect_only_warns_about_removal(run_legacy, name, args):
    result = run_legacy("admin", "debug", name, *args)
    assert result.stderr.splitlines()[0] == "Warning: Deprecated; will be removed."


def test_hidden_disk_diagnostics_are_not_deprecated(run_alias):
    result = run_alias("admin", "bs", "disk", "metadata", "read", "missing-disk")
    assert "missing-disk" in result.stderr + result.stdout
    assert "Deprecated" not in result.stderr


def test_client_help_uses_invoked_binary():
    help_text = _help("client", "--help")
    assert "ydbd client [options...]" in help_text
    assert "--endpoint" in help_text
    assert "─ scheme " in help_text


def test_client_uses_default_topic_codecs():
    help_text = _help("client", "topic", "write", "--help")
    for codec in ("RAW", "ZSTD", "GZIP"):
        assert codec in help_text
    assert "LZOP" not in help_text


def test_client_connection_is_independent_of_legacy_options(tmp_path):
    profile = tmp_path / "config.yaml"
    profile.write_text("{}")
    result = _run(
        "client", "--profile-file", str(profile), "-e", "grpc://127.0.0.1:2135",
        "-d", "/Root/orders", "config", "info", YDB_SERVER="invalid://legacy-host",
    )
    assert result.returncode == 0, result.stderr
    assert "endpoint: 127.0.0.1:2135" in result.stdout
    assert "database: /Root/orders" in result.stdout
    assert "legacy-host" not in result.stdout


def test_client_rejects_misplaced_server_options():
    result = _run("-s", "grpc://127.0.0.1:2135", "client", "config", "info")
    assert result.returncode != 0
    assert "Specify YDB CLI options after 'client'" in result.stderr
