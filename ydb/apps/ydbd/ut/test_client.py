import os
import subprocess

import yatest.common


def _run(*args, **env):
    return subprocess.run(
        [yatest.common.binary_path("ydb/apps/ydbd/ydbd"), *args],
        env=dict(os.environ, NO_COLOR="1", YDB_TEST_DISABLE_MLOCK="1", **env),
        text=True,
        capture_output=True,
        timeout=30,
    )


def test_root_help_preserves_legacy_commands_and_lists_client():
    result = _run("-hh")
    assert result.returncode == 0, result.stderr
    help_text = result.stdout + result.stderr
    for name in ("server", "client", "db", "cms"):
        assert f"─ {name} " in help_text


def test_client_help_uses_invoked_binary():
    result = _run("client", "--help")
    assert result.returncode == 0, result.stderr
    help_text = result.stdout + result.stderr
    assert "ydbd client [options...]" in help_text
    assert "--endpoint" in help_text
    assert "─ scheme " in help_text


def test_client_uses_default_topic_codecs():
    result = _run("client", "topic", "write", "--help")
    assert result.returncode == 0, result.stderr
    help_text = result.stdout + result.stderr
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
