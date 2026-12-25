#!/usr/bin/env python3

from __future__ import annotations

import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import upload_coverage  # noqa: E402


EXPIRED = "error - Codecov -- <Error><Code>ExpiredToken</Code><Details>Request signature expired</Details></Error>"


class UploadCoverageTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="codecov-upload-tests-")
        self.addCleanup(self.temporary.cleanup)
        self.directory = Path(self.temporary.name).resolve()
        self.root = self.directory / "checkout"
        self.root.mkdir()
        self.run_git(self.root, "init", "-q")
        self.sources = {
            "ydb/apps/ydb/main.cpp": b"int main() {\n    return 0;\n}\n",
            "ydb/public/lib/ydb_cli/common.h": b"// header\n\nint helper();\n",
        }
        for name, content in {
            **self.sources,
            "ydb/apps/ydb/experimental/ydb/main.cpp": b"int main() {}\n",
            "ydb/public/sdk/cpp/client.cpp": b"int sdk();\n",
            "ydb/library/backup/backup.cpp": b"int backup();\n",
            "unrelated/huge.cpp": b"int unrelated();\n" * 100,
            ".agents/private.txt": b"not part of coverage\n",
            ".github/codecov.yml": b"coverage:\n  status:\n    project: off\n",
        }.items():
            self.write(name, content)
        self.run_git(self.root, "add", "--all")
        self.report = self.directory / "coverage.lcov"
        self.write_report(list(self.sources))
        self.capture = self.directory / "capture.json"
        self.summary = self.directory / "summary.md"
        self.temp_dir = self.directory / "temporary"
        self.temp_dir.mkdir()
        self.cli = self.directory / "fake-codecov"
        self.cli.write_text(
            f"#!{sys.executable}\n"
            "import json, os, pathlib, subprocess, sys, time\n"
            "root = pathlib.Path.cwd()\n"
            "files = {str(p.relative_to(root)): p.read_bytes().hex() "
            "for p in root.rglob('*') if p.is_file()}\n"
            "data = {'cwd': str(root), 'args': sys.argv[1:], 'files': files, "
            "'git_env': {k: v for k, v in os.environ.items() if k.startswith('GIT_')}, "
            "'token_available': bool(os.environ.get('CODECOV_TOKEN'))}\n"
            "assert 'PR_CHECK_TOKEN' not in os.environ\n"
            "capture = pathlib.Path(os.environ['VALIDATION_CAPTURE_PATH'])\n"
            "previous = json.loads(capture.read_text()) if capture.exists() else {}\n"
            "attempt = previous.pop('attempt', 0) + 1\n"
            "assert not previous or previous == data, 'retry changed CLI input'\n"
            "capture.write_text(json.dumps(dict(data, attempt=attempt)))\n"
            "hang = os.environ.get('VALIDATION_HANG')\n"
            "if hang:\n"
            "    if hang == 'partial-line':\n"
            "        print('Upload stalled without a newline', end='', flush=True)\n"
            "    elif hang == 'closed-output':\n"
            "        os.close(1)\n"
            "        os.close(2)\n"
            "    elif hang == 'descendant':\n"
            "        subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])\n"
            "        sys.exit(0)\n"
            "    time.sleep(30)\n"
            "if not os.environ.get('VALIDATION_FAIL_BEFORE_PUT'):\n"
            "    print('Sending upload (1234 bytes) to storage')\n"
            "errors = json.loads(os.environ['VALIDATION_ERRORS'])\n"
            "if attempt <= len(errors):\n"
            "    print('https://storage.example/report?signature=secret-query ' "
            "+ os.environ['CODECOV_TOKEN'])\n"
            "    print(errors[attempt - 1])\n"
            "    sys.exit(7)\n",
            encoding="utf-8",
        )
        self.cli.chmod(0o755)

    @staticmethod
    def run_git(directory: Path, *args: str) -> None:
        subprocess.run(
            ["git", "-C", str(directory), *args],
            env=upload_coverage.clean_environment(os.environ),
            check=True, capture_output=True,
        )

    def write(self, name: str, content: bytes = b"int extra();\n") -> Path:
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
        return path

    def write_report(self, names: list[str], newline: str = "\n") -> None:
        text = "".join(
            f"TN:{newline}SF:{name}{newline}DA:1,1{newline}end_of_record{newline}"
            for name in names
        )
        self.report.write_bytes(text.encode())

    def arguments(self, *extra: str) -> list[str]:
        return [
            "--source-root", str(self.root), "--suite", "cli", "--report", str(self.report),
            "--temp-dir", str(self.temp_dir), "--cli", str(self.cli), "--",
            "--fail-on-error", "--git-service", "github", "--slug", "owner/repository",
            "--sha", "a" * 40, "--branch", "feature", "--flag", "cli",
            "--name", "cli-123-2", "--pull-request-number", "456", *extra,
        ]

    def invoke(self, *extra: str, errors=(), hang: str = "", allow_transient=False, verify=False) -> tuple[int, str]:
        self.capture.unlink(missing_ok=True)
        env = {
            "VALIDATION_CAPTURE_PATH": str(self.capture),
            "GITHUB_STEP_SUMMARY": str(self.summary),
            "CODECOV_TOKEN": "secret-repository-token",
            "PR_CHECK_TOKEN": "test-github-token", "GITHUB_REPOSITORY": "owner/repository",
            "GIT_DIR": str(self.root / ".git"),
            "GIT_WORK_TREE": str(self.root),
            "GIT_CONFIG_COUNT": "1", "GIT_CONFIG_KEY_0": "core.worktree",
            "GIT_CONFIG_VALUE_0": str(self.root),
            "VALIDATION_ERRORS": json.dumps(errors),
            "VALIDATION_HANG": hang,
        }
        output = io.StringIO()
        flags = ["--allow-transient-failure"] if allow_transient else []
        if verify:
            flags.extend(["--verify-pr", "456", "a" * 40])
        with mock.patch.dict(os.environ, env), contextlib.redirect_stdout(output), mock.patch("time.sleep"):
            code = upload_coverage.main(flags + self.arguments(*extra))
        return code, output.getvalue()

    def test_sources_accept_absolute_relative_duplicate_and_crlf_paths(self) -> None:
        names = list(self.sources)
        self.write_report([str(self.root / names[0]), names[1], names[0]], newline="\r\n")
        before = self.report.read_bytes()
        selected = upload_coverage.source_files(self.report, self.root, "cli")
        self.assertEqual(selected, {name: self.root / name for name in sorted(names)})
        self.assertEqual(self.report.read_bytes(), before)

    def test_staging_copies_exactly_measured_files_and_preserves_contents(self) -> None:
        stage = self.directory / "stage"
        stage.mkdir()
        selected = upload_coverage.source_files(self.report, self.root, "cli")
        upload_coverage.stage_sources(selected, stage)
        actual = {p.relative_to(stage).as_posix(): p.read_bytes()
                  for p in stage.rglob("*") if p.is_file()}
        self.assertEqual(actual, self.sources)
        self.assertFalse(any(p.is_symlink() for p in stage.rglob("*")))
        self.assertFalse((stage / ".git").exists())

    def test_rejects_invalid_outside_suite_missing_and_untracked_sources(self) -> None:
        self.write("ydb/apps/ydb/untracked.cpp")
        cases = [
            "", "../checkout/ydb/apps/ydb/main.cpp", "ydb/apps/ydb/../main.cpp",
            "ydb/apps/ydb/.git/config", "ydb/apps/ydb/.GIT/config",
            "ydb/apps/ydb/a\\b.cpp", "ydb/apps/ydb/control\x01.cpp",
            str(self.directory / "outside.cpp"), "ydb/apps/ydb/missing.cpp",
            "ydb/apps/ydb/untracked.cpp", "ydb/apps/ydb",
            "ydb/apps/ydb/experimental/ydb/main.cpp",
            "ydb/public/sdk/cpp/client.cpp", "ydb/library/backup/backup.cpp",
            "unrelated/huge.cpp", ".agents/private.txt",
        ]
        for name in cases:
            with self.subTest(name=name):
                self.write_report([name])
                with self.assertRaises(upload_coverage.UploadError):
                    upload_coverage.source_files(self.report, self.root, "cli")

    def test_rejects_empty_report(self) -> None:
        self.report.write_text("TN:\nend_of_record\n", encoding="utf-8")
        with self.assertRaisesRegex(upload_coverage.UploadError, "no source"):
            upload_coverage.source_files(self.report, self.root, "cli")

    def test_rejects_symlink_sources_and_symlink_parent_directories(self) -> None:
        target = self.root / "ydb/apps/ydb/main.cpp"
        for destination in (target, self.directory / "outside.cpp"):
            if not destination.exists():
                destination.write_text("int outside();\n", encoding="utf-8")
            link = self.root / "ydb/apps/ydb/link.cpp"
            link.symlink_to(destination)
            self.run_git(self.root, "add", str(link))
            self.write_report([str(link)])
            with self.assertRaises(upload_coverage.UploadError):
                upload_coverage.source_files(self.report, self.root, "cli")
            link.unlink()
        directory_link = self.root / "ydb/apps/ydb/alias"
        directory_link.symlink_to(target.parent, target_is_directory=True)
        self.write_report([str(directory_link / "main.cpp")])
        with self.assertRaises(upload_coverage.UploadError):
            upload_coverage.source_files(self.report, self.root, "cli")

    def test_rejects_nonregular_file(self) -> None:
        fifo = self.root / "ydb/apps/ydb/pipe.cpp"
        os.mkfifo(fifo)
        self.write_report([str(fifo)])
        with self.assertRaises(upload_coverage.UploadError):
            upload_coverage.source_files(self.report, self.root, "cli")

    def test_fake_cli_receives_exact_scope_metadata_config_and_clean_environment(self) -> None:
        before = self.report.read_bytes()
        code, output = self.invoke()
        self.assertEqual(code, 0, output)
        captured = json.loads(self.capture.read_text(encoding="utf-8"))
        self.assertEqual(captured["files"], {name: data.hex() for name, data in self.sources.items()})
        self.assertEqual(captured["git_env"], {})
        self.assertTrue(captured["token_available"])
        args = captured["args"]
        self.assertEqual(args[:4], ["--disable-telem", "--codecov-yml-path",
                                    str(self.root / ".github/codecov.yml"), "upload-coverage"])
        for option, value in {
            "--sha": "a" * 40, "--branch": "feature", "--flag": "cli",
            "--slug": "owner/repository", "--name": "cli-123-2",
            "--pull-request-number": "456", "--file": str(self.report),
            "--plugin": "noop", "--network-root-folder": captured["cwd"],
        }.items():
            self.assertEqual(args[args.index(option) + 1], value)
        self.assertIn("--disable-search", args)
        self.assertNotIn("--disable-file-fixes", args)
        self.assertEqual(self.report.read_bytes(), before)
        self.assertFalse(Path(captured["cwd"]).exists())
        self.assertEqual(list(self.temp_dir.iterdir()), [])
        self.assertIn("1234 bytes", self.summary.read_text(encoding="utf-8"))
        self.assertIn("success", self.summary.read_text(encoding="utf-8"))

    def test_failure_cleans_up_redacts_secrets_and_explains_expired_token(self) -> None:
        code, output = self.invoke(errors=[EXPIRED] * 3)
        self.assertEqual(code, 7, output)
        self.assertEqual(json.loads(self.capture.read_text())["attempt"], 3)
        self.assertIn("::error title=Codecov publication::", output)
        self.assertIn("ExpiredToken", output)
        self.assertIn("Tests were not rerun", output)
        self.assertNotIn("secret-repository-token", output)
        self.assertNotIn("secret-query", output)
        self.assertIn("?[REDACTED]", output)
        summary = self.summary.read_text(encoding="utf-8")
        self.assertIn("failed", summary)
        self.assertIn("expired upload URL", summary)
        self.assertFalse(Path(json.loads(self.capture.read_text())["cwd"]).exists())
        self.assertEqual(list(self.temp_dir.iterdir()), [])

    def test_retry_uses_the_same_report_and_stops_on_success(self) -> None:
        before = self.report.read_bytes()
        code, output = self.invoke(errors=[EXPIRED, "requests.exceptions.ReadTimeout: timed out"])
        self.assertEqual(code, 0, output)
        self.assertEqual(json.loads(self.capture.read_text())["attempt"], 3)
        self.assertEqual(self.report.read_bytes(), before)
        self.assertNotIn("::error", output)
        self.assertNotIn("secret-query", output)
        self.assertIn("Result: success", self.summary.read_text())

    @mock.patch("upload_coverage.http.client.HTTPSConnection")
    def test_verifies_pr_before_every_upload_and_stops_if_superseded(self, connect) -> None:
        connection = connect.return_value
        response = connection.getresponse.return_value
        response.status = 200
        current = {"state": "open", "base": {"ref": "main"}, "head": {"sha": "a" * 40}}
        changed = dict(current, head={"sha": "b" * 40})
        response.read.side_effect = [json.dumps(current), json.dumps(changed)]
        code, output = self.invoke(errors=[EXPIRED], verify=True)
        self.assertEqual(code, 0)
        self.assertIn("Skipped", output)
        self.assertEqual(connection.request.call_count, 2)
        self.assertEqual(connection.request.call_args.args, ("GET", "/repos/owner/repository/pulls/456"))
        self.assertEqual(json.loads(self.capture.read_text())["attempt"], 1)
        self.assertNotIn("test-github-token", output)

        response.read.side_effect = [json.dumps(dict(current, base={"ref": "other"}))]
        code, output = self.invoke(verify=True)
        self.assertEqual(code, 0)
        self.assertFalse(self.capture.exists())
        response.status = 403
        connect.reset_mock()
        code, output = self.invoke(verify=True, allow_transient=True)
        self.assertEqual(code, 1)
        self.assertEqual(connect.call_count, 1)
        self.assertIn("HTTP 403", output)
        self.assertFalse(self.capture.exists())

    @mock.patch("upload_coverage.http.client.HTTPSConnection")
    def test_pr_check_retries_without_spending_an_upload_attempt(self, connect) -> None:
        current = {"state": "open", "base": {"ref": "main"}, "head": {"sha": "a" * 40}}
        ok = mock.Mock(status=200)
        ok.read.return_value = json.dumps(current)
        responses = connect.return_value.getresponse
        responses.side_effect = [ok, mock.Mock(status=502), TimeoutError(), ok, ok]
        code, output = self.invoke(errors=[EXPIRED, EXPIRED], verify=True, allow_transient=True)
        self.assertEqual(code, 0, output)
        self.assertEqual(connect.call_count, 5)
        self.assertEqual(json.loads(self.capture.read_text())["attempt"], 3)
        self.assertIn("Result: success", self.summary.read_text())

        moved = mock.Mock(status=200)
        moved.read.return_value = json.dumps(dict(current, head={"sha": "b" * 40}))
        responses.side_effect = [ok, mock.Mock(status=502), moved]
        code, output = self.invoke(errors=[EXPIRED], verify=True, allow_transient=True)
        self.assertEqual(code, 0, output)
        self.assertIn("Skipped", output)
        self.assertEqual(json.loads(self.capture.read_text())["attempt"], 1)

    @mock.patch("upload_coverage.http.client.HTTPSConnection")
    def test_exhausted_pr_checks_never_start_the_cli(self, connect) -> None:
        for allow in (True, False):
            with self.subTest(allow=allow):
                connect.reset_mock()
                connect.return_value.getresponse.side_effect = [
                    ConnectionResetError(), TimeoutError(), mock.Mock(status=503),
                ]
                code, output = self.invoke(verify=True, allow_transient=allow)
                self.assertEqual(code, 0 if allow else 1)
                self.assertEqual(connect.call_count, 3)
                self.assertFalse(self.capture.exists())
                self.assertIn("::warning" if allow else "::error", output)
                self.assertIn("HTTP 503", output)
                self.assertIn("Attempts: 0", self.summary.read_text())

    @mock.patch("upload_coverage.http.client.HTTPSConnection")
    def test_pr_check_backoff_respects_the_shared_upload_deadline(self, connect) -> None:
        connect.return_value.getresponse.return_value.status = 502
        with mock.patch.object(upload_coverage, "UPLOAD_TIMEOUT_SECONDS", 1):
            code, output = self.invoke(verify=True, allow_transient=True)
        self.assertEqual(code, 0, output)
        self.assertEqual(connect.call_count, 1)
        self.assertLessEqual(connect.call_args.kwargs["timeout"], 1)
        self.assertFalse(self.capture.exists())

    def test_cli_exhausts_its_own_post_or_put_retries(self) -> None:
        for before_put in (True, False):
            with self.subTest(before_put=before_put), mock.patch.dict(
                os.environ, VALIDATION_FAIL_BEFORE_PUT="1" if before_put else "",
            ):
                error = "Exception: Request failed after too many retries. URL: https://storage.example/file?sig=private"
                code, output = self.invoke(errors=[error] * 3, allow_transient=True)
                self.assertEqual(code, 0)
                self.assertEqual(json.loads(self.capture.read_text())["attempt"], 3)
                self.assertIn("::warning title=Codecov publication::", output)
                self.assertNotIn("sig=private", output + self.summary.read_text())
                code, output = self.invoke(errors=[error, "401 Unauthorized"], allow_transient=True)
                self.assertEqual(code, 7)
                self.assertEqual(json.loads(self.capture.read_text())["attempt"], 2)

    def test_local_verdict_allows_exhausted_transient_failures_only(self) -> None:
        code, output = self.invoke(errors=[EXPIRED] * 3, allow_transient=True)
        self.assertEqual(code, 0, output)
        self.assertEqual(json.loads(self.capture.read_text())["attempt"], 3)
        self.assertIn("::warning title=Codecov publication::", output)
        self.assertIn("local LCOV", output)
        self.assertNotIn("::error", output)
        self.assertIn("failed", self.summary.read_text())
        self.assertNotIn("secret-query", self.summary.read_text())

        for errors in (["ExpiredToken.cpp"], ["Request failed. Retrying"], [EXPIRED, "401 Unauthorized"],
                       [EXPIRED + "\nInvalid config"]):
            with self.subTest(errors=errors):
                code, output = self.invoke(errors=errors, allow_transient=True)
                self.assertEqual(code, 7, output)
                self.assertEqual(json.loads(self.capture.read_text())["attempt"], len(errors))
                self.assertIn("::error title=Codecov publication::", output)
        self.write_report([])
        code, output = self.invoke(allow_transient=True)
        self.assertEqual(code, 1, output)
        self.assertFalse(self.capture.exists())

    def test_retry_backoff_cannot_exceed_the_upload_budget(self) -> None:
        with mock.patch.object(upload_coverage, "UPLOAD_TIMEOUT_SECONDS", 1):
            code, output = self.invoke(errors=[EXPIRED])
        self.assertEqual(code, 7, output)
        self.assertEqual(json.loads(self.capture.read_text())["attempt"], 1)

    def test_refuses_temporary_directory_inside_this_or_another_git_checkout(self) -> None:
        other = self.directory / "other-checkout"
        other.mkdir()
        self.run_git(other, "init", "-q")
        for parent in (self.root, other):
            with self.subTest(parent=parent):
                self.temp_dir = parent
                code, output = self.invoke()
                self.assertEqual(code, 1)
                self.assertIn("outside every Git repository", output)
                self.assertFalse(self.capture.exists())
                self.assertEqual(list(parent.glob("codecov-upload-*")), [])

    def test_timeout_interrupts_output_reads_wait_and_inherited_output(self) -> None:
        for hang in ("silent", "partial-line", "closed-output", "descendant"):
            with self.subTest(hang=hang), mock.patch.object(upload_coverage, "UPLOAD_TIMEOUT_SECONDS", 1):
                before = self.report.read_bytes()
                started = time.monotonic()
                code, output = self.invoke(hang=hang)
                self.assertLess(time.monotonic() - started, 10)
                self.assertEqual(code, 124, output)
                self.assertRegex(output, r"(?m)^::error title=Codecov publication::")
                self.assertIn("Codecov CLI timed out after 1s", output)
                self.assertIn("Tests were not rerun", output)
                self.assertIn("failed", self.summary.read_text(encoding="utf-8"))
                self.assertIn("timed out", self.summary.read_text(encoding="utf-8"))
                self.assertEqual(self.report.read_bytes(), before)
                self.assertFalse(Path(json.loads(self.capture.read_text())["cwd"]).exists())
                self.assertEqual(list(self.temp_dir.iterdir()), [])
                if hang == "partial-line":
                    self.assertIn("Upload stalled without a newline", output)

    def test_reserved_selection_arguments_cannot_broaden_scope(self) -> None:
        for option in (
            "--file=other.lcov", "-f", "-fother.lcov", "-f/path/to/other.lcov", "-f=other.lcov",
            "--network-root-folder=/", "--network-prefix=x",
            "--network-filter=y", "--plugin=gcov", "--disable-file-fixes",
            "--disable-search", "--recurse-submodules",
            "--files-search-direct-file", "--coverage-files-search-direct-file",
        ):
            with self.subTest(option=option):
                code, output = self.invoke(option)
                self.assertEqual(code, 1)
                self.assertIn("managed by this helper", output)
                self.assertFalse(self.capture.exists())

    def test_environment_removes_all_git_overrides_without_losing_upload_token(self) -> None:
        self.assertEqual(upload_coverage.clean_environment({
            "GIT_DIR": "repo", "GIT_COMMON_DIR": "repo", "GIT_CONFIG_KEY_0": "x",
            "GIT_CEILING_DIRECTORIES": "/", "CODECOV_TOKEN": "token", "PATH": "bin",
        }), {"CODECOV_TOKEN": "token", "PATH": "bin"})

    def test_output_redaction_preserves_useful_error_context(self) -> None:
        with mock.patch.dict(os.environ, {"CODECOV_TOKEN": "repository-secret"}):
            text = upload_coverage.safe_output(
                "ExpiredToken https://storage.example/report?X-Signature=abcdef&token=q "
                "repository-secret; https://codecov.io/path without query"
            )
        self.assertEqual(text, "ExpiredToken https://storage.example/report?[REDACTED] "
                         "[REDACTED]; https://codecov.io/path without query")


if __name__ == "__main__":
    unittest.main()
