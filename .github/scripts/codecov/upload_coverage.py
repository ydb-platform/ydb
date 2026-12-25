#!/usr/bin/env python3
"""Upload unchanged LCOV without collecting metadata for the entire checkout.

Codecov CLI's --file/--disable-search restrict reports, not source-file metadata.
Run the official CLI outside Git with copies of exactly the LCOV sources. Keep
file fixes enabled: each measured source retains its original contents and
repository-relative name. The report and trusted config remain outside the scan.
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
from pathlib import Path
import re
import shutil
import signal
import ssl
import subprocess
import sys
import tempfile
import threading
import time
from typing import NamedTuple

from codecov_suites import COVERAGE_EXCLUDE_REGEXP, SUITES


UPLOAD_TIMEOUT_SECONDS = 15 * 60
MAX_UPLOAD_ATTEMPTS = 3
MAX_PR_CHECK_ATTEMPTS = 3


class UploadError(Exception):
    """An upload cannot be prepared without changing or broadening its scope."""


class TransientPRCheckError(UploadError):
    """A temporary GitHub failure; never permission to upload without checking."""


def clean_environment(environ: dict[str, str]) -> dict[str, str]:
    # Git discovery must depend on cwd, not an inherited GIT_DIR/config override.
    # Neither Git nor Codecov needs the read-only token used to check the PR.
    return {key: value for key, value in environ.items()
            if not key.startswith("GIT_") and key != "PR_CHECK_TOKEN"}


def git(directory: Path, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["git", "--literal-pathspecs", "-C", str(directory), *args],
        env=clean_environment(os.environ), capture_output=True, timeout=30,
    )


def source_files(report: Path, source_root: Path, suite: str) -> dict[str, Path]:
    """Validate every SF record before copying any source or invoking Codecov."""
    source_root = source_root.resolve(strict=True)
    checkout = git(source_root, "rev-parse", "--show-toplevel")
    if checkout.returncode or Path(os.fsdecode(checkout.stdout).strip()).resolve() != source_root:
        raise UploadError("source root must be the Git checkout root")

    files = {}
    with report.open(encoding="utf-8") as stream:
        for line in stream:
            if not line.startswith("SF:"):
                continue
            name = line[3:].rstrip("\r\n")
            if (not name or "\\" in name or any(ord(char) < 32 or ord(char) == 127 for char in name)
                    or any(part == ".." or part.casefold() == ".git" for part in name.split("/"))):
                raise UploadError("LCOV contains an invalid source path")
            path = Path(name)
            if not path.is_absolute():
                path = source_root / path
            try:
                relative = path.relative_to(source_root).as_posix()
            except ValueError as exc:
                raise UploadError("LCOV source is outside the checkout") from exc
            if (not any(relative.startswith(prefix) for prefix in SUITES[suite]["lcov_prefixes"])
                    or re.search(COVERAGE_EXCLUDE_REGEXP, relative)):
                raise UploadError(f"LCOV source is outside suite {suite}: {relative}")
            if not path.is_file() or path.resolve(strict=True) != path:
                raise UploadError(f"LCOV source is missing, not regular, or uses a symlink: {relative}")
            files[relative] = path
    if not files:
        raise UploadError("LCOV contains no source files")

    # Check only the selected paths; never publish the full Git index/network.
    names = sorted(files)
    tracked = set()
    for start in range(0, len(names), 128):
        result = git(source_root, "ls-files", "--stage", "-z", "--", *names[start:start + 128])
        if result.returncode:
            raise UploadError("could not validate tracked LCOV sources")
        for record in result.stdout.split(b"\0"):
            if not record:
                continue
            metadata, name = record.split(b"\t", 1)
            mode, _, stage = metadata.split()
            if mode not in {b"100644", b"100755"} or stage != b"0":
                raise UploadError("LCOV sources must be regular tracked files without conflicts")
            tracked.add(os.fsdecode(name))
    if tracked != set(files):
        raise UploadError("LCOV contains an untracked source file")
    return {name: files[name] for name in names}


def stage_sources(files: dict[str, Path], directory: Path) -> None:
    for name, source in files.items():
        destination = directory / name
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, destination)


def safe_output(text: str) -> str:
    # Codecov exceptions can contain signed storage URLs. Keep the host/path,
    # but never echo a query signature or the repository upload token.
    text = re.sub(r"(https?://[^\s<>\"'?]+)\?[^\s<>\"']+", r"\1?[REDACTED]", text)
    token = os.environ.get("CODECOV_TOKEN", "")
    return text.replace(token, "[REDACTED]") if token else text


def annotation(message: str, *, warning: bool = False) -> None:
    text = safe_output(message).replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")
    level = "warning" if warning else "error"
    print(f"::{level} title=Codecov publication::{text}", flush=True)


class UploadResult(NamedTuple):
    code: int
    attempts: int
    payload_bytes: int | None
    reason: str
    transient: bool = False


def transient_failure(last_line: str, payload_bytes: int | None) -> str | None:
    # Match the terminal error only. A CLI retry message or a filename containing
    # "ExpiredToken" must not mask a subsequent authentication or config error.
    if payload_bytes and "<Error><Code>ExpiredToken</Code>" in last_line:
        return "ExpiredToken: Codecov storage rejected an expired upload URL"
    # codecov-cli 11.3.1 wraps exhausted connection, timeout and HTTP 5xx
    # retries in the same exception for both the initial POST and storage PUT.
    if last_line.startswith("Exception: Request failed after too many retries. URL: https://"):
        return "Codecov CLI exhausted its network or server error retries"
    if re.match(r"^(?:requests\.exceptions\.(?:ReadTimeout|ConnectTimeout)|"
                r"urllib3\.exceptions\.(?:ReadTimeoutError|ConnectTimeoutError)|ConnectionResetError):", last_line):
        return "Codecov connection timed out or was reset"
    return None


def pr_is_current(number: str, head: str, timeout: float) -> bool:
    """Check immediately before each CLI launch, including after upload backoff."""
    repo = os.environ.get("GITHUB_REPOSITORY", "")
    token = os.environ.get("PR_CHECK_TOKEN", "")
    if (not re.fullmatch(r"[a-zA-Z0-9_.-]+/[a-zA-Z0-9_.-]+", repo) or not token
            or not re.fullmatch(r"[1-9][0-9]*", number) or not re.fullmatch(r"[a-f0-9]{40}", head)):
        raise UploadError("Missing or invalid PR verification inputs")
    # Use the GitHub API directly; never follow redirects with the token.
    connection = http.client.HTTPSConnection("api.github.com", timeout=timeout)
    try:
        connection.request("GET", f"/repos/{repo}/pulls/{number}", headers={
            "User-Agent": "ydb-coverage", "Authorization": f"Bearer {token}",
        })
        response = connection.getresponse()
        if response.status != 200:
            error = TransientPRCheckError if 500 <= response.status < 600 else UploadError
            raise error(f"Could not verify the current PR head: GitHub returned HTTP {response.status}")
        pr = json.load(response)
        return pr["state"] == "open" and pr["base"]["ref"] == "main" and pr["head"]["sha"] == head
    except (ssl.SSLCertVerificationError, ValueError, KeyError, TypeError) as exc:
        raise UploadError("Could not verify the current PR head with GitHub") from exc
    except (OSError, http.client.HTTPException) as exc:
        raise TransientPRCheckError(f"GitHub PR head check failed: {type(exc).__name__}") from exc
    finally:
        connection.close()


def check_pr_before_upload(number: str, head: str, deadline: float, uploads: int) -> UploadResult | None:
    """Retry the GitHub read separately; only a verified current head can proceed."""
    for check in range(1, MAX_PR_CHECK_ATTEMPTS + 1):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        try:
            if not pr_is_current(number, head, timeout=min(remaining, 15)):
                return UploadResult(0, uploads, None, "Skipped: PR closed, changed target or moved to another commit")
            if time.monotonic() >= deadline:
                break
            return None
        except TransientPRCheckError as exc:
            delay = 2 ** check
            if check == MAX_PR_CHECK_ATTEMPTS or time.monotonic() + delay >= deadline:
                return UploadResult(1, uploads, None, str(exc), transient=True)
            print(f"PR check {check}/{MAX_PR_CHECK_ATTEMPTS}: {exc}. Retrying in {delay}s.", flush=True)
            time.sleep(delay)
    return UploadResult(124, uploads, None, "Codecov upload budget exhausted")


def upload(args: argparse.Namespace) -> int:
    source_root = args.source_root.resolve(strict=True)
    report = args.report.resolve(strict=True)
    config = (args.config or source_root / ".github/codecov.yml").resolve(strict=True)
    if not config.is_file():
        raise UploadError("Codecov config is not a regular file")
    files = source_files(report, source_root, args.suite)
    executable = shutil.which(args.cli)
    if not executable:
        raise UploadError("Codecov CLI is unavailable")
    executable = str(Path(executable).resolve(strict=True))
    cli_args = args.upload_args
    if cli_args[:1] == ["--"]:
        cli_args = cli_args[1:]
    if not cli_args:
        raise UploadError("Codecov commit/flag metadata arguments are missing")
    # These options are owned here, so another report/root cannot be appended.
    reserved = {"--file", "-f", "--files-search-direct-file", "--coverage-files-search-direct-file",
                "--network-root-folder", "--network-filter", "--network-prefix", "--plugin",
                "--disable-file-fixes", "--disable-search", "--recurse-submodules"}
    if any(arg.split("=", 1)[0] in reserved or arg.startswith("-f") for arg in cli_args):
        raise UploadError("report selection and source metadata options are managed by this helper")

    with tempfile.TemporaryDirectory(prefix="codecov-upload-", dir=args.temp_dir) as temporary:
        directory = Path(temporary).resolve()
        if git(directory, "rev-parse", "--git-dir").returncode == 0:
            raise UploadError("upload temporary directory must be outside every Git repository")
        stage_sources(files, directory)
        print(f"Codecov upload: {len(files)} measured source files only; "
              f"LCOV unchanged ({report.stat().st_size} bytes); file fixes enabled.", flush=True)
        command = [
            executable, "--disable-telem", "--codecov-yml-path", str(config),
            "upload-coverage", *cli_args,
            "--file", str(report), "--disable-search", "--plugin", "noop",
            "--network-root-folder", str(directory),
        ]
        started = time.monotonic()
        result = publish(command, directory, started + UPLOAD_TIMEOUT_SECONDS, args.verify_pr)
        elapsed = time.monotonic() - started
        warning = args.allow_transient_failure and result.transient
        if result.code:
            annotation(f"{args.suite}: coverage report is ready, but publication failed "
                       f"after {result.attempts} attempt(s): {result.reason}. Tests were not rerun."
                       + (" Patch coverage will use local LCOV." if warning else ""), warning=warning)
        elif result.reason:
            print(result.reason, flush=True)
        summary = os.environ.get("GITHUB_STEP_SUMMARY")
        if summary:
            with open(summary, "a", encoding="utf-8") as stream:
                stream.write(f"### Codecov publication: {args.suite}\n\n"
                             f"- Sources: {len(files)} measured files; no repository-wide scan.\n"
                             f"- LCOV: {report.stat().st_size} bytes, unchanged; file fixes enabled.\n"
                             f"- Upload payload: {result.payload_bytes or 'not reported'} bytes.\n"
                             f"- Attempts: {result.attempts}. Duration: {elapsed:.1f}s.\n"
                             f"- Result: {'failed — ' + result.reason if result.code else result.reason or 'success'}.\n\n")
        return 0 if warning else result.code


def publish(command: list[str], directory: Path, deadline: float, verify_pr: list[str] | None = None) -> UploadResult:
    # Start a new CLI process to request a fresh signed URL for the same report.
    # Share one timeout across attempts, including the backoff.
    for attempt in range(1, MAX_UPLOAD_ATTEMPTS + 1):
        if verify_pr:
            stopped = check_pr_before_upload(*verify_pr, deadline, attempt - 1)
            if stopped is not None:
                return stopped
        last_line = ""
        payload_bytes = None
        timed_out = threading.Event()
        with subprocess.Popen(
            command, cwd=directory, env=clean_environment(os.environ),
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
            encoding="utf-8", errors="replace", start_new_session=True,
        ) as process:
            def stop_upload_processes() -> None:
                try:
                    # Kill descendants too: they may keep stdout open after
                    # the CLI exits and prevent the reader from reaching EOF.
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass

            def expire() -> None:
                timed_out.set()
                stop_upload_processes()

            # A timeout on wait() alone cannot interrupt a blocked stdout read.
            watchdog = threading.Timer(max(0, deadline - time.monotonic()), expire)
            watchdog.daemon = True
            watchdog.start()
            try:
                for line in process.stdout:
                    if line.strip():
                        last_line = line.strip()
                    size = re.search(r"Sending upload \((\d+) bytes\)", line)
                    if size:
                        payload_bytes = int(size[1])
                    # A killed CLI can leave a partial last line. The GitHub
                    # error annotation below must start on its own line.
                    print(safe_output(line), end="" if line.endswith("\n") else "\n", flush=True)
                code = process.wait()
            except BaseException:
                # Popen.__exit__ waits for the child, including when streaming
                # fails. Stop it before cancelling the watchdog below.
                stop_upload_processes()
                raise
            finally:
                watchdog.cancel()
                watchdog.join()
        if timed_out.is_set():
            reason = f"Codecov CLI timed out after {UPLOAD_TIMEOUT_SECONDS:g}s; upload processes stopped"
            return UploadResult(124, attempt, payload_bytes, reason)
        if not code:
            return UploadResult(0, attempt, payload_bytes, "")
        transient = transient_failure(last_line, payload_bytes) if code > 0 else None
        if not transient:
            return UploadResult(code if code > 0 else 128 - code, attempt, payload_bytes, f"CLI exit code {code}")
        delay = 2 ** attempt
        if attempt == MAX_UPLOAD_ATTEMPTS or time.monotonic() + delay >= deadline:
            return UploadResult(code, attempt, payload_bytes, transient, transient=True)
        print(f"Codecov attempt {attempt}/{MAX_UPLOAD_ATTEMPTS}: {transient}. "
              f"Retrying publication only in {delay}s.", flush=True)
        time.sleep(delay)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-root", type=Path, default=Path.cwd())
    parser.add_argument("--suite", required=True, choices=sorted(SUITES))
    parser.add_argument("--report", required=True, type=Path)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--temp-dir", type=Path)
    parser.add_argument("--cli", default="codecovcli")
    parser.add_argument("--verify-pr", nargs=2, metavar=("NUMBER", "HEAD_SHA"),
                        help="Verify that the PR still targets main at this commit before every upload")
    parser.add_argument("--allow-transient-failure", action="store_true",
                        help="Warn on exhausted network retries when a PR has an independent LCOV verdict")
    parser.add_argument("upload_args", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)
    try:
        return upload(args)
    except (UploadError, OSError, ValueError, subprocess.SubprocessError) as exc:
        annotation(f"Could not prepare or send the unchanged coverage report: {exc}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
