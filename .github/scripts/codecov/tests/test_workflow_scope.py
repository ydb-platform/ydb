#!/usr/bin/env python3
"""Guard the workflow entry points as well as the selected coverage matrix."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


REPO_ROOT = Path(__file__).resolve().parents[4]
WORKFLOWS = REPO_ROOT / ".github" / "workflows"
PRODUCT_PATHS = [
    "ydb/public/sdk/cpp/**",
    "ydb/apps/ydb/**",
    "!ydb/apps/ydb/experimental/**",
    "ydb/public/lib/ydb_cli/**",
    "ydb/tests/functional/ydb_cli/**",
    "ydb/library/workload/**",
    ".github/actions/run_clang_codecov/**",
    ".github/actions/setup_ci_ydb_service_account_key_file_credentials/**",
    ".github/scripts/codecov/**",
    "!.github/scripts/codecov/tests/**",
    ".github/workflows/cpp_codecov.yml",
    ".github/codecov.yml",
]


def load_workflow(name: str) -> dict:
    # Normalize Ruby/Psych's YAML 1.1 boolean `on` key
    # before JSON serialization; YAML 1.2 parsers can instead preserve "on".
    result = subprocess.run(
        [
            "ruby", "-rjson", "-ryaml", "-e",
            "config = YAML.safe_load(File.read(ARGV.fetch(0)), aliases: false); "
            "config['on'] = config.delete(true) if config.key?(true); "
            "puts JSON.generate(config)",
            str(WORKFLOWS / name),
        ],
        check=True, text=True, capture_output=True,
    )
    return json.loads(result.stdout)


def path_is_selected(path: str, patterns: list[str]) -> bool:
    """Evaluate our deliberately restricted literal/trailing-/** allowlists."""
    selected = False
    for pattern in patterns:
        exclude = pattern.startswith("!")
        glob = pattern[1:] if exclude else pattern
        if glob.endswith("/**"):
            prefix = glob[:-2]
            if any(char in prefix for char in "*?[]+!"):
                raise AssertionError(f"Unsupported broad workflow pattern: {pattern}")
            matches = path.startswith(prefix)
        else:
            if any(char in glob for char in "*?[]+!"):
                raise AssertionError(f"Unsupported broad workflow pattern: {pattern}")
            matches = path == glob
        if matches:
            selected = not exclude
    return selected


class WorkflowScopeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.product = load_workflow("cpp_codecov.yml")
        cls.retry = load_workflow("cpp_codecov_checks.yml")

    def run_decide_step(self, paths: list[str], event: str = "pull_request_target") -> dict:
        """Execute the real YAML's shell selector, without building anything."""
        decide = next(
            step for step in self.product["jobs"]["detect"]["steps"]
            if step.get("id") == "decide"
        )
        with tempfile.TemporaryDirectory() as directory:
            changed = Path(directory) / "changed-files.txt"
            output = Path(directory) / "github-output.txt"
            changed.write_text("\n".join(paths) + "\n", encoding="utf-8")
            subprocess.run(
                ["bash", "-c", decide["run"]],
                cwd=REPO_ROOT,
                env={
                    **os.environ,
                    "EVENT_NAME": event,
                    "CHANGED_FILES_FILE": str(changed),
                    "GITHUB_OUTPUT": str(output),
                },
                check=True, text=True, capture_output=True,
            )
            return dict(line.split("=", 1) for line in output.read_text().splitlines())

    def test_detection_uses_the_source_branch_but_only_at_the_authorized_sha(self) -> None:
        step = next(s for s in self.product["jobs"]["detect"]["steps"] if s.get("id") == "inputs")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            upstream, fork, runner = root / "upstream", root / "author/ydb.git", root / "runner"

            def git(repo, *args):
                return subprocess.run(
                    ["git", "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
                     "-c", "core.hooksPath=/dev/null", "-c", "commit.gpgsign=false", *args],
                    cwd=repo, check=True, capture_output=True, text=True,
                ).stdout.strip()

            git(root, "init", "-q", str(upstream))
            git(upstream, "commit", "--allow-empty", "-qm", "base")
            base = git(upstream, "rev-parse", "HEAD")
            git(upstream, "update-ref", "refs/pull/42/head", base)  # GitHub's PR ref is stale.
            git(root, "clone", "-q", str(upstream), str(runner))
            git(root, "clone", "-q", str(upstream), str(fork))
            git(fork, "checkout", "-qb", "feature/tablet")
            path = "ydb/apps/ydb/main.cpp"
            (fork / path).parent.mkdir(parents=True)
            (fork / path).write_text("int main() {}\n")
            git(fork, "add", path)
            git(fork, "commit", "-qm", "CLI change")
            head = git(fork, "rev-parse", "HEAD")
            (runner / ".github").symlink_to(REPO_ROOT / ".github", target_is_directory=True)

            def collect(expected):
                return subprocess.run(
                    ["bash", "-c", step["run"]], cwd=runner, text=True, capture_output=True,
                    env={**os.environ, "GITHUB_SERVER_URL": root.as_uri(), "PR_REPOSITORY": "author/ydb",
                         "PR_HEAD_REF": "feature/tablet", "PR_NUMBER": "42", "PR_HEAD_SHA": expected,
                         "PR_BASE_SHA": base, "GITHUB_OUTPUT": str(root / "output"),
                         "RUNNER_TEMP": directory, "TMPDIR": directory},
                )

            # A real push after authorization must stop detection before emitting a patch.
            stale = collect(base)
            self.assertNotEqual(stale.returncode, 0)
            self.assertIn(head, stale.stdout)
            self.assertFalse((root / "output").exists())
            self.assertFalse((root / "codecov-patch.json").exists())

            current = collect(head)
            self.assertEqual(current.returncode, 0, current.stderr)
            self.assertEqual(git(runner, "rev-parse", "HEAD"), base)
            changed = Path((root / "output").read_text().strip().split("=", 1)[1])
            self.assertEqual(changed.read_text().splitlines(), [path])
            patch = json.loads((root / "codecov-patch.json").read_text())
            self.assertEqual(patch["head_sha"], head)
            self.assertEqual(patch["files"], {path: [[1, 1]]})

    def test_only_a_current_pr_can_start_coverage_or_publish_reports(self) -> None:
        action = load_workflow("../actions/run_clang_codecov/action.yaml")
        jobs = self.product["jobs"]
        stages = [(jobs["detect"], "pr"), (action["runs"], "pr_head"), (jobs["landing"], "landing_pr_head")]
        scripts = {key: next(s["with"]["script"] for s in stage["steps"] if s.get("id") == key)
                   for stage, key in stages}
        # Run the actual github-script steps. An obsolete run must neither
        # report a failure nor grant permission to build or publish anything.
        check = """
const assert = require('node:assert/strict');
const AsyncFunction = (async () => {}).constructor;
const scripts = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
const repo = {full_name: 'ydb-platform/ydb'};
const event = {state: 'open', number: 42, base: {ref: 'main', repo, sha: 'b'.repeat(40)},
               head: {ref: 'feature', repo, sha: process.env.EXPECTED_SHA}};
const context = {repo: {owner: 'ydb-platform', repo: 'ydb'}, payload: {pull_request: event}};
(async () => {
  for (const [key, script] of Object.entries(scripts)) {
    const run = new AsyncFunction('github', 'context', 'core', script);
    for (const pr of [event, {...event, state: 'closed'},
                      {...event, head: {...event.head, sha: 'c'.repeat(40)}},
                      {...event, base: {...event.base, ref: 'other'}}]) {
      const github = {rest: {pulls: {get: async () => ({data: pr})}}};
      const outputs = {};
      await run(github, context, {info() {}, setFailed: assert.fail, setOutput(k, v) { outputs[k] = v; }});
      if (pr !== event) assert.deepEqual(outputs, {});
      else if (key === 'pr') assert.equal(outputs.sha, event.head.sha);
      else assert.equal(outputs.current, 'true');
    }
  }
})().catch(err => { console.error(err); process.exitCode = 1; });
"""
        subprocess.run(["node", "-e", check], input=json.dumps(scripts), text=True, check=True,
                       env={**os.environ, "EXPECTED_SHA": "a" * 40, "PR_NUMBER": "42"})

    def test_product_events_have_exact_main_only_path_filters(self) -> None:
        events = self.product["on"]
        self.assertEqual(set(events), {"pull_request_target", "push"})
        for event, trigger in events.items():
            with self.subTest(event=event):
                self.assertEqual(trigger["branches"], ["main"])
                expected_paths = PRODUCT_PATHS if event == "push" else [
                    pattern for pattern in PRODUCT_PATHS if pattern != "!ydb/apps/ydb/experimental/**"
                ]
                self.assertEqual(trigger["paths"], expected_paths)
                self.assertNotIn("paths-ignore", trigger)
                self.assertNotIn("branches-ignore", trigger)
        self.assertEqual(
            set(events["pull_request_target"]["types"]),
            {"opened", "synchronize", "reopened", "closed", "labeled"},
        )

    def test_retry_reconciler_runs_only_for_coverage_pr_retries_and_reads_trusted_code(self) -> None:
        self.assertEqual(self.retry["on"], {"workflow_run": {
            "workflows": [r"Codecov C\+\+", r"Codecov C\+\+ (SDK / CLI / workload)"],
            "types": ["in_progress", "completed"],
        }})
        self.assertEqual(self.retry["permissions"], {})
        self.assertEqual(set(self.retry["jobs"]), {"reconcile"})
        self.assertEqual(self.product["name"], "Codecov C++")
        self.assertEqual(self.product["jobs"]["detect"]["name"], "Detect suites")
        self.assertEqual(
            self.product["jobs"]["coverage"]["name"],
            "${{ fromJSON('{\"cli\":\"CLI coverage\",\"cpp_sdk\":\"SDK coverage\","
            "\"cli_workload\":\"Workload coverage\"}')[matrix.suite] }}",
        )
        job = self.retry["jobs"]["reconcile"]
        self.assertEqual(job["if"],
                         "github.repository == 'ydb-platform/ydb' && "
                         "github.event.workflow_run.path == '.github/workflows/cpp_codecov.yml' && "
                         "github.event.workflow_run.event == 'pull_request_target' && "
                         "github.event.workflow_run.run_attempt > 1")
        self.assertEqual(job["permissions"], {**self.product["permissions"], "statuses": "write"})
        self.assertEqual(job["runs-on"], "ubuntu-latest")
        self.assertEqual(job["concurrency"], {
            "group": "cpp-coverage-status-${{ github.event.workflow_run.head_sha }}", "queue": "max",
        })
        self.assertEqual(self.product["jobs"]["patch"]["concurrency"], {
            "group": "cpp-coverage-status-${{ needs.detect.outputs.report_sha }}", "queue": "max",
        })
        checkout, reconcile = job["steps"]
        self.assertEqual(checkout["uses"], "actions/checkout@v5")
        self.assertEqual(checkout["with"]["ref"], "${{ github.workflow_sha }}")
        self.assertEqual(checkout["with"]["repository"], "${{ github.repository }}")
        self.assertIs(checkout["with"]["persist-credentials"], False)
        self.assertEqual(checkout["with"]["sparse-checkout"].splitlines(), [
            ".github/scripts/codecov/coverage_status.js",
            ".github/scripts/codecov/reconcile_coverage_retry.js",
        ])
        self.assertEqual(reconcile["uses"], "actions/github-script@v8")
        self.assertIn("reconcile_coverage_retry.js", reconcile["with"]["script"])

    def test_unrelated_changes_do_not_start_coverage_and_select_nothing(self) -> None:
        paths = [
            "README.md", "docs/coverage.md", "ydb/docs/en/core/reference/index.md",
            "ydb/core/base/appdata.cpp", "contrib/libs/openssl/ssl/ssl_lib.c",
            "util/system/file.cpp", "yql/essentials/core/yql_expr.cpp",
            ".github/workflows/build.yml", ".github/scripts/unrelated_helper.py",
            ".github/config/muted_ya.txt", ".github/codecov.yml.bak",
            "ydb/apps/ydbx/main.cpp", "ydb/public/sdk/cppx/client.cpp",
            "ydb/public/lib/ydb_clix/main.cpp", "ydb/library/workloads/main.cpp",
        ]
        for path in paths:
            with self.subTest(path=path):
                self.assertFalse(path_is_selected(path, PRODUCT_PATHS))
        result = self.run_decide_step(paths)
        self.assertEqual(json.loads(result["matrix"]), [])
        self.assertEqual(result["should_run"], "false")

    def test_reverting_stable_cli_changes_admits_pr_update_and_skips_coverage(self) -> None:
        experimental = "ydb/apps/ydb/experimental/ydb/main.cpp"
        self.assertEqual(
            json.loads(self.run_decide_step(["ydb/apps/ydb/main.cpp", experimental])["matrix"]),
            ["cli"],
        )
        events = self.product["on"]
        self.assertTrue(path_is_selected(experimental, events["pull_request_target"]["paths"]))
        self.assertFalse(path_is_selected(experimental, events["push"]["paths"]))
        result = self.run_decide_step([experimental])
        self.assertEqual(json.loads(result["matrix"]), [])
        self.assertEqual(result["should_run"], "false")

    def test_helper_tests_and_retry_workflow_never_start_product_coverage(self) -> None:
        paths = [
            ".github/scripts/codecov/tests/test_helpers.py",
            ".github/scripts/codecov/tests/offline_workflow.yml",
            ".github/scripts/codecov/tests/fixtures/cli.cpp",
            ".github/workflows/cpp_codecov_checks.yml",
        ]
        for path in paths:
            with self.subTest(path=path):
                self.assertFalse(path_is_selected(path, PRODUCT_PATHS))
        result = self.run_decide_step(paths)
        self.assertEqual(json.loads(result["matrix"]), [])
        self.assertEqual(result["should_run"], "false")

    def test_product_prs_select_only_changed_components(self) -> None:
        cases = [
            (["ydb/apps/ydb/main.cpp"], ["cli"]),
            (["ydb/public/lib/ydb_cli/commands.cpp"], ["cli"]),
            (["ydb/tests/functional/ydb_cli/test_cli.py"], ["cli"]),
            (["ydb/public/sdk/cpp/client.cpp"], ["cpp_sdk"]),
            (["ydb/library/workload/tpcc.cpp"], ["cli_workload"]),
            (["ydb/apps/ydb/main.cpp", "ydb/public/sdk/cpp/client.cpp"], ["cli", "cpp_sdk"]),
        ]
        for paths, expected in cases:
            with self.subTest(paths=paths):
                for path in paths:
                    self.assertTrue(path_is_selected(path, PRODUCT_PATHS))
                # Adding documentation/helper tests cannot broaden the matrix.
                result = self.run_decide_step(paths + [
                    "README.md", ".github/scripts/codecov/tests/test_helpers.py",
                ])
                self.assertEqual(json.loads(result["matrix"]), expected)
                self.assertEqual(result["should_run"], "true")

    def test_runtime_infrastructure_selects_all_components(self) -> None:
        paths = [
            ".github/actions/run_clang_codecov/action.yaml",
            ".github/actions/setup_ci_ydb_service_account_key_file_credentials/action.yaml",
            ".github/scripts/codecov/run_coverage.py",
            ".github/workflows/cpp_codecov.yml", ".github/codecov.yml",
        ]
        for path in paths:
            with self.subTest(path=path):
                self.assertTrue(path_is_selected(path, PRODUCT_PATHS))
                result = self.run_decide_step([path])
                self.assertEqual(json.loads(result["matrix"]), ["cli", "cli_workload", "cpp_sdk"])

    def test_relevant_main_push_is_full_but_product_job_requires_a_nonempty_matrix(self) -> None:
        path = "ydb/apps/ydb/main.cpp"
        self.assertTrue(path_is_selected(path, self.product["on"]["push"]["paths"]))
        result = self.run_decide_step([path], event="push")
        self.assertEqual(json.loads(result["matrix"]), ["cli", "cli_workload", "cpp_sdk"])
        condition = self.product["jobs"]["coverage"]["if"]
        self.assertIn("needs.detect.result == 'success'", condition)
        self.assertIn("needs.detect.outputs.should_run == 'true'", condition)


if __name__ == "__main__":
    unittest.main()
