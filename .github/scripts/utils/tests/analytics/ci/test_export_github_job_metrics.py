#!/usr/bin/env python3
"""Unit tests for GitHub job-metrics collector helpers."""

from __future__ import annotations

import os
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "analytics"))

from github_actions import ci_metrics  # noqa: E402
from github_actions import export_github_job_metrics  # noqa: E402
from github_actions import state  # noqa: E402
from github_actions.github_api import NotFound, RateLimitExhausted  # noqa: E402
from github_actions.export_github_job_metrics import (  # noqa: E402
    ATTEMPT_COMPLETE,
    DEFAULT_METRICS_WORKFLOWS,
    already_exported,
    attempt_complete_row,
    attach_pull_requests,
    completed_since,
    created_chunks,
    list_jobs_for_runs,
    list_repo_runs,
    metrics_from_workflow_run,
    open_runs_to_save,
    parse_args,
    pull_requests_have_target,
    selected_workflows,
    since_for_workflow,
)
from github_actions.github_api import format_rate_limit  # noqa: E402


class WorkflowNamesTest(unittest.TestCase):
    def test_explicit_and_repeats(self):
        self.assertEqual(
            selected_workflows(["pr_check.yml,nightly_build.yml", "pr_check.yml"]),
            ["pr_check.yml", "nightly_build.yml"],
        )
        self.assertEqual(selected_workflows(["run_tests.yml"]), ["run_tests.yml"])

    def test_default_is_whitelist(self):
        old = os.environ.get("CI_METRICS_WORKFLOW")
        try:
            os.environ.pop("CI_METRICS_WORKFLOW", None)
            self.assertEqual(selected_workflows(None), list(DEFAULT_METRICS_WORKFLOWS))
            self.assertIn("compare_configs.yml", DEFAULT_METRICS_WORKFLOWS)
            self.assertEqual(selected_workflows(["ALL"]), ["all"])
            os.environ["CI_METRICS_WORKFLOW"] = "all"
            self.assertEqual(selected_workflows(None), ["all"])
            os.environ["CI_METRICS_WORKFLOW"] = "  "
            self.assertEqual(selected_workflows(None), list(DEFAULT_METRICS_WORKFLOWS))
        finally:
            if old is None:
                os.environ.pop("CI_METRICS_WORKFLOW", None)
            else:
                os.environ["CI_METRICS_WORKFLOW"] = old


class PullRefsTest(unittest.TestCase):
    def test_attach_keeps_existing_pulls(self):
        run = {
            "event": "pull_request_target",
            "head_sha": "abc",
            "pull_requests": [{"number": 1, "base": {"ref": "stable-26"}}],
        }
        self.assertIs(attach_pull_requests("ydb-platform", "ydb", run), run)

    def test_target_branch_present(self):
        self.assertTrue(pull_requests_have_target([{"number": 1, "base": {"ref": "main"}}]))
        self.assertFalse(pull_requests_have_target([{"number": 1}]))
        self.assertFalse(pull_requests_have_target([]))

    def test_push_is_not_enriched(self):
        run = {"event": "push", "head_sha": "abc", "head_branch": "main"}
        self.assertIs(attach_pull_requests("ydb-platform", "ydb", run), run)

    def test_fork_head_when_commit_lookup_is_empty(self):
        run = {
            "event": "pull_request_target",
            "head_sha": "deadbeef",
            "head_branch": "feature",
            "display_title": "fix it",
            "pull_requests": [],
            "head_repository": {"owner": {"login": "fork-user"}},
        }

        def fetcher(url, params=None):
            if "/commits/" in url:
                return []
            self.assertEqual(params["head"], "fork-user:feature")
            return [{
                "number": 42,
                "title": "fix it",
                "state": "open",
                "base": {"ref": "main"},
            }]

        out = attach_pull_requests("ydb-platform", "ydb", run, fetcher=fetcher)
        self.assertEqual(out["pull_requests"][0]["number"], 42)
        self.assertEqual(out["pull_requests"][0]["base"]["ref"], "main")
        self.assertEqual(out["pull_requests"][0]["title"], "fix it")

    def test_refetches_when_number_exists_without_base(self):
        run = {
            "event": "pull_request",
            "head_sha": "abc123",
            "head_branch": "feature",
            "display_title": "fix it",
            "pull_requests": [{"number": 10, "title": "fix it"}],
        }

        def fetcher(url, params=None):
            if params and params.get("head"):
                return []
            self.assertIn("/commits/abc123/pulls", url)
            return [{"number": 10, "title": "fix it", "state": "open", "base": {"ref": "stable-26"}}]

        out = attach_pull_requests("ydb-platform", "ydb", run, fetcher=fetcher)
        self.assertEqual(out["pull_requests"][0]["base"]["ref"], "stable-26")

    def test_keeps_payload_number_when_head_has_newer_pr(self):
        run = {
            "event": "pull_request",
            "head_sha": "abc123",
            "head_branch": "feature",
            "display_title": "fix it",
            "pull_requests": [{"number": 10, "title": "fix it"}],
        }

        def fetcher(url, params=None):
            if params and params.get("head"):
                return [{
                    "number": 99,
                    "title": "other",
                    "base": {"ref": "main"},
                    "head": {"sha": "ffff"},
                }]
            self.assertIn("/commits/abc123/pulls", url)
            return [{"number": 10, "title": "fix it", "state": "open", "base": {"ref": "stable-26"}}]

        out = attach_pull_requests("ydb-platform", "ydb", run, fetcher=fetcher)
        self.assertEqual(out["pull_requests"][0]["number"], 10)
        self.assertEqual(out["pull_requests"][0]["base"]["ref"], "stable-26")

    def test_skips_head_pr_with_other_sha(self):
        run = {
            "event": "pull_request_target",
            "head_sha": "deadbeef",
            "head_branch": "feature",
            "display_title": "fix it",
            "pull_requests": [],
            "head_repository": {"owner": {"login": "fork-user"}},
        }

        def fetcher(url, params=None):
            if params and params.get("head"):
                return [{
                    "number": 99,
                    "title": "other",
                    "base": {"ref": "main"},
                    "head": {"sha": "other"},
                }]
            return [{"number": 42, "title": "fix it", "base": {"ref": "stable-26"}}]

        out = attach_pull_requests("ydb-platform", "ydb", run, fetcher=fetcher)
        self.assertEqual(out["pull_requests"][0]["number"], 42)
        self.assertEqual(out["pull_requests"][0]["base"]["ref"], "stable-26")

    def test_rate_limit_is_not_swallowed(self):
        run = {
            "event": "pull_request_target",
            "head_sha": "deadbeef",
            "head_branch": "feature",
            "pull_requests": [],
            "head_repository": {"owner": {"login": "fork-user"}},
        }

        def fetcher(url, params=None):
            raise RateLimitExhausted(0, None)

        with self.assertRaises(RateLimitExhausted):
            attach_pull_requests("ydb-platform", "ydb", run, fetcher=fetcher)


class CreatedUntilTest(unittest.TestCase):
    def test_list_window_builds_a_closed_created_range(self):
        seen = {}

        def fake_get(_url, params=None, **_kwargs):
            seen["params"] = params
            return {"workflow_runs": [], "total_count": 0}

        start = datetime(2026, 8, 29, tzinfo=timezone.utc)
        end = datetime(2026, 9, 3, tzinfo=timezone.utc)
        with patch.object(export_github_job_metrics, "github_get", fake_get):
            runs, truncated = export_github_job_metrics.list_workflow_runs_window(
                "ydb-platform",
                "ydb",
                "pr_check.yml",
                start,
                created_until=end,
            )
        self.assertEqual(runs, [])
        self.assertFalse(truncated)
        self.assertEqual(seen["params"]["created"], "2026-08-29T00:00:00Z..2026-09-03T00:00:00Z")


class CompletedSinceTest(unittest.TestCase):
    def test_cold_start_uses_hours(self):
        since = completed_since(2, None)
        delta = datetime.now(timezone.utc) - since
        self.assertGreater(delta.total_seconds(), 2 * 3600 - 5)
        self.assertLess(delta.total_seconds(), 2 * 3600 + 5)

    def test_cold_start_uses_fixed_now(self):
        clock = datetime(2026, 12, 11, 10, 0, tzinfo=timezone.utc)
        since = completed_since(2, None, now=clock)
        self.assertEqual(since, clock - timedelta(hours=2))

    def test_watermark_is_last_export_minus_30m_even_when_old(self):
        """No lookback floor: an export that was down for days resumes where it stopped."""
        for last in (
            datetime.now(timezone.utc) - timedelta(minutes=10),
            datetime.now(timezone.utc) - timedelta(days=3),
        ):
            since = completed_since(2, last)
            self.assertLess(abs((since - (last - timedelta(minutes=30))).total_seconds()), 2)

    def test_unreadable_watermark_refuses_when_no_cursors(self):
        with patch.object(
            export_github_job_metrics, "load_watermark", return_value=(None, False)
        ), patch.object(
            export_github_job_metrics, "workflows_to_export", return_value=["pr_check.yml"]
        ), patch.object(
            export_github_job_metrics, "selected_workflows", return_value=list(DEFAULT_METRICS_WORKFLOWS)
        ), patch.object(
            export_github_job_metrics,
            "fetch_rate_limit",
            return_value={"core": {}, "graphql": {}},
        ), patch.object(
            export_github_job_metrics, "load_export_cursors", return_value=({}, True)
        ), patch.object(
            export_github_job_metrics, "load_failed_runs", return_value=({}, True)
        ), patch.object(
            export_github_job_metrics, "load_open_runs", return_value=([], True)
        ), patch.object(
            export_github_job_metrics, "save_export_cursors"
        ) as save:
            self.assertEqual(export_github_job_metrics.main([]), 1)
        save.assert_not_called()

    def test_unreadable_open_runs_refuse_to_export(self):
        with self._missing_state_patch(open_ok=False), patch.object(
            export_github_job_metrics, "save_open_runs_merged"
        ) as save_open, patch.object(
            export_github_job_metrics, "save_export_cursors"
        ) as save_cursors:
            self.assertEqual(export_github_job_metrics.main([]), 1)
        save_open.assert_not_called()
        save_cursors.assert_not_called()

    def _missing_state_patch(self, *, open_ok=True, failed_ok=True, cursors_ok=True):
        return patch.multiple(
            export_github_job_metrics,
            workflows_to_export=lambda *a, **k: ["pr_check.yml"],
            load_watermark=lambda *a, **k: (None, True),
            load_export_cursors=lambda *a, **k: ({}, cursors_ok),
            exported_ids=lambda *a, **k: (set(), set()),
            load_failed_runs=lambda *a, **k: ({}, failed_ok),
            load_open_runs=lambda *a, **k: ([], open_ok),
            fetch_rate_limit=lambda *a, **k: {"core": {}, "graphql": {}},
        )


class OpenRunsToSaveTest(unittest.TestCase):
    def test_drops_finished_when_the_list_succeeded(self):
        self.assertEqual(
            open_runs_to_save([(1, 1)], [(2, 1)], [(9, 1)], False, set()),
            [(1, 1), (2, 1)],
        )

    def test_list_failure_keeps_previous_open_runs(self):
        self.assertEqual(
            open_runs_to_save([(1, 1)], [], [(1, 1), (4, 1)], True, set()),
            [(1, 1), (4, 1)],
        )

    def test_list_failure_skips_runs_already_in_the_table(self):
        self.assertEqual(
            open_runs_to_save([], [], [(4, 1), (5, 1)], True, {(5, 1)}),
            [(4, 1)],
        )


class CancelledJobExportTest(unittest.TestCase):
    def test_exports_started_steps_on_a_cancelled_job(self):
        run = {
            "id": 20,
            "run_attempt": 1,
            "status": "completed",
            "conclusion": "cancelled",
            "event": "pull_request_target",
            "name": "PR-check",
            "head_sha": "abc",
            "head_branch": "feature",
            "created_at": "2026-09-28T10:00:00Z",
            "html_url": "https://example.test/run/20",
            "pull_requests": [{"number": 1, "base": {"ref": "main"}}],
        }
        jobs = [
            {
                "id": 201,
                "name": "Build and test relwithdebinfo",
                "created_at": "2026-09-28T10:00:00Z",
                "started_at": "2026-09-28T10:02:00Z",
                "completed_at": "2026-09-28T10:10:00Z",
                "conclusion": "cancelled",
                "steps": [
                    {
                        "name": "Checkout",
                        "started_at": "2026-09-28T10:02:00Z",
                        "completed_at": "2026-09-28T10:03:00Z",
                        "conclusion": "success",
                    },
                    {
                        "name": "Build and test",
                        "started_at": "2026-09-28T10:03:00Z",
                        "completed_at": "2026-09-28T10:10:00Z",
                        "conclusion": "cancelled",
                    },
                    {
                        "name": "Post Cancel",
                        "started_at": None,
                        "completed_at": None,
                        "conclusion": "skipped",
                    },
                ],
            },
            {
                "id": 202,
                "name": "Build and test release-asan",
                "created_at": "2026-09-28T10:00:00Z",
                "started_at": None,
                "completed_at": None,
                "conclusion": "cancelled",
                "steps": [
                    {
                        "name": "Checkout",
                        "started_at": None,
                        "completed_at": None,
                        "conclusion": "skipped",
                    },
                ],
            },
        ]
        rows = metrics_from_workflow_run(run, jobs)
        names = {(row["github_job_id"], row["name"], row.get("conclusion")) for row in rows}
        self.assertIn((201, "job", "cancelled"), names)
        self.assertIn((201, "queue", None), names)
        self.assertIn((201, "Checkout", "success"), names)
        self.assertIn((201, "Build and test", "cancelled"), names)
        self.assertFalse(any(row["name"] == "Post Cancel" for row in rows))
        self.assertFalse(any(row["github_job_id"] == 202 for row in rows))

    def test_held_cancelled_run_is_exported(self):
        run = {
            "id": 21,
            "run_attempt": 1,
            "status": "completed",
            "conclusion": "cancelled",
            "event": "pull_request_target",
            "name": "PR-check",
            "head_sha": "abc",
            "head_branch": "feature",
            "created_at": "2026-09-28T10:00:00Z",
            "html_url": "https://example.test/run/21",
            "pull_requests": [{"number": 1, "base": {"ref": "main"}}],
        }
        jobs = [
            {
                "id": 210,
                "name": "Build and test relwithdebinfo",
                "created_at": "2026-09-28T10:00:00Z",
                "started_at": "2026-09-28T10:02:00Z",
                "completed_at": "2026-09-28T10:04:00Z",
                "conclusion": "cancelled",
                "steps": [],
            }
        ]

        def fake_fetch(_org, _repo, _run_id, attempt=None):
            return run

        def fake_jobs(_org, _repo, _run_id, per_page=100, attempt=None):
            return jobs

        with patch.object(export_github_job_metrics, "fetch_run", fake_fetch), patch.object(
            export_github_job_metrics, "list_run_jobs", fake_jobs
        ):
            rows, held = export_github_job_metrics.export_held_runs(
                "ydb-platform", "ydb", [(21, 1)], [], set(), {}
            )
        self.assertEqual(held, [])
        job_rows = [row for row in rows if row.get("name") == "job"]
        self.assertEqual(len(job_rows), 1)
        self.assertEqual(job_rows[0]["conclusion"], "cancelled")
        self.assertEqual(job_rows[0]["github_job_id"], 210)


class AlreadyExportedTest(unittest.TestCase):
    def test_skips_known_attempt_and_keeps_a_new_one(self):
        exported = {(10, 1)}
        self.assertTrue(already_exported(10, 1, exported))
        self.assertTrue(already_exported("10", "1", exported))
        self.assertFalse(already_exported(10, 2, exported))
        self.assertFalse(already_exported(12, 1, exported))
        self.assertFalse(already_exported(None, 1, exported))

    def test_rerun_keeps_a_new_job_on_the_same_attempt(self):
        run = {
            "id": 10,
            "run_attempt": 1,
            "event": "push",
            "name": "PR-check",
            "head_sha": "abc",
            "head_branch": "main",
            "html_url": "https://example.test/run/10",
        }
        jobs = [
            {
                "id": 100,
                "name": "Build and test relwithdebinfo",
                "started_at": "2026-09-28T10:00:00Z",
                "completed_at": "2026-09-28T10:05:00Z",
                "conclusion": "success",
                "steps": [],
            },
            {
                "id": 200,
                "name": "Build and test relwithdebinfo",
                "started_at": "2026-09-28T11:00:00Z",
                "completed_at": "2026-09-28T11:05:00Z",
                "conclusion": "success",
                "steps": [],
            },
        ]
        rows = metrics_from_workflow_run(run, jobs, skip_job_ids={100})
        job_rows = [row for row in rows if row.get("name") == "job"]
        self.assertEqual([row["github_job_id"] for row in job_rows], [200])


class UpsertMissingColumnsTest(unittest.TestCase):
    def test_absent_dimensions_become_explicit_nulls(self):
        seen = {}
        original = ci_metrics.collector_upsert_metrics

        def fake(_wrapper, rows, **_kwargs):
            seen["rows"] = rows
            return len(rows)

        ci_metrics.collector_upsert_metrics = fake
        try:
            ci_metrics.upsert_metrics(
                object(),
                [{
                    "date": datetime.now(timezone.utc).date(),
                    "event_ts": datetime.now(timezone.utc),
                    "run_id": 7,
                    "github_job_id": 70,
                    "run_attempt": 1,
                    "source": "ya_phase",
                    "name": "ya_make_try_1",
                    "kind": "duration",
                    "span_id": "abc",
                    "labels": "{}",
                    "exported_at": datetime.now(timezone.utc),
                }],
            )
        finally:
            ci_metrics.collector_upsert_metrics = original
        row = seen["rows"][0]
        self.assertIsNone(row["workflow"])
        self.assertIsNone(row["job_name"])
        self.assertIsNone(row["run_url"])


class HeldRunTest(unittest.TestCase):
    """A run that finished while it was held must be read at its stored attempt."""

    def _run(self, attempt, status="completed"):
        return {
            "id": 10,
            "run_attempt": attempt,
            "status": status,
            "event": "push",
            "name": "PR-check",
            "head_sha": "abc",
            "head_branch": "main",
            "html_url": "https://example.test/run/10",
        }

    def test_fetches_the_stored_attempt_not_the_latest(self):
        calls = []

        def fake_fetch(org, repo, run_id, attempt=None):
            calls.append(("run", run_id, attempt))
            return self._run(attempt or 9)

        def fake_jobs(org, repo, run_id, per_page=100, attempt=None):
            calls.append(("jobs", run_id, attempt))
            return []

        with patch.object(export_github_job_metrics, "fetch_run", fake_fetch), patch.object(
            export_github_job_metrics, "list_run_jobs", fake_jobs
        ):
            rows, held = export_github_job_metrics.export_held_runs(
                "ydb-platform", "ydb", [(10, 2)], [], set(), {}
            )
        self.assertEqual([r["name"] for r in rows], [ATTEMPT_COMPLETE])
        self.assertEqual(held, [])
        self.assertEqual(calls, [("run", 10, 2), ("jobs", 10, 2)])

    def test_missing_run_is_dropped_not_retried_forever(self):
        failed = {(10, 1): 1}
        with patch.object(
            export_github_job_metrics, "fetch_run", side_effect=NotFound("gone")
        ):
            rows, held = export_github_job_metrics.export_held_runs(
                "ydb-platform", "ydb", [(10, 1)], [], set(), failed
            )
        self.assertEqual((rows, held), ([], []))
        self.assertEqual(failed, {})

    def test_transient_failure_is_queued_for_retry(self):
        failed = {}
        with patch.object(
            export_github_job_metrics, "fetch_run", side_effect=RuntimeError("502")
        ):
            _rows, held = export_github_job_metrics.export_held_runs(
                "ydb-platform", "ydb", [(10, 1)], [], set(), failed
            )
        self.assertEqual(held, [(10, 1)])
        self.assertEqual(failed, {(10, 1): 1})

    def test_retry_budget_is_bounded(self):
        failed = {(10, 1): state.MAX_RETRY_ATTEMPTS - 1}
        with patch.object(
            export_github_job_metrics, "fetch_run", side_effect=RuntimeError("502")
        ):
            _rows, held = export_github_job_metrics.export_held_runs(
                "ydb-platform", "ydb", [(10, 1)], [], set(), failed
            )
        self.assertEqual(held, [])
        self.assertEqual(failed, {})


class ListRepoRunsTest(unittest.TestCase):
    def test_over_cap_total_count_is_truncated(self):
        def fetcher(_url, params=None):
            page = params["page"]
            if page <= 10:
                return {
                    "total_count": 2500,
                    "workflow_runs": [{"id": (page - 1) * 100 + i} for i in range(100)],
                }
            return {"total_count": 2500, "workflow_runs": []}

        runs, truncated = list_repo_runs(
            "ydb-platform", "ydb", "in_progress", per_page=100, max_pages=30, fetcher=fetcher
        )
        self.assertEqual(len(runs), 1000)
        self.assertTrue(truncated)

    def test_exact_thousand_total_count_is_complete(self):
        def fetcher(_url, params=None):
            page = params["page"]
            if page <= 10:
                return {
                    "total_count": 1000,
                    "workflow_runs": [{"id": (page - 1) * 100 + i} for i in range(100)],
                }
            return {"total_count": 1000, "workflow_runs": []}

        runs, truncated = list_repo_runs(
            "ydb-platform", "ydb", "in_progress", per_page=100, max_pages=30, fetcher=fetcher
        )
        self.assertEqual(len(runs), 1000)
        self.assertFalse(truncated)


class CreatedChunksTest(unittest.TestCase):
    def test_chunks_cover_the_window(self):
        start = datetime(2026, 12, 1, tzinfo=timezone.utc)
        end = start + timedelta(hours=13)
        parts = list(created_chunks(start, end, chunk=timedelta(hours=6)))
        self.assertEqual(len(parts), 3)
        self.assertEqual(parts[0][0], start)
        self.assertEqual(parts[-1][1], end)


class ListJobsForRunsTest(unittest.TestCase):
    def test_lists_each_run_attempt_over_rest(self):
        runs = [
            {"id": 1, "run_attempt": 1},
            {"id": 2, "run_attempt": 3},
        ]
        calls = []

        def fake_jobs(org, repo, run_id, per_page=100, attempt=None):
            calls.append((run_id, attempt))
            return [{"id": run_id * 10, "steps": []}]

        with patch.object(export_github_job_metrics, "list_run_jobs", fake_jobs):
            out = list_jobs_for_runs("ydb-platform", "ydb", runs)
        self.assertEqual(out[(1, 1)][0]["id"], 10)
        self.assertEqual(out[(2, 3)][0]["id"], 20)
        self.assertEqual(calls, [(1, 1), (2, 3)])

    def test_keeps_jobs_for_distinct_attempts_of_same_run(self):
        runs = [
            {"id": 7, "run_attempt": 1},
            {"id": 7, "run_attempt": 2},
        ]

        def fake_jobs(org, repo, run_id, per_page=100, attempt=None):
            return [{"id": attempt, "steps": []}]

        with patch.object(export_github_job_metrics, "list_run_jobs", fake_jobs):
            out = list_jobs_for_runs("ydb-platform", "ydb", runs)
        self.assertEqual(out[(7, 1)][0]["id"], 1)
        self.assertEqual(out[(7, 2)][0]["id"], 2)


class HoursArgTest(unittest.TestCase):
    def test_hours_out_of_range_is_rejected(self):
        with self.assertRaises(SystemExit):
            parse_args(["--hours", "0"])
        with self.assertRaises(SystemExit):
            parse_args(["--hours", "999"])

    def test_hours_ok(self):
        self.assertEqual(parse_args(["--hours", "24"]).hours, 24)


class SinceForWorkflowTest(unittest.TestCase):
    def test_named_allowlist_file_uses_watermark_without_cursor(self):
        wm = datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc)
        since = since_for_workflow(
            "pr_check.yml",
            2,
            export_all=False,
            is_default_allowlist=False,
            cursors={},
            last_export=wm,
        )
        self.assertEqual(since, wm - timedelta(minutes=30))

    def test_non_allowlist_file_uses_hours(self):
        wm = datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc)
        clock = datetime(2026, 12, 11, 12, 0, tzinfo=timezone.utc)
        since = since_for_workflow(
            "docs_preview.yaml",
            2,
            export_all=False,
            is_default_allowlist=False,
            cursors={},
            last_export=wm,
            now=clock,
        )
        self.assertEqual(since, clock - timedelta(hours=2))


class BisectChunksTest(unittest.TestCase):
    def test_bisects_a_capped_window(self):
        start = datetime(2026, 12, 1, tzinfo=timezone.utc)
        end = start + timedelta(hours=6)
        mid = start + timedelta(hours=3)
        calls = []

        def fake_window(org, repo, workflow, created_since, **kwargs):
            created_until = kwargs.get("created_until")
            calls.append((created_since, created_until))
            if created_since == start and created_until == end:
                return [{"id": 1, "run_attempt": 1}] * 1000, True
            return [{"id": 2, "run_attempt": 1}], False

        with patch.object(export_github_job_metrics, "list_workflow_runs_window", fake_window):
            runs = export_github_job_metrics._list_completed_runs_bisect(
                "ydb-platform", "ydb", "pr_check.yml", start, end
            )
        self.assertEqual(len(runs), 2)
        self.assertEqual(calls[0], (start, end))
        self.assertIn((start, mid), calls)
        self.assertIn((mid, end), calls)


class RateLimitFormatTest(unittest.TestCase):
    def test_delta_line(self):
        before = {
            "core": {"remaining": 100, "limit": 5000, "reset": 1730000000},
            "graphql": {"remaining": 200, "limit": 5000, "reset": 1730000000},
        }
        after = {
            "core": {"remaining": 90, "limit": 5000, "reset": 1730000000},
            "graphql": {"remaining": 150, "limit": 5000, "reset": 1730000000},
        }
        text = format_rate_limit(after, before=before)
        self.assertIn("delta_rest=10", text)
        self.assertIn("delta_graphql=50", text)


class CollectRowsFailureTest(unittest.TestCase):
    def test_unlistable_run_is_queued_instead_of_dropped(self):
        failed = {}
        run = {"id": 5, "run_attempt": 1, "node_id": "R_1"}
        with patch.object(
            export_github_job_metrics,
            "list_workflow_runs_window",
            return_value=([run], False),
        ), patch.object(
            export_github_job_metrics,
            "list_jobs_for_runs",
            return_value={(5, 1): None},
        ), patch.object(
            export_github_job_metrics, "created_chunks", return_value=[(
                datetime.now(timezone.utc) - timedelta(hours=1),
                datetime.now(timezone.utc),
            )]
        ):
            rows = export_github_job_metrics.collect_rows(
                "ydb-platform", "ydb", "pr_check.yml", datetime.now(timezone.utc), set(), failed
            )
        self.assertEqual(rows, [])
        self.assertEqual(failed, {(5, 1): 1})

    def test_rate_limit_keeps_partial_rows(self):
        def make_run(run_id):
            return {
                "id": run_id,
                "run_attempt": 1,
                "event": "push",
                "name": "PR-check",
                "head_sha": "abc",
                "head_branch": "main",
                "html_url": f"https://example.test/run/{run_id}",
            }

        job = {
            "id": 50,
            "name": "build",
            "started_at": "2026-09-28T10:00:00Z",
            "completed_at": "2026-09-28T10:05:00Z",
            "conclusion": "success",
            "steps": [],
        }
        chunks = [
            (datetime(2026, 12, 1, tzinfo=timezone.utc), datetime(2026, 12, 1, 6, tzinfo=timezone.utc)),
            (datetime(2026, 12, 1, 6, tzinfo=timezone.utc), datetime(2026, 12, 1, 12, tzinfo=timezone.utc)),
        ]
        chunk_runs = {
            chunks[0]: [make_run(5)],
            chunks[1]: [make_run(6)],
        }
        calls = {"n": 0}

        def fake_bisect(org, repo, workflow, start, end):
            return chunk_runs[(start, end)]

        def fake_jobs(org, repo, runs):
            calls["n"] += 1
            if calls["n"] == 1:
                return {(5, 1): [job]}
            raise RateLimitExhausted(0, None)

        with patch.object(
            export_github_job_metrics, "created_chunks", return_value=chunks
        ), patch.object(
            export_github_job_metrics, "_list_completed_runs_bisect", fake_bisect
        ), patch.object(
            export_github_job_metrics, "list_jobs_for_runs", fake_jobs
        ), patch.object(
            export_github_job_metrics, "attach_pull_requests", side_effect=lambda o, r, run: run
        ):
            with self.assertRaises(RateLimitExhausted) as ctx:
                export_github_job_metrics.collect_rows(
                    "ydb-platform",
                    "ydb",
                    "pr_check.yml",
                    datetime(2026, 12, 1, tzinfo=timezone.utc),
                    set(),
                    {},
                    created_until=datetime(2026, 12, 1, 12, tzinfo=timezone.utc),
                )
        self.assertTrue(ctx.exception.partial_rows)
        self.assertEqual(ctx.exception.partial_rows[0]["run_id"], 5)

    def test_skips_jobs_fetch_for_complete_attempts(self):
        run = {
            "id": 5,
            "run_attempt": 1,
            "event": "push",
            "name": "PR-check",
            "head_sha": "abc",
            "head_branch": "main",
            "html_url": "https://example.test/run/5",
        }
        with patch.object(
            export_github_job_metrics,
            "list_workflow_runs_window",
            return_value=([run], False),
        ), patch.object(
            export_github_job_metrics, "list_jobs_for_runs"
        ) as list_jobs, patch.object(
            export_github_job_metrics, "created_chunks", return_value=[(
                datetime.now(timezone.utc) - timedelta(hours=1),
                datetime.now(timezone.utc),
            )]
        ):
            rows = export_github_job_metrics.collect_rows(
                "ydb-platform",
                "ydb",
                "pr_check.yml",
                datetime.now(timezone.utc),
                set(),
                {},
                exported_attempts={(5, 1)},
            )
        self.assertEqual(rows, [])
        list_jobs.assert_not_called()

    def test_attempt_complete_marker_is_emitted(self):
        run = {
            "id": 5,
            "run_attempt": 1,
            "event": "push",
            "name": "PR-check",
            "head_sha": "abc",
            "head_branch": "main",
            "html_url": "https://example.test/run/5",
        }
        job = {
            "id": 50,
            "name": "build",
            "started_at": "2026-09-28T10:00:00Z",
            "completed_at": "2026-09-28T10:05:00Z",
            "conclusion": "success",
            "steps": [],
        }
        with patch.object(
            export_github_job_metrics,
            "list_workflow_runs_window",
            return_value=([run], False),
        ), patch.object(
            export_github_job_metrics,
            "list_jobs_for_runs",
            return_value={(5, 1): [job]},
        ), patch.object(
            export_github_job_metrics, "created_chunks", return_value=[(
                datetime.now(timezone.utc) - timedelta(hours=1),
                datetime.now(timezone.utc),
            )]
        ), patch.object(
            export_github_job_metrics, "attach_pull_requests", side_effect=lambda o, r, run: run
        ):
            rows = export_github_job_metrics.collect_rows(
                "ydb-platform", "ydb", "pr_check.yml", datetime.now(timezone.utc), set(), {}
            )
        names = [r.get("name") for r in rows]
        self.assertIn(ATTEMPT_COMPLETE, names)
        marker = attempt_complete_row(run)
        self.assertIsNotNone(marker)
        self.assertEqual(marker["name"], ATTEMPT_COMPLETE)


class CursorDisciplineTest(unittest.TestCase):
    def _patch_main(self, *, collect_raises=None, uploaded=1, workflows=None, wanted=None):
        run = {
            "id": 1,
            "run_attempt": 1,
            "event": "push",
            "name": "PR-check",
            "head_sha": "abc",
            "head_branch": "main",
            "html_url": "https://example.test/run/1",
        }
        rows = metrics_from_workflow_run(run, [
            {
                "id": 11,
                "name": "build",
                "started_at": "2026-09-28T10:00:00Z",
                "completed_at": "2026-09-28T10:05:00Z",
                "conclusion": "success",
                "steps": [],
            }
        ])

        def collect(*_args, **_kwargs):
            if collect_raises:
                raise collect_raises
            return rows

        return patch.multiple(
            export_github_job_metrics,
            selected_workflows=lambda *a, **k: list(
                wanted if wanted is not None else DEFAULT_METRICS_WORKFLOWS
            ),
            workflows_to_export=lambda *a, **k: list(workflows or ["pr_check.yml"]),
            load_watermark=lambda *a, **k: (None, True),
            load_export_cursors=lambda *a, **k: ({}, True),
            exported_ids=lambda *a, **k: (set(), set()),
            load_failed_runs=lambda *a, **k: ({}, True),
            load_open_runs=lambda *a, **k: ([], True),
            list_workflow_runs_window=lambda *a, **k: ([], False),
            collect_rows=collect,
            export_held_runs=lambda *a, **k: ([], []),
            upload_rows=lambda *a, **k: uploaded,
            save_open_runs_merged=lambda *a, **k: True,
            save_failed_runs_merged=lambda *a, **k: True,
            save_export_cursors=lambda *a, **k: True,
            fetch_rate_limit=lambda *a, **k: {
                "core": {"remaining": 5000, "limit": 5000, "reset": 0},
                "graphql": {"remaining": 5000, "limit": 5000, "reset": 0},
            },
        )

    def test_clean_window_advances_cursors(self):
        with self._patch_main(), patch.object(
            export_github_job_metrics, "save_export_cursors", return_value=True
        ) as save_cursors:
            self.assertEqual(export_github_job_metrics.main([]), 0)
        save_cursors.assert_called_once()
        self.assertIn("pr_check.yml", save_cursors.call_args[0][0])

    def test_workflow_all_does_not_advance_cursors(self):
        with self._patch_main(wanted=["all"], workflows=["pr_check.yml"]), patch.object(
            export_github_job_metrics, "save_export_cursors", return_value=True
        ) as save_cursors, patch.object(
            export_github_job_metrics, "save_open_runs_merged"
        ) as save_open, patch.object(
            export_github_job_metrics, "save_failed_runs_merged"
        ) as save_failed:
            self.assertEqual(export_github_job_metrics.main([]), 0)
        save_cursors.assert_not_called()
        save_open.assert_not_called()
        save_failed.assert_not_called()

    def test_workflow_all_incomplete_returns_error(self):
        def collect(*_a, unresolved=None, **_k):
            if unresolved is not None:
                unresolved.append((9, 1))
            return []

        with self._patch_main(wanted=["all"], workflows=["pr_check.yml"]), patch.object(
            export_github_job_metrics, "collect_rows", side_effect=collect
        ):
            self.assertEqual(export_github_job_metrics.main([]), 1)

    def test_listing_failure_keeps_cursors(self):
        with self._patch_main(collect_raises=RuntimeError("boom")), patch.object(
            export_github_job_metrics, "save_export_cursors"
        ) as save_cursors:
            export_github_job_metrics.main([])
        save_cursors.assert_not_called()

    def test_rate_limit_keeps_cursors(self):
        with self._patch_main(collect_raises=RateLimitExhausted(0, None)), patch.object(
            export_github_job_metrics, "save_export_cursors"
        ) as save_cursors:
            self.assertEqual(export_github_job_metrics.main([]), 1)
        save_cursors.assert_not_called()

    def test_failed_upload_keeps_cursors_and_reports(self):
        with self._patch_main(uploaded=0), patch.object(
            export_github_job_metrics, "save_export_cursors"
        ) as save:
            self.assertEqual(export_github_job_metrics.main([]), 1)
        save.assert_not_called()

    def test_failed_retry_state_keeps_cursors(self):
        with self._patch_main(), patch.object(
            export_github_job_metrics, "save_failed_runs_merged", return_value=False
        ), patch.object(
            export_github_job_metrics, "save_export_cursors"
        ) as save_cursors:
            self.assertEqual(export_github_job_metrics.main([]), 0)
        save_cursors.assert_not_called()


class ReadStateTest(unittest.TestCase):
    def test_missing_credentials_are_a_failed_read(self):
        with patch.object(state, "has_send_credentials", return_value=False):
            payload, ok = state.read_state("export_watermark")
        self.assertIsNone(payload)
        self.assertFalse(ok)

    def test_empty_result_is_absent_not_failed(self):
        wrapper = MagicMock()
        wrapper.check_credentials.return_value = True
        wrapper.execute_scan_query.return_value = []
        wrapper.__enter__.return_value = wrapper
        wrapper.__exit__.return_value = False
        with patch.object(state, "has_send_credentials", return_value=True), patch.object(
            state, "_open_ydb_wrapper", return_value=wrapper
        ):
            payload, ok = state.read_state("export_watermark")
        self.assertIsNone(payload)
        self.assertTrue(ok)

    def test_query_error_is_a_failed_read(self):
        wrapper = MagicMock()
        wrapper.check_credentials.return_value = True
        wrapper.execute_scan_query.side_effect = RuntimeError("ydb down")
        wrapper.__enter__.return_value = wrapper
        wrapper.__exit__.return_value = False
        with patch.object(state, "has_send_credentials", return_value=True), patch.object(
            state, "_open_ydb_wrapper", return_value=wrapper
        ):
            payload, ok = state.read_state("export_watermark")
        self.assertIsNone(payload)
        self.assertFalse(ok)


class LoadWatermarkTest(unittest.TestCase):
    def test_payload_returns_exported_until(self):
        with patch.object(
            state,
            "read_state",
            return_value=({"exported_until": "2026-09-01T12:00:00Z"}, True),
        ):
            moment, ok = state.load_watermark()
        self.assertTrue(ok)
        self.assertEqual(moment, datetime(2026, 9, 1, 12, 0, tzinfo=timezone.utc))


class ExportCursorsTest(unittest.TestCase):
    def test_load_parses_workflow_map(self):
        with patch.object(
            state,
            "read_state",
            return_value=(
                {"workflows": {"pr_check.yml": "2026-12-01T12:00:00Z", "bad": "nope"}},
                True,
            ),
        ):
            cursors, ok = state.load_export_cursors()
        self.assertTrue(ok)
        self.assertEqual(
            cursors,
            {"pr_check.yml": datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)},
        )

    def test_save_writes_utc_iso(self):
        with patch.object(state, "write_state", return_value=True) as write:
            ok = state.save_export_cursors(
                {"pr_check.yml": datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)}
            )
        self.assertTrue(ok)
        write.assert_called_once_with(
            state.CURSORS_KEY,
            {"workflows": {"pr_check.yml": "2026-12-01T12:00:00Z"}},
            None,
        )

    def test_failed_read_is_not_empty_ok(self):
        with patch.object(state, "read_state", return_value=(None, False)):
            cursors, ok = state.load_export_cursors()
        self.assertEqual(cursors, {})
        self.assertFalse(ok)


class MergedStateWriteTest(unittest.TestCase):
    def test_failed_merge_keeps_concurrent_retry(self):
        baseline = {(7, 1): 1}
        local = {}  # this exporter cleared everything it knew
        remote = {(7, 1): 1, (9, 1): 1}  # concurrent writer added (9,1)
        with patch.object(state, "load_failed_runs", return_value=(remote, True)), patch.object(
            state, "save_failed_runs", return_value=True
        ) as save:
            self.assertTrue(state.save_failed_runs_merged(local, baseline))
        saved = save.call_args[0][0]
        self.assertEqual(saved[(9, 1)], 1)
        self.assertNotIn((7, 1), saved)

    def test_open_merge_keeps_concurrent_ref(self):
        baseline = [(1, 1)]
        pending = [(2, 1)]
        remote = [(1, 1), (3, 1)]
        with patch.object(state, "load_open_runs", return_value=(remote, True)), patch.object(
            state, "save_open_runs", return_value=True
        ) as save:
            self.assertTrue(state.save_open_runs_merged(pending, baseline))
        self.assertEqual(save.call_args[0][0], [(2, 1), (3, 1)])


if __name__ == "__main__":
    unittest.main()
