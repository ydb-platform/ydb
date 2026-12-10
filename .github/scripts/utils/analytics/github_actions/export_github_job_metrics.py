#!/usr/bin/env python3
"""Export GitHub Actions job/step timings into analytics/ci_metrics."""

from __future__ import annotations

import argparse
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional
from urllib.parse import quote

_ANALYTICS_ROOT = Path(__file__).resolve().parents[1]
if str(_ANALYTICS_ROOT) not in sys.path:
    sys.path.insert(0, str(_ANALYTICS_ROOT))

from collector.flush import has_send_credentials
from collector.schema import _open_ydb_wrapper
from collector.values import _as_uint, duration_ms_between, parse_datetime
from github_actions.ci_metrics import normalize_metric, resolve_table_path, upsert_metrics
from github_actions.github_api import (
    NotFound,
    RateLimitExhausted,
    fetch_rate_limit,
    github_get,
    github_graphql,
    print_rate_limit,
)
from github_actions.state import (
    MAX_RETRY_ATTEMPTS,
    load_export_cursors,
    load_failed_runs,
    load_open_runs,
    load_watermark,
    record_failure,
    save_export_cursors,
    save_failed_runs,
    save_open_runs,
)

BUILD_PRESET_RE = re.compile(
    r"(relwithdebinfo|release-asan|release-tsan|release-msan|release|debug)"
)


def guess_build_preset(job_name: Optional[str]) -> Optional[str]:
    if not job_name:
        return None
    match = BUILD_PRESET_RE.search(job_name)
    return match.group(1) if match else None


def _first_pr_number(run: Dict[str, Any]) -> Optional[int]:
    pulls = run.get("pull_requests") or []
    if not pulls:
        return None
    return _as_uint(pulls[0].get("number"))


def _first_pr_base(run: Dict[str, Any]) -> Optional[str]:
    pulls = run.get("pull_requests") or []
    if not pulls:
        return None
    base = pulls[0].get("base") or {}
    return base.get("ref")


def metrics_from_workflow_run(
    run: Dict[str, Any],
    jobs: List[Dict[str, Any]],
    skip_job_ids: Optional[set] = None,
) -> List[Dict[str, Any]]:
    now = datetime.now(timezone.utc)
    run_id = _as_uint(run.get("id"))
    if run_id is None:
        return []
    run_created = parse_datetime(run.get("created_at") or run.get("run_started_at"))
    event_name = run.get("event")
    workflow = run.get("name")
    commit = run.get("head_sha")
    run_attempt = _as_uint(run.get("run_attempt"))
    if run_attempt is None:
        return []
    html_url = run.get("html_url")
    branch = run.get("head_branch")
    pr_number = None
    if event_name in ("pull_request", "pull_request_target"):
        branch = _first_pr_base(run) or branch
        pr_number = _first_pr_number(run)

    rows: List[Dict[str, Any]] = []
    for job in jobs:
        job_id = _as_uint(job.get("id"))
        if job_id is None or (skip_job_ids is not None and job_id in skip_job_ids):
            continue
        job_name = job.get("name") or ""
        job_started = parse_datetime(job.get("started_at"))
        job_completed = parse_datetime(job.get("completed_at"))
        conclusion = job.get("conclusion") or job.get("status")
        preset = guess_build_preset(job_name)
        job_created = parse_datetime(job.get("created_at")) or run_created
        queued_ms = duration_ms_between(job_created, job_started)
        parent = f"job-{job_id}"
        common = {
            "run_id": run_id,
            "github_job_id": job_id,
            "kind": "duration",
            "workflow": workflow,
            "job_name": job_name,
            "event_name": event_name,
            "branch": branch,
            "build_preset": preset,
            "pr_number": pr_number,
            "commit": commit,
            "run_attempt": run_attempt,
            "run_url": html_url,
            "exported_at": now,
        }
        if job_started is not None:
            job_labels: Dict[str, Any] = {}
            if queued_ms is not None:
                job_labels["queued_ms"] = queued_ms
            rows.append(
                normalize_metric(
                    {
                        **common,
                        "span_id": parent,
                        "name": "job",
                        "source": "github_job",
                        "started_at": job_started,
                        "finished_at": job_completed,
                        "value": duration_ms_between(job_started, job_completed),
                        "conclusion": conclusion,
                        "labels": job_labels or None,
                    },
                    now=now,
                )
            )
            if queued_ms is not None and job_created is not None:
                rows.append(
                    normalize_metric(
                        {
                            **common,
                            "span_id": f"queue-{job_id}",
                            "name": "queue",
                            "source": "github_job",
                            "started_at": job_created,
                            "value": queued_ms,
                            "labels": {"queued_ms": queued_ms, "parent_span_id": parent},
                        },
                        now=now,
                    )
                )
        for step_index, step in enumerate(job.get("steps") or [], start=1):
            step_name = (step.get("name") or "").strip()
            step_started = parse_datetime(step.get("started_at"))
            if not step_name or step_started is None:
                continue
            step_completed = parse_datetime(step.get("completed_at"))
            rows.append(
                normalize_metric(
                    {
                        **common,
                        "span_id": f"step-{job_id}-{step_index}",
                        "name": step_name,
                        "source": "github_step",
                        "started_at": step_started,
                        "finished_at": step_completed,
                        "value": duration_ms_between(step_started, step_completed),
                        "conclusion": step.get("conclusion") or step.get("status"),
                        "labels": {"parent_span_id": parent},
                    },
                    now=now,
                )
            )
    return [row for row in rows if row is not None]


OVERLAP = timedelta(minutes=30)
OPEN_RUN_LOOKBACK = timedelta(hours=24)


def completed_since(hours: int, last_export: Optional[datetime] = None) -> datetime:
    """Start of the GitHub `created` window. Cold start uses `--hours`; else cursor − 30m."""
    now = datetime.now(timezone.utc)
    if last_export is None:
        return now - timedelta(hours=hours)
    return last_export - OVERLAP


def already_exported(run_id: Any, run_attempt: Any, exported: set) -> bool:
    try:
        return (int(run_id), int(run_attempt)) in exported
    except (TypeError, ValueError):
        return False


def exported_ids(since: datetime, table_path: Optional[str] = None) -> tuple:
    """Known (run_id, attempt) pairs and github_job_ids in the window. One YDB scan."""
    empty = (set(), set())
    if not has_send_credentials():
        return empty
    ts = since.strftime("%Y-%m-%dT%H:%M:%SZ")
    try:
        with _open_ydb_wrapper() as wrapper:
            if not wrapper.check_credentials():
                return empty
            path = table_path or resolve_table_path(wrapper)
            rows = wrapper.execute_scan_query(
                f"""
                SELECT run_id, run_attempt, github_job_id
                FROM `{path}`
                WHERE event_ts >= Timestamp("{ts}")
                  AND source = "github_job"
                  AND name = "job"
                """
            )
    except Exception as exc:  # noqa: BLE001 — re-export the window
        print(f"Warning: exported ids query failed: {exc}")
        return empty
    runs: set = set()
    jobs: set = set()
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        try:
            runs.add((int(row["run_id"]), int(row["run_attempt"])))
        except (KeyError, TypeError, ValueError):
            pass
        job_id = _as_uint(row.get("github_job_id"))
        if job_id:
            jobs.add(job_id)
    return runs, jobs


def upload_rows(rows: List[Dict[str, Any]], table_path: Optional[str] = None) -> int:
    if not rows:
        return 0
    if not has_send_credentials():
        print("Analytics YDB credentials are missing, skipping")
        return 0
    try:
        with _open_ydb_wrapper() as wrapper:
            if not wrapper.check_credentials():
                print("Analytics YDB credentials are missing, skipping")
                return 0
            path = table_path or resolve_table_path(wrapper)
            uploaded = upsert_metrics(wrapper, rows, table_path=path)
        print(f"Uploaded {uploaded} metric rows to {path}")
        return uploaded
    except Exception as exc:  # noqa: BLE001 — telemetry must not fail the caller
        print(f"Warning: analytics upload failed: {exc}", file=sys.stderr)
        return 0

DEFAULT_ORG = "ydb-platform"
DEFAULT_REPO = "ydb"

# Default export set for scheduled runs. Postcommit jobs live in pr_check.yml.
# `all` / CI_METRICS_WORKFLOW=all still means every active workflow.
DEFAULT_METRICS_WORKFLOWS = (
    "pr_check.yml",
    "regression_run.yml",
    "regression_run_large.yml",
    "regression_run_small_medium.yml",
    "regression_run_stress.yml",
    "regression_run_compatibility.yml",
    "regression_whitelist_run.yml",
    "nightly_build.yml",
    "nightly_build_check.yml",
    "run_tests.yml",
    "run_and_debug_tests.yml",
    "prewarm-debug.yaml",
    "gate_postcommits.yml",
    "build_analytics.yml",
    "pr_like_test_benchmark.yml",
)


def selected_workflows(explicit: Optional[List[str]] = None) -> List[str]:
    raw: List[Any] = list(explicit or [])
    if not raw:
        env_value = os.environ.get("CI_METRICS_WORKFLOW")
        if env_value is None or str(env_value).strip() == "":
            return list(DEFAULT_METRICS_WORKFLOWS)
        raw = [env_value]
    names: List[str] = []
    for item in raw:
        for part in str(item).split(","):
            name = part.strip()
            if not name:
                continue
            if name.lower() == "all":
                return ["all"]
            if name not in names:
                names.append(name)
    return names or list(DEFAULT_METRICS_WORKFLOWS)


MAX_WORKFLOW_PAGES = 10
REPO_RUN_PAGE_SIZE = 100
REPO_RUN_MAX_PAGES = 30
# Filtered Actions run lists stop after this many hits; further pages look empty.
GITHUB_FILTERED_RUN_CAP = 1000
CREATED_CHUNK = timedelta(hours=6)
GQL_JOBS_BATCH = 20
# shortcut: attempt-level skip needs a completion marker; upgrade when upload is transactional per attempt.

WORKFLOW_RUN_JOBS_GQL = """
query ($ids: [ID!]!) {
  nodes(ids: $ids) {
    ... on WorkflowRun {
      databaseId
      runAttempt
      checkSuite {
        checkRuns(first: 100) {
          pageInfo { hasNextPage }
          nodes {
            databaseId
            name
            status
            conclusion
            startedAt
            completedAt
            steps(first: 50) {
              pageInfo { hasNextPage }
              nodes {
                name
                status
                conclusion
                startedAt
                completedAt
                number
              }
            }
          }
        }
      }
    }
  }
}
"""


def active_workflow_files(org: str, repo: str) -> List[str]:
    names: List[str] = []
    seen = set()
    page = 1
    while True:
        if page > MAX_WORKFLOW_PAGES:
            raise RuntimeError(
                f"more than {MAX_WORKFLOW_PAGES * 100} workflows in {org}/{repo}; "
                "raise MAX_WORKFLOW_PAGES instead of exporting a truncated list"
            )
        payload = github_get(
            f"https://api.github.com/repos/{org}/{repo}/actions/workflows",
            params={"per_page": 100, "page": page},
        )
        batch = payload.get("workflows") or []
        for item in batch:
            if not isinstance(item, dict) or item.get("state") != "active":
                continue
            name = str(item.get("path") or "").rsplit("/", 1)[-1].strip()
            if name.endswith((".yml", ".yaml")) and name not in seen:
                seen.add(name)
                names.append(name)
        if len(batch) < 100:
            break
        page += 1
        time.sleep(0.2)
    names.sort()
    return names


def workflows_to_export(org: str, repo: str, explicit: Optional[List[str]] = None) -> List[str]:
    names = selected_workflows(explicit)
    if names == ["all"]:
        return active_workflow_files(org, repo)
    return names


def created_chunks(since: datetime, until: datetime, chunk: timedelta = CREATED_CHUNK) -> Iterable[tuple]:
    """Half-open [start, end) windows covering [since, until]."""
    cur = since
    if until <= since:
        yield since, until
        return
    while cur < until:
        nxt = min(cur + chunk, until)
        yield cur, nxt
        cur = nxt


def list_workflow_runs_window(
    org: str,
    repo: str,
    workflow: str,
    created_since: datetime,
    per_page: int = 50,
    status: str = "completed",
    created_until: Optional[datetime] = None,
) -> tuple:
    """Return (runs, hit_filter_cap) for one created window."""
    start = created_since.strftime("%Y-%m-%dT%H:%M:%SZ")
    if created_until is not None:
        created = f"{start}..{created_until.strftime('%Y-%m-%dT%H:%M:%SZ')}"
    else:
        created = f">={start}"
    url = f"https://api.github.com/repos/{org}/{repo}/actions/workflows/{quote(workflow)}/runs"
    runs: List[Dict[str, Any]] = []
    page = 1
    total_count: Optional[int] = None
    while True:
        payload = github_get(
            url,
            params={
                "status": status,
                "created": created,
                "per_page": per_page,
                "page": page,
            },
        )
        if total_count is None:
            try:
                total_count = int(payload.get("total_count"))
            except (TypeError, ValueError):
                total_count = None
        batch = payload.get("workflow_runs") or []
        if not batch:
            break
        runs.extend(batch)
        if len(runs) >= GITHUB_FILTERED_RUN_CAP:
            return runs[:GITHUB_FILTERED_RUN_CAP], True
        if len(batch) < per_page:
            break
        page += 1
        time.sleep(0.2)
    hit_cap = total_count is not None and total_count >= GITHUB_FILTERED_RUN_CAP
    return runs, hit_cap


def list_run_jobs(
    org: str,
    repo: str,
    run_id: int,
    per_page: int = 100,
    attempt: Optional[int] = None,
) -> List[Dict[str, Any]]:
    base = f"https://api.github.com/repos/{org}/{repo}/actions/runs/{run_id}"
    url = f"{base}/attempts/{attempt}/jobs" if attempt else f"{base}/jobs"
    jobs: List[Dict[str, Any]] = []
    page = 1
    while True:
        payload = github_get(url, params={"per_page": per_page, "page": page})
        batch = payload.get("jobs") or []
        jobs.extend(batch)
        if len(batch) < per_page:
            break
        page += 1
        time.sleep(0.05)
    return jobs


def _gql_enum(value: Any) -> Optional[str]:
    if value is None:
        return None
    text = str(value).strip()
    return text.lower() if text else None


def check_run_to_job(node: Dict[str, Any]) -> tuple:
    """Map a GraphQL CheckRun to the REST job shape. Second value is True if steps were truncated."""
    steps_conn = node.get("steps") or {}
    if not isinstance(steps_conn, dict):
        steps_conn = {}
    truncated = bool((steps_conn.get("pageInfo") or {}).get("hasNextPage"))
    steps = []
    for step in steps_conn.get("nodes") or []:
        if not isinstance(step, dict):
            continue
        steps.append(
            {
                "name": step.get("name") or "",
                "status": _gql_enum(step.get("status")),
                "conclusion": _gql_enum(step.get("conclusion")),
                "started_at": step.get("startedAt"),
                "completed_at": step.get("completedAt"),
                "number": step.get("number"),
            }
        )
    job = {
        "id": node.get("databaseId"),
        "name": node.get("name") or "",
        "status": _gql_enum(node.get("status")),
        "conclusion": _gql_enum(node.get("conclusion")),
        "started_at": node.get("startedAt"),
        "completed_at": node.get("completedAt"),
        "steps": steps,
    }
    return job, truncated


def jobs_from_workflow_run_node(node: Dict[str, Any]) -> tuple:
    """Return (jobs, truncated) from a WorkflowRun GraphQL node."""
    suite = node.get("checkSuite") or {}
    runs_conn = suite.get("checkRuns") if isinstance(suite, dict) else {}
    if not isinstance(runs_conn, dict):
        runs_conn = {}
    truncated = bool((runs_conn.get("pageInfo") or {}).get("hasNextPage"))
    jobs: List[Dict[str, Any]] = []
    for check in runs_conn.get("nodes") or []:
        if not isinstance(check, dict):
            continue
        job, steps_cut = check_run_to_job(check)
        truncated = truncated or steps_cut
        jobs.append(job)
    return jobs, truncated


def fetch_jobs_graphql_batch(runs: List[Dict[str, Any]]) -> Dict[int, List[Dict[str, Any]]]:
    """Jobs via GraphQL. Truncated nodes are omitted so the caller can use REST."""
    node_ids = [str(run["node_id"]) for run in runs if run.get("node_id")]
    if not node_ids:
        return {}
    data = github_graphql(WORKFLOW_RUN_JOBS_GQL, {"ids": node_ids})
    out: Dict[int, List[Dict[str, Any]]] = {}
    for node in data.get("nodes") or []:
        if not isinstance(node, dict) or node.get("databaseId") is None:
            continue
        try:
            run_id = int(node["databaseId"])
        except (TypeError, ValueError):
            continue
        jobs, truncated = jobs_from_workflow_run_node(node)
        if not truncated:
            out[run_id] = jobs
    return out


def list_jobs_for_runs(
    org: str,
    repo: str,
    runs: List[Dict[str, Any]],
) -> Dict[int, Optional[List[Dict[str, Any]]]]:
    """GraphQL batch; REST per run when GQL is incomplete. None → queue in failed_runs."""
    by_id: Dict[int, Optional[List[Dict[str, Any]]]] = {}
    for offset in range(0, len(runs), GQL_JOBS_BATCH):
        batch = runs[offset : offset + GQL_JOBS_BATCH]
        try:
            mapped = fetch_jobs_graphql_batch(batch)
        except RateLimitExhausted:
            raise
        except Exception as exc:  # noqa: BLE001 — fall back per run
            print(f"Warning: GraphQL jobs batch failed, using REST: {exc}")
            mapped = {}
        for run in batch:
            ref = run_ref(run)
            if ref is None:
                continue
            run_id, attempt = ref
            if run_id in mapped:
                by_id[run_id] = mapped[run_id]
                continue
            try:
                by_id[run_id] = list_run_jobs(org, repo, run_id, attempt=attempt)
            except RateLimitExhausted:
                raise
            except NotFound:
                print(f"Run {run_id} is gone, not retrying")
                by_id[run_id] = []
            except Exception as exc:  # noqa: BLE001 — caller queues retry
                print(f"Warning: failed to list jobs for run {run_id}: {exc}")
                by_id[run_id] = None
            time.sleep(0.02)
    return by_id


def pull_requests_have_target(pulls: Any) -> bool:
    if not isinstance(pulls, list):
        return False
    for pull in pulls:
        if not isinstance(pull, dict):
            continue
        base = pull.get("base") if isinstance(pull.get("base"), dict) else {}
        if pull.get("number") is not None and base.get("ref"):
            return True
    return False


def _head_owner(run: Dict[str, Any]) -> str:
    repo = run.get("head_repository") if isinstance(run.get("head_repository"), dict) else {}
    owner = repo.get("owner") if isinstance(repo.get("owner"), dict) else {}
    return str(owner.get("login") or "")


def _as_pull_ref(pull: Dict[str, Any], run: Dict[str, Any]) -> Dict[str, Any]:
    base = pull.get("base") if isinstance(pull.get("base"), dict) else {}
    return {
        "number": pull.get("number"),
        "title": pull.get("title") or (run or {}).get("display_title") or "",
        "base": {"ref": base.get("ref")},
    }


def _pick_pull(pulls: Any, number: Any = None, sha: Any = None) -> Optional[Dict[str, Any]]:
    for pull in pulls or []:
        if not isinstance(pull, dict) or pull.get("number") is None:
            continue
        if number is not None and pull.get("number") != number:
            continue
        if sha:
            head = pull.get("head") if isinstance(pull.get("head"), dict) else {}
            got = head.get("sha")
            if got and got != sha:
                continue
        return pull
    return None


def _get_list(get, url: str, params: Optional[Dict[str, Any]] = None) -> list:
    try:
        payload = get(url, params=params)
    except RateLimitExhausted:
        raise
    except Exception as exc:  # noqa: BLE001 — keep exporting the run
        print("Warning: %s: %s" % (url, exc))
        return []
    return payload if isinstance(payload, list) else []


def attach_pull_requests(
    org: str,
    repo: str,
    run: Dict[str, Any],
    fetcher=None,
) -> Dict[str, Any]:
    """Fill number and base.ref when list-runs omits pull_requests (forks)."""
    get = fetcher or github_get
    if run.get("event") not in ("pull_request", "pull_request_target"):
        return run
    if pull_requests_have_target(run.get("pull_requests")):
        return run
    number = None
    existing = _pick_pull(run.get("pull_requests"))
    if existing is not None:
        number = existing.get("number")
    sha = run.get("head_sha")
    owner = _head_owner(run) or org
    branch = run.get("head_branch") or ""
    chosen = None
    if owner and branch:
        chosen = _pick_pull(
            _get_list(
                get,
                "https://api.github.com/repos/%s/%s/pulls" % (org, repo),
                {"head": "%s:%s" % (owner, branch), "state": "open", "per_page": 10},
            ),
            number=number,
            sha=None if number is not None else sha,
        )
    if chosen is None and sha:
        chosen = _pick_pull(
            _get_list(
                get,
                "https://api.github.com/repos/%s/%s/commits/%s/pulls" % (org, repo, quote(str(sha))),
            ),
            number=number,
        )
    if chosen is None:
        return run
    enriched = dict(run)
    enriched["pull_requests"] = [_as_pull_ref(chosen, run)]
    return enriched


def list_repo_runs(
    org: str,
    repo: str,
    status: str,
    *,
    created_since: Optional[datetime] = None,
    per_page: int = REPO_RUN_PAGE_SIZE,
    max_pages: int = REPO_RUN_MAX_PAGES,
    fetcher=None,
) -> tuple:
    """Repo-wide workflow runs for one status.

    Returns `(runs, truncated)`. `truncated` is True when pagination stopped at
    `max_pages` without seeing two empty pages (GitHub sometimes returns a short
    mid-list page).
    """
    get = fetcher or github_get
    url = f"https://api.github.com/repos/{org}/{repo}/actions/runs"
    params_base: Dict[str, Any] = {"status": status, "per_page": per_page}
    if created_since is not None:
        params_base["created"] = f">={created_since.strftime('%Y-%m-%dT%H:%M:%SZ')}"
    runs: List[Dict[str, Any]] = []
    seen = set()
    empty_streak = 0
    for page in range(1, max_pages + 1):
        params = dict(params_base)
        params["page"] = page
        batch = get(url, params=params).get("workflow_runs") or []
        if not batch:
            empty_streak += 1
            if empty_streak >= 2:
                # status/created filters are capped; empty tail can hide older runs.
                return runs, len(runs) >= GITHUB_FILTERED_RUN_CAP
            continue
        empty_streak = 0
        for run in batch:
            run_id = run.get("id")
            if run_id in seen:
                continue
            seen.add(run_id)
            runs.append(run)
        if page < max_pages:
            time.sleep(0.05)
    return runs, True


def collect_rows(
    org: str,
    repo: str,
    workflow: str,
    created_since: datetime,
    skip_job_ids: Optional[set] = None,
    failed: Optional[Dict[tuple, int]] = None,
    created_until: Optional[datetime] = None,
) -> List[Dict[str, Any]]:
    """Completed-run metrics for one workflow. Unlistable runs go into `failed`."""
    rows: List[Dict[str, Any]] = []
    run_count = 0
    skip_job_ids = skip_job_ids or set()
    until = created_until or datetime.now(timezone.utc)
    for chunk_start, chunk_end in created_chunks(created_since, until):
        chunk_runs, truncated = list_workflow_runs_window(
            org,
            repo,
            workflow,
            chunk_start,
            created_until=chunk_end,
            status="completed",
        )
        if truncated:
            raise RuntimeError(
                f"workflow {workflow} created {chunk_start.isoformat()}.."
                f"{chunk_end.isoformat()} hit GitHub's {GITHUB_FILTERED_RUN_CAP}-run cap"
            )
        ready = [run for run in chunk_runs if run_ref(run) is not None]
        if not ready:
            continue
        try:
            jobs_by_id = list_jobs_for_runs(org, repo, ready)
        except RateLimitExhausted:
            raise
        for run in ready:
            ref = run_ref(run)
            if ref is None:
                continue
            run_id, attempt = ref
            jobs = jobs_by_id.get(run_id)
            if jobs is None:
                print(f"Warning: no jobs payload for run {run_id}, queued for retry")
                if failed is not None and not record_failure(failed, ref):
                    print(
                        f"Run {run_id} attempt {attempt} gave up after {MAX_RETRY_ATTEMPTS} tries"
                    )
                continue
            rows.extend(
                metrics_from_workflow_run(
                    attach_pull_requests(org, repo, run),
                    jobs,
                    skip_job_ids=skip_job_ids,
                )
            )
            if failed is not None:
                failed.pop(ref, None)
            run_count += 1
            if run_count % 20 == 0:
                print(f"Collected {len(rows)} metric rows from {run_count} runs...")
    print(f"Collected {len(rows)} metric rows from {run_count} workflow runs")
    return rows


def run_ref(run: Dict[str, Any]) -> Optional[tuple]:
    try:
        return int(run["id"]), int(run.get("run_attempt") or 1)
    except (KeyError, TypeError, ValueError):
        return None


def fetch_run(org: str, repo: str, run_id: int, attempt: Optional[int] = None) -> Dict[str, Any]:
    """Fetch the stored attempt, not just the latest one.

    `GET /runs/{id}` returns whatever attempt is current, so a run that was
    re-run while held would have its old attempt's jobs dropped and its rows
    labelled with the new attempt.
    """
    base = f"https://api.github.com/repos/{org}/{repo}/actions/runs/{run_id}"
    if attempt:
        return github_get(f"{base}/attempts/{attempt}")
    return github_get(base)


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Export GitHub job/step timings as CI metrics")
    parser.add_argument("--org", default=os.environ.get("CI_METRICS_ORG", DEFAULT_ORG))
    parser.add_argument("--repo", default=os.environ.get("CI_METRICS_REPO", DEFAULT_REPO))
    parser.add_argument(
        "--workflow",
        action="append",
        default=None,
        help=(
            "Workflow file (repeatable or comma-separated). "
            "Default: built-in whitelist. Pass 'all' for every active workflow."
        ),
    )
    parser.add_argument("--hours", type=int, default=2, help="Cold-start lookback in hours (default 2)")
    parser.add_argument("--table-path", default=None)
    return parser.parse_args(argv)


def remember_ref(refs: List[tuple], ref: Optional[tuple]) -> None:
    if ref and ref not in refs:
        refs.append(ref)


def open_runs_to_save(
    listed: List[tuple],
    held: List[tuple],
    previous: List[tuple],
    list_failed: bool,
    exported: set,
) -> List[tuple]:
    pending: List[tuple] = []
    for ref in list(listed) + list(held):
        remember_ref(pending, ref)
    if not list_failed:
        return pending
    for run_id, attempt in previous:
        if already_exported(run_id, attempt, exported):
            continue
        remember_ref(pending, (run_id, attempt))
    return pending


def export_held_runs(
    org: str,
    repo: str,
    previous: List[tuple],
    still_open: List[tuple],
    known_jobs: set,
    failed: Dict[tuple, int],
) -> tuple:
    """Read runs that were open last time and have finished since.

    Returns (rows, held). `held` refs go back on the open list; a 404 run is
    dropped instead of being retried forever.
    """
    rows: List[Dict[str, Any]] = []
    held: List[tuple] = []
    for run_id, attempt in previous:
        ref = (run_id, attempt)
        if ref in still_open:
            continue
        try:
            run = fetch_run(org, repo, run_id, attempt)
        except RateLimitExhausted:
            raise
        except NotFound:
            print(f"Held run {run_id} attempt {attempt} is gone, dropping it")
            failed.pop(ref, None)
            continue
        except Exception as exc:  # noqa: BLE001
            print(f"Warning: failed to refresh run {run_id}: {exc}")
            if record_failure(failed, ref):
                remember_ref(held, ref)
            else:
                print(f"Held run {run_id} attempt {attempt} gave up after {MAX_RETRY_ATTEMPTS} tries")
            continue
        if run.get("status") != "completed":
            remember_ref(still_open, run_ref(run) or ref)
            continue
        try:
            jobs = list_run_jobs(org, repo, run_id, attempt=attempt)
            rows.extend(
                metrics_from_workflow_run(
                    attach_pull_requests(org, repo, run),
                    jobs,
                    skip_job_ids=known_jobs,
                )
            )
            failed.pop(ref, None)
        except RateLimitExhausted:
            raise
        except NotFound:
            print(f"Held run {run_id} attempt {attempt} has no jobs any more, dropping it")
            failed.pop(ref, None)
        except Exception as exc:  # noqa: BLE001
            print(f"Warning: failed to export finished run {run_id}: {exc}")
            if record_failure(failed, ref):
                remember_ref(held, ref)
            else:
                print(f"Held run {run_id} attempt {attempt} gave up after {MAX_RETRY_ATTEMPTS} tries")
    return rows, held


def since_for_workflow(
    workflow: str,
    hours: int,
    *,
    export_all: bool,
    is_default_allowlist: bool,
    cursors: Dict[str, datetime],
    last_export: Optional[datetime],
) -> datetime:
    if export_all:
        return completed_since(hours, None)
    if workflow in cursors:
        return completed_since(hours, cursors[workflow])
    if is_default_allowlist:
        return completed_since(hours, last_export)
    return completed_since(hours, None)


def main(argv=None) -> int:
    started_at = datetime.now(timezone.utc)
    limits_before = None
    try:
        args = parse_args(argv)
        try:
            limits_before = fetch_rate_limit()
            print_rate_limit("GitHub rate limit before", limits_before)
        except Exception as exc:  # noqa: BLE001 — export can still proceed
            print(f"Warning: could not read GitHub rate limit: {exc}")
        wanted = selected_workflows(args.workflow)
        export_all = wanted == ["all"]
        is_default_allowlist = wanted == list(DEFAULT_METRICS_WORKFLOWS)
        workflows = workflows_to_export(args.org, args.repo, args.workflow)
        cursors, cursors_ok = load_export_cursors()
        failed, failed_ok = load_failed_runs()
        open_runs, open_ok = load_open_runs()
        if not failed_ok or not open_ok or not cursors_ok:
            print(
                "Error: export state is unreadable; refusing to overwrite open/failed/cursor state",
                file=sys.stderr,
            )
            return 1
        last_export, watermark_ok = load_watermark()
        needs_watermark = (
            not export_all
            and is_default_allowlist
            and any(wf not in cursors for wf in workflows)
        )
        if needs_watermark and not watermark_ok:
            print(
                "Error: export watermark is unreadable and some workflows have no cursor; "
                "refusing to guess the window",
                file=sys.stderr,
            )
            return 1
        wm = last_export if watermark_ok else None
        window_starts = [
            since_for_workflow(
                wf,
                args.hours,
                export_all=export_all,
                is_default_allowlist=is_default_allowlist,
                cursors=cursors,
                last_export=wm,
            )
            for wf in workflows
        ]
        since = min(window_starts) if window_starts else completed_since(args.hours, None)
        exported, known_jobs = exported_ids(since, table_path=args.table_path)
        print(
            f"Exporting {args.org}/{args.repo} workflows={workflows} "
            f"since {since.isoformat()} skip_jobs={len(known_jobs)} "
            f"exported_runs={len(exported)} retry={len(failed)}"
            + (" backfill=all" if export_all else "")
        )
        rows: List[Dict[str, Any]] = []
        still_open: List[tuple] = []
        list_failed = False
        rate_limited = False
        open_since = started_at - OPEN_RUN_LOOKBACK
        previous = open_runs + list(failed)
        advanced: Dict[str, datetime] = {}
        held: List[tuple] = []
        try:
            for workflow in workflows:
                wf_since = since_for_workflow(
                    workflow,
                    args.hours,
                    export_all=export_all,
                    is_default_allowlist=is_default_allowlist,
                    cursors=cursors,
                    last_export=wm,
                )
                wf_ok = True
                try:
                    rows.extend(
                        collect_rows(
                            args.org,
                            args.repo,
                            workflow,
                            wf_since,
                            known_jobs,
                            failed,
                            created_until=started_at,
                        )
                    )
                except RateLimitExhausted:
                    raise
                except NotFound:
                    if is_default_allowlist and workflow in DEFAULT_METRICS_WORKFLOWS:
                        print(f"Warning: workflow {workflow} not found, skipping")
                        wf_ok = False
                    else:
                        list_failed = True
                        wf_ok = False
                        print(f"Error: workflow {workflow} not found")
                except Exception as exc:  # noqa: BLE001 — keep other workflows
                    list_failed = True
                    wf_ok = False
                    print(f"Warning: failed to export workflow {workflow}: {exc}")
                for status in ("in_progress", "queued"):
                    try:
                        open_listed, open_truncated = list_workflow_runs_window(
                            args.org,
                            args.repo,
                            workflow,
                            open_since,
                            status=status,
                            created_until=started_at,
                        )
                        if open_truncated:
                            list_failed = True
                            wf_ok = False
                            print(
                                f"Warning: {workflow} {status} list hit the run cap; "
                                "keeping cursors"
                            )
                        for run in open_listed:
                            remember_ref(still_open, run_ref(run))
                    except RateLimitExhausted:
                        raise
                    except NotFound:
                        if not (is_default_allowlist and workflow in DEFAULT_METRICS_WORKFLOWS):
                            list_failed = True
                            wf_ok = False
                        break
                    except Exception as exc:  # noqa: BLE001
                        list_failed = True
                        wf_ok = False
                        print(f"Warning: failed to list {status} runs for {workflow}: {exc}")
                if wf_ok and not export_all:
                    advanced[workflow] = started_at
            held_rows, held = export_held_runs(
                args.org, args.repo, previous, still_open, known_jobs, failed
            )
            rows.extend(held_rows)
        except RateLimitExhausted as exc:
            rate_limited = True
            held = [ref for ref in previous if ref not in still_open]
            print(f"Warning: {exc}; stopping early and keeping cursors")
        pending = open_runs_to_save(still_open, held, previous, list_failed or rate_limited, exported)
        uploaded = 0
        if rows:
            uploaded = upload_rows(rows, table_path=args.table_path)
            if uploaded <= 0:
                print(
                    "Error: metrics were not uploaded, keeping cursors and open-run list",
                    file=sys.stderr,
                )
                return 1
        else:
            print("No GitHub job metric rows to upload")
        state_ok = save_open_runs(pending)
        if not state_ok and pending:
            print("Warning: in-progress runs stay on the previous open-run list")
        if not save_failed_runs(failed):
            state_ok = False
        if advanced and not rate_limited:
            merged = dict(cursors)
            merged.update(advanced)
            if not save_export_cursors(merged):
                state_ok = False
                print("Warning: export cursors were not saved")
        elif export_all:
            print("Cursors left in place: workflow=all is a backfill")
        elif list_failed or rate_limited or not state_ok:
            print("Cursors left in place: this window was not fully exported")
        if list_failed and uploaded == 0 and not rows:
            return 1
        return 0
    except Exception as exc:  # noqa: BLE001 — report, but never hide the failure
        print(f"Error: GitHub job metrics export failed: {exc}", file=sys.stderr)
        return 1
    finally:
        try:
            limits_after = fetch_rate_limit()
            print_rate_limit("GitHub rate limit after", limits_after, before=limits_before)
        except Exception as exc:  # noqa: BLE001
            print(f"Warning: could not read GitHub rate limit after export: {exc}")


if __name__ == "__main__":
    raise SystemExit(main())
