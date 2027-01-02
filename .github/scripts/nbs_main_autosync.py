#!/usr/bin/env python3
"""Check and backport main PRs to the NBS release branch."""

import argparse
from datetime import datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
import re
import subprocess
import tempfile

from github import Auth, Github

import cherry_pick_v2 as cherry_pick


CONFIG = json.loads((Path(__file__).parents[1] / "config/nbs_main_autosync.json").read_text())
TARGET = CONFIG["target_branch"]
LABEL = "nbs2"
CONTEXT = f"Backport to {TARGET}"
MARKER = f"<!-- nbs-main-autosync:{TARGET} -->"
LOG = logging.getLogger("nbs-main-autosync")


def allowed(path):
    if not path:
        return False
    for pattern in CONFIG["paths"]:
        if pattern.endswith("/") and path.startswith(pattern):
            return True
        if pattern.endswith("*"):
            prefix = pattern[:-1]
            if path.startswith(prefix) and "/" not in path[len(prefix):]:
                return True
        elif path == pattern:
            return True
    return False


def labeled(pr):
    return LABEL in {label.name for label in pr.labels}


def eligible(pr):
    if pr.base.ref != "main" or not pr.merged:
        return False
    if labeled(pr):
        return True
    files = list(pr.get_files())
    return bool(files) and len(files) == pr.changed_files and all(
        allowed(f.filename) and (f.status != "renamed" or allowed(f.previous_filename))
        for f in files
    )


def nightly(client, repo, now):
    # Overlap runs to tolerate scheduling delays and GitHub search indexing.
    # Split the query to stay below GitHub's 1000-result search limit.
    selected = []
    for hours in (48, 24):
        start = (now - timedelta(hours=hours)).strftime("%Y-%m-%dT%H:%M:%SZ")
        end = (now - timedelta(hours=hours - 24)).strftime("%Y-%m-%dT%H:%M:%SZ")
        issues = client.search_issues(
            f"repo:{repo.full_name} is:pr base:main is:merged merged:{start}..{end}"
        )
        if issues.totalCount > 1000:
            raise RuntimeError("Too many merged PRs for a single search window")
        for issue in issues:
            pr = repo.get_pull(issue.number)
            if eligible(pr):
                selected.append((pr.merged_at, pr.number))
    return [number for _, number in sorted(set(selected))]


def git(*args, cwd=None):
    return subprocess.check_output(["git", *args], cwd=cwd, text=True).strip()


def check_diff(base, head, target, cwd=None):
    # Give both trees the same parent to replay just the PR delta. No checkout,
    # hooks, build or execution of the contributor's files is needed.
    def with_parent(rev):
        return git("commit-tree", f"{rev}^{{tree}}", "-p", base, "-m", "backport check", cwd=cwd)

    result = subprocess.run(
        ["git", "merge-tree", "--write-tree", "--name-only", with_parent(target), with_parent(head)],
        cwd=cwd, stdout=subprocess.PIPE, text=True,
    )
    if result.returncode == 1:
        print("Conflicting paths:", ascii(result.stdout.split("\n\n", 1)[0].splitlines()[1:]))
        return False
    result.check_returncode()
    return True


def check(repo, pr, sha):
    if pr.head.sha != sha or pr.base.ref != "main" or pr.state != "open":
        return True
    commit = repo.get_commit(sha)

    def report(state, message):
        commit.create_status(state, target_url=run_url(), description=message, context=CONTEXT)

    if not labeled(pr):
        report("success", "Backport not requested")
        return True
    report("pending", f"Checking the PR diff against {TARGET}")
    try:
        base = repo.compare(pr.base.sha, sha).merge_base_commit.sha
        target = repo.get_branch(TARGET).commit.sha
        git("fetch", "--no-tags", "--filter=blob:none", "--depth=1", "origin", base, sha, target)
        clean = check_diff(base, sha, target)
    except Exception:
        report("error", "Could not check the backport. See workflow logs.")
        raise
    report("success" if clean else "failure",
           f"Applies cleanly to {TARGET}" if clean else f"Conflicts with {TARGET}")
    return clean


def run_url():
    return f"https://github.com/{os.environ['GITHUB_REPOSITORY']}/actions/runs/{os.environ['GITHUB_RUN_ID']}"


def branch_name(number):
    return f"robots/backport/{TARGET}-main-pr-{number}"


def find_existing(repo, source):
    # Include closed PRs so a manual rejection is respected on the next run.
    for pr in repo.get_pulls(state="all", base=TARGET, sort="created", direction="desc"):
        if pr.created_at < source.merged_at:
            break
        if pr.head.repo and pr.head.repo.full_name == repo.full_name and (
            pr.head.ref == branch_name(source.number)
            or (pr.head.ref.startswith("robots/backport/") and f"* PR {source.html_url}" in (pr.body or "").splitlines())
        ):
            return pr
    return None


def comment(source, message):
    body = f"{MARKER}\n### NBS backport to `{TARGET}`\n\n{message}"
    for previous in source.get_issue_comments():
        if previous.user.login.lower() == "ydbot" and (previous.body or "").startswith(MARKER):
            if previous.body != body:
                previous.edit(body)
            return
    source.create_issue_comment(body)


def backport_status(pr):
    labels = {label.name for label in pr.labels}
    if pr.merged:
        return "Merged"
    if pr.state == "closed":
        return "Closed without merging"
    if pr.draft:
        return "Draft, manual conflict resolution required"
    if "automerge-blocked" in labels:
        return "Automerge blocked, check the failed tests"
    if "automerge-retry" in labels:
        return "Automerge retry pending"
    if "automerge" in labels:
        return "Automerge enabled, waiting for checks_integrated"
    return "Manual review required, automerge disabled"


def notify(source, pr):
    comment(source, f"{pr.html_url} — {backport_status(pr)}.")


def validate_paths(directory, target):
    # A merge may have been reconstructed from individual commits. Check the
    # actual backport too, including both sides of any renames.
    paths = subprocess.check_output(
        ["git", "diff", "--no-renames", "--name-only", "-z", target, "HEAD"], cwd=directory,
    ).split(b"\0")
    if any(not allowed(os.fsdecode(path)) for path in paths if path):
        raise ValueError("Backport changes paths outside the NBS allowlist")


def create(repo, source):
    if not eligible(source):
        return
    existing = find_existing(repo, source)
    if existing:
        notify(source, existing)
        return
    info = cherry_pick.create_pr_source(source, repo, LOG)
    with tempfile.TemporaryDirectory(prefix="nbs-backport-") as directory:
        git("clone", "--single-branch", "--branch", TARGET, "--filter=blob:none",
            f"https://github.com/{repo.full_name}.git", directory)
        try:
            result = cherry_pick.process_branch(
                directory, TARGET, branch_name(source.number), info.commit_shas,
                repo.full_name, repo, os.environ["TOKEN"], [info], os.environ["GITHUB_ACTOR"],
                run_url(), os.getenv("GITHUB_STEP_SUMMARY"), LOG, native_automerge=False,
                validate_before_push=None if labeled(source) else validate_paths,
            )
        except cherry_pick.ChangesAlreadyAppliedError:
            comment(source, f"Changes already present in `{TARGET}`.")
            return
    labels = [LABEL]
    if not result.has_conflicts and not info.incomplete_note and not result.pr.draft:
        labels.append("automerge")
    result.pr.add_to_labels(*labels)
    notify(source, repo.get_pull(result.pr.number))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["check", "select", "create", "status"])
    parser.add_argument("--pr", type=int)
    parser.add_argument("--sha")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    client = Github(auth=Auth.Token(os.environ["TOKEN"]), per_page=100)
    repo = client.get_repo(os.environ["GITHUB_REPOSITORY"])
    if args.command == "select":
        numbers = [args.pr] if args.pr else nightly(client, repo, datetime.now(timezone.utc))
        with open(os.environ["GITHUB_OUTPUT"], "a") as out:
            print(f"numbers={json.dumps(numbers)}", file=out)
        return
    pr = repo.get_pull(args.pr)
    if args.command == "check":
        if not check(repo, pr, args.sha):
            raise SystemExit(1)
    elif args.command == "create":
        try:
            create(repo, pr)
        except Exception:
            comment(pr, f"[Automatic backport failed]({run_url()}). Please inspect the workflow logs.")
            raise
    else:
        match = re.fullmatch(branch_name(r"(\d+)"), pr.head.ref)
        if match and pr.base.ref == TARGET and pr.head.repo and pr.head.repo.full_name == repo.full_name:
            notify(repo.get_pull(int(match[1])), pr)


if __name__ == "__main__":
    main()
