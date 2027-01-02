import os
from datetime import datetime, timezone
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace as Obj
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import nbs_main_autosync as sync


def pull(*paths, labeled=False, number=42):
    files = [Obj(filename=path, status="modified") for path in paths]
    return Obj(number=number, base=Obj(ref="main"), merged=True, changed_files=len(files),
               merged_at=datetime(2026, 12, 1, tzinfo=timezone.utc), get_files=Mock(return_value=files),
               labels=[Obj(name="nbs2")] if labeled else [], html_url=f"https://example.org/pull/{number}")


class SelectionTest(unittest.TestCase):
    def test_entire_diff_must_match(self):
        self.assertTrue(sync.eligible(pull("ydb/core/nbs/a/b", "ydb/core/grpc_services/rpc_nbs.cpp")))
        for path in ("ydb/core/nbs_extra/a", "ydb/core/grpc_services/rpc_nbs/foo",
                     "ydb/core/protos/blobstorage_ddisk.proto.extra", "ydb/core/grpc_services/ya.make"):
            with self.subTest(path=path):
                self.assertFalse(sync.eligible(pull("ydb/core/nbs/a", path)))

    def test_rename_and_truncated_files(self):
        pr = pull("ydb/core/nbs/a")
        file = pr.get_files()[0]
        file.status = "renamed"
        file.previous_filename = "other/file"
        self.assertFalse(sync.eligible(pr))
        file.previous_filename = "ydb/core/nbs/b"
        self.assertTrue(sync.eligible(pr))
        pr.changed_files = 2
        self.assertFalse(sync.eligible(pr))
        self.assertFalse(sync.eligible(pull()))

    def test_label_overrides_only_paths(self):
        pr = pull("other/file", labeled=True)
        self.assertTrue(sync.eligible(pr))
        pr.get_files.assert_not_called()
        pr.merged = False
        self.assertFalse(sync.eligible(pr))
        pr.merged = True
        pr.base.ref = "other"
        self.assertFalse(sync.eligible(pr))

    def test_nightly_overlap_and_order(self):
        class Page(list):
            totalCount = 3

        client, repo = Mock(), Mock()
        client.search_issues.return_value = Page([Obj(number=n) for n in (3, 1, 2)])
        repo.get_pull.side_effect = lambda n: pull("other", number=n, labeled=n != 2)
        self.assertEqual(sync.nightly(client, repo, datetime.now(timezone.utc)), [1, 3])
        self.assertEqual(client.search_issues.call_count, 2)

    def test_existing_closed_or_manual_backport(self):
        repo, source = Mock(), pull(labeled=True)
        existing = Obj(created_at=source.merged_at, head=Obj(repo=repo, ref=sync.branch_name(42)),
                       state="closed", body="")
        repo.get_pulls.return_value = [existing]
        self.assertIs(sync.find_existing(repo, source), existing)
        existing.head.ref = "robots/backport/cherry-pick-branch"
        existing.body = "* PR " + source.html_url + "0"
        self.assertIsNone(sync.find_existing(repo, source))
        existing.body = "* PR " + source.html_url
        self.assertIs(sync.find_existing(repo, source), existing)


class GitTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name)
        self.git("init", "-q")
        self.git("config", "user.name", "test")
        self.git("config", "user.email", "test@example.org")
        self.base = self.commit("base")
        self.head = self.commit("new")
        self.git("checkout", "-q", "--detach", self.base)

    def git(self, *args):
        return sync.git(*args, cwd=self.path)

    def commit(self, value, filename="file"):
        (self.path / filename).write_text(value + "\n")
        self.git("add", filename)
        self.git("commit", "-qm", "test")
        return self.git("rev-parse", "HEAD")

    def test_validate_final_diff(self):
        (self.path / "ydb/core/nbs").mkdir(parents=True)
        self.commit("ok", "ydb/core/nbs/a")
        sync.validate_paths(self.path, self.base)
        self.commit("unexpected", "another")
        with self.assertRaises(ValueError):
            sync.validate_paths(self.path, self.base)

    def test_clean_conflict_and_already_present(self):
        for content, filename, clean in (("unrelated", "other", True), ("conflicting", "file", False),
                                         ("new", "file", True)):
            target = self.commit(content, filename)
            self.assertEqual(sync.check_diff(self.base, self.head, target, self.path), clean)
            self.assertEqual(self.git("rev-parse", "HEAD"), target)
            self.assertEqual(self.git("status", "--porcelain"), "")


@patch.dict(os.environ, {"TOKEN": "test", "GITHUB_ACTOR": "actor",
                         "GITHUB_REPOSITORY": "owner/repo", "GITHUB_RUN_ID": "1"})
class AutomationTest(unittest.TestCase):
    def test_check_publishes_to_head(self):
        repo = Mock()
        pr = pull(labeled=True)
        pr.state, pr.head, pr.base.sha = "open", Obj(sha="head"), "main"
        with patch.object(sync, "git"), patch.object(sync, "check_diff", return_value=False):
            self.assertFalse(sync.check(repo, pr, "head"))
        repo.get_commit.assert_called_once_with("head")
        status = repo.get_commit.return_value.create_status
        self.assertEqual([call.args[0] for call in status.call_args_list], ["pending", "failure"])
        pr.labels = []
        self.assertTrue(sync.check(repo, pr, "head"))
        self.assertEqual(status.call_args.args[0], "success")

    def test_skip_existing(self):
        with patch.object(sync, "find_existing", return_value=Mock()), patch.object(sync, "notify") as notify, \
                patch.object(sync.cherry_pick, "process_branch") as process:
            sync.create(Mock(), pull(labeled=True))
            notify.assert_called_once()
            process.assert_not_called()

    def test_only_complete_clean_backport_gets_automerge(self):
        for conflict, incomplete, expected in ((False, None, ("nbs2", "automerge")),
                                               (True, None, ("nbs2",)), (False, "partial", ("nbs2",))):
            repo = Mock()
            repo.get_pulls.return_value = []
            info = Obj(commit_shas=["sha"], incomplete_note=incomplete)
            result = Obj(pr=Mock(draft=conflict), has_conflicts=conflict)
            with patch.object(sync, "git"), patch.object(sync, "notify"), \
                    patch.object(sync.cherry_pick, "create_pr_source", return_value=info), \
                    patch.object(sync.cherry_pick, "process_branch", return_value=result) as process:
                sync.create(repo, pull("other", labeled=True))
                self.assertFalse(process.call_args.kwargs["native_automerge"])
                self.assertEqual(process.call_args.args[1], "nbs2-26-4-1")
                result.pr.add_to_labels.assert_called_once_with(*expected)


if __name__ == "__main__":
    unittest.main()
