import io
import os
import re
import sys
import tempfile
import textwrap
import types
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

WORKFLOWS = Path(__file__).resolve().parents[2] / "workflows"
PROBE = re.compile(r"^ +python3 -(?: --export-fetch-url)? <<'PY'\n(.*?)^ +PY$", re.M | re.S)
SWITCH = re.compile(
    r'^ +cd "\$\{RUNNER_TEMP\}"\n(?:^ .*\n)*?^ +fi\n',
    re.M,
)


def probe_source(workflow):
    source, = PROBE.findall(workflow.read_text())
    return textwrap.dedent(source)


def switch_source(workflow):
    source, = SWITCH.findall(workflow.read_text())
    return textwrap.dedent(source)


probe = types.ModuleType("github_proxy_probe")
sys.modules[probe.__name__] = probe
workflow = WORKFLOWS / "pr_check.yml"
exec(compile(probe_source(workflow), str(workflow), "exec"), probe.__dict__)


MB = 1_000_000
RECEIVING_DONE = b"Receiving objects: 100% (12/12), done.\r"


class ProbeTest(unittest.TestCase):
    def test_workflows_embed_the_same_probe(self):
        expected = probe_source(workflow)
        for name in ("cherry_pick_v2", "collect_analytics_fast", "rebase", "run_tests"):
            with self.subTest(workflow=name):
                self.assertEqual(probe_source(WORKFLOWS / f"{name}.yml"), expected)

    def test_workflows_embed_the_same_switch(self):
        expected = switch_source(workflow)
        self.assertIn('cd "${RUNNER_TEMP}"', expected)
        self.assertIn("GH_FETCH_PROXY_URL=", expected)
        for name in ("cherry_pick_v2", "collect_analytics_fast", "rebase", "run_tests"):
            with self.subTest(workflow=name):
                self.assertEqual(switch_source(WORKFLOWS / f"{name}.yml"), expected)

    def sample(self, frames, git_progress=b""):
        timestamps, sizes, statuses = zip(*frames)
        statuses_iter = iter(statuses)
        clone = mock.Mock(pid=123)

        def poll():
            clone.returncode = next(statuses_iter)
            return clone.returncode

        def start(*args, stderr, **kwargs):
            os.write(stderr.fileno(), git_progress)
            return clone

        clone.poll.side_effect = poll
        with (
            mock.patch.object(probe.time, "monotonic", side_effect=[0, *timestamps]),
            mock.patch.object(probe.time, "sleep"),
            mock.patch.object(probe, "pack_size", side_effect=sizes),
            mock.patch.object(probe.subprocess, "Popen", side_effect=start),
            mock.patch.object(probe.os, "killpg") as kill,
        ):
            result = probe.probe([])
        if statuses[-1] is None:
            kill.assert_called_once_with(clone.pid, probe.signal.SIGKILL)
            clone.wait.assert_called_once()
        else:
            kill.assert_not_called()
        return result

    def test_receiving_done_does_not_hide_stall_before_checksum(self):
        result = self.sample([(1, MB, None), (9, 401 * MB, None), (16, 401 * MB, None)], RECEIVING_DONE)
        self.assertEqual(result, probe.Result(401 * MB, 400 * MB / 15, "pack stalled", failed=True))

    def test_resolving_deltas_does_not_count_as_stall(self):
        frames = [(1, MB, None), (9, 401 * MB, None), (16, 401 * MB, None)]
        result = self.sample(frames, RECEIVING_DONE + b"Resolving deltas: 50% (3/6)\r")
        self.assertEqual(result, probe.Result(401 * MB, 50 * MB, "pack received"))

    def test_successful_clone_excludes_local_processing_time(self):
        result = self.sample([(1, MB, None), (9, 401 * MB, None), (14, 401 * MB, 0)])
        self.assertEqual(result, probe.Result(401 * MB, 50 * MB, "clone completed"))

    def test_quick_clone_has_no_speed_sample(self):
        result = self.sample([(1, 10 * MB, 0)])
        self.assertEqual(result, probe.Result(10 * MB, None, "clone completed"))

    def test_timeout_without_pack(self):
        result = self.sample([(45, 0, None)])
        self.assertEqual(result, probe.Result(0, 0, "timeout waiting for pack", failed=True))

    def test_git_error(self):
        result = self.sample([(1, 0, 128)])
        self.assertEqual(result, probe.Result(0, 0, "git error (128)", failed=True))

    def test_proxy_selection_and_export(self):
        url = "https://proxy.example"
        rewrite = f"url.{url}/https://github.com/.insteadOf"
        routes = [[], ["-c", f"{rewrite}=https://github.com/"]]
        fast = probe.Result(20 * MB, 2 * MB, "sample completed")
        boundary = probe.Result(15 * MB, MB, "sample completed")
        slow = probe.Result(100_000, 100_000, "sample completed")
        quick = probe.Result(MB, None, "clone completed")
        failed = probe.Result(0, 0, "git error (128)", failed=True)
        stalled = probe.Result(401 * MB, 400 * MB / 15, "pack stalled", failed=True)
        cases = [
            ("fast", [fast], False),
            ("exactly 1 MB/s", [boundary], False),
            ("unmeasured direct", [quick], False),
            ("slow with faster proxy", [slow, fast], True),
            ("slow with equally slow proxy", [slow, slow], False),
            ("slow with unmeasured proxy", [slow, quick], False),
            ("stalled with working proxy", [stalled, slow], True),
            ("failed with working proxy", [failed, quick], True),
            ("both failed", [failed, failed], False),
        ]
        for name, results, uses_proxy in cases:
            for export_fetch_url in (False, True):
                with self.subTest(case=name, export_fetch_url=export_fetch_url), tempfile.TemporaryDirectory() as tmp:
                    env_file = Path(tmp) / "env"
                    with (
                        mock.patch.dict(os.environ, {"GH_PROXY_URL": url, "GITHUB_ENV": str(env_file)}),
                        mock.patch.object(probe, "probe", side_effect=results) as run,
                        redirect_stdout(io.StringIO()),
                    ):
                        probe.main(export_fetch_url)
                    self.assertEqual(run.call_args_list, [mock.call(route) for route in routes[:len(results)]])
                    exported = dict(line.split("=", 1) for line in env_file.read_text().splitlines())
                    expected = {
                        "GH_PROXY_MEASURED": "1",
                        "GH_PROXY_USED": str(uses_proxy).lower(),
                        "GH_PROXY_DIRECT_MBPS": f"{(results[0].bps or 0) / MB:.2f}",
                        "GH_PROXY_PROXY_MBPS": f"{(results[1].bps or 0) / MB:.2f}" if len(results) == 2 else "0.00",
                        "GH_PROXY_PROXY_STATUS": results[1].reason if len(results) == 2 else "skipped",
                    }
                    if uses_proxy:
                        expected.update(
                            GIT_CONFIG_COUNT="1",
                            GIT_CONFIG_KEY_0=rewrite,
                            GIT_CONFIG_VALUE_0="https://github.com/",
                        )
                        if export_fetch_url:
                            expected["GH_FETCH_PROXY_URL"] = url
                    self.assertEqual(exported, expected)
