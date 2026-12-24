import subprocess
import tempfile
import unittest
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock

import yaml

from scaler.cloud_config import create_userdata
from scaler.controller import ScaleController
from scaler.jobs import get_jobs_summary


def job_row(*labels):
    return {"labels": list(labels), "count_queued": 1, "count_in_progress": 0}


class JobPresetsTest(unittest.TestCase):
    def test_extracts_only_the_exact_label_prefix(self):
        ch = Mock()
        ch.select.return_value = [
            job_row("self-hosted", "auto-provisioned"),
            job_row("build-preset-relwithdebinfo"),
            job_row("build-preset-build-preset-debug"),
        ]
        self.assertEqual(
            [job.preset for job in get_jobs_summary(ch)],
            ["default", "relwithdebinfo", "build-preset-debug"],
        )

    def test_skips_jobs_with_empty_or_ambiguous_preset_labels(self):
        ch = Mock()
        ch.select.return_value = [
            job_row("build-preset-"),
            job_row("build-preset-debug", "build-preset-relwithdebinfo"),
        ]
        self.assertEqual(get_jobs_summary(ch), [])


class ProvisioningPresetsTest(unittest.TestCase):
    def setUp(self):
        self.ch = Mock()
        self.gh = Mock()
        self.yc = Mock()
        self.controller = ScaleController(
            SimpleNamespace(vm_presets={"default": {"queue_scale_up_delay_seconds": 0}}),
            self.ch,
            self.gh,
            self.yc,
            Event(),
        )

    def test_unknown_preset_is_rejected_before_provisioning(self):
        with self.assertRaisesRegex(ValueError, "Unconfigured runner preset"):
            self.controller.start_runner("unconfigured")
        self.gh.get_new_runner_token.assert_not_called()
        self.yc.start_vm.assert_not_called()

    def test_configured_preset_can_be_provisioned(self):
        self.controller.cfg = SimpleNamespace(
            vm_presets={"default": {}, "relwithdebinfo": {"additional_labels": ["test-label"]}},
            ssh_keys=[],
            agent_mirror_url_prefix="https://example.invalid/mirror",
            yc_zones=[{"zone_id": "test-zone", "subnet_id": "test-subnet"}],
        )
        self.gh.html_url = "https://example.invalid/repo"
        self.gh.get_new_runner_token.return_value = "fixture-token"

        self.controller.start_runner("relwithdebinfo")

        self.gh.get_new_runner_token.assert_called_once_with()
        self.yc.start_vm.assert_called_once()
        self.assertEqual(self.yc.start_vm.call_args.args[3], "relwithdebinfo")

    def test_unknown_queue_label_does_not_get_a_default_runner(self):
        self.ch.select.return_value = [job_row("build-preset-unconfigured")]
        self.yc.get_vm_list.return_value = ({}, 0, 0)
        self.gh.get_runners.return_value = []
        with self.assertLogs("scaler.controller", level="WARNING"):
            self.controller.tick()
        self.gh.get_new_runner_token.assert_not_called()
        self.yc.start_vm.assert_not_called()


class UserdataTest(unittest.TestCase):
    def test_install_env_preserves_literal_values_when_sourced(self):
        repo_url = "https://example.invalid/repo with spaces"
        token = 'fixture "token"'
        runner_name = "fixture runner's name"
        labels = ["auto-provisioned", "fixture $HOME label"]
        mirror_url = "https://example.invalid/mirror"
        preset = 'fixture "$HOME" preset'
        cloud_config = yaml.safe_load(create_userdata(repo_url, token, runner_name, labels, [], mirror_url, preset))
        install_env = next(item["content"] for item in cloud_config["write_files"] if item["path"] == "/install_runner.env")

        with tempfile.TemporaryDirectory() as workdir:
            env_path = Path(workdir) / "install_runner.env"
            env_path.write_bytes(install_env)
            result = subprocess.run(
                [
                    "bash",
                    "-ec",
                    'source "$1"; printf "%s\\0" "$RUNNER_USERNAME" "$REPO_URL" "$GITHUB_TOKEN" '
                    '"$RUNNER_NAME" "$RUNNER_LABELS" "$AGENT_MIRROR_URL_PREFIX" "$PRESET_NAME"',
                    "test",
                    str(env_path),
                ],
                capture_output=True,
                check=True,
            )
        self.assertEqual(
            result.stdout.split(b"\0")[:-1],
            [value.encode() for value in ("runner", repo_url, token, runner_name, ",".join(labels), mirror_url, preset)],
        )
