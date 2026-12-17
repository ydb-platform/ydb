import datetime
import logging
import time
import random
from threading import Event
from collections import defaultdict

import grpc
import requests

from .ch import Clickhouse
from .cloud_config import create_userdata
from .gh import Github
from .jobs import get_jobs_summary
from .utils import generate_short_id, ExpireItemsSet
from .yc import YandexCloudProvider

logger = logging.getLogger(__name__)


class DynamicValue:
    def __init__(self, value):
        self.default = self.current = value
        self.expire_time = None

    def update_for(self, value, seconds):
        self.current = value
        self.expire_time = time.time() + seconds

    def get(self):
        if self.expire_time is not None:
            if time.time() > self.expire_time:
                self.current = self.default
                self.expire_time = None
        return self.current


class TimeoutFlag:
    def __init__(self, expire_time=300):
        self._value = False
        self.expire_time = expire_time
        self.expire_ts = None

    def set(self):
        self.expire_ts = time.time() + self.expire_time
        self._value = True

    def clear(self):
        self.expire_ts = None
        self._value = False

    @property
    def value(self):
        if self.expire_ts is None:
            return self._value

        if time.time() > self.expire_ts:
            self.clear()

        return self._value

    def __bool__(self):
        return self.value


class VMQuotaError(Exception):
    pass


class ScaleController:
    prefix = "ghrun"

    resource_exhausted_pause = 30
    ignored_presets_log_interval = 60
    runner_delete_retry_seconds = 60

    # 10 minute limit for start VM and register github runner
    stale_runner_threshold = datetime.timedelta(seconds=600)

    def __init__(self, cfg, ch: Clickhouse, gh: Github, yc: YandexCloudProvider, exit_event: Event):
        self.logger = logging.getLogger(__name__)
        self.cfg = cfg
        self.ch = ch
        self.gh = gh
        self.yc = yc
        self.maximum_vms = DynamicValue(40)
        self.resource_exhausted = TimeoutFlag(self.resource_exhausted_pause)
        self.wait_for_runners = defaultdict(lambda: ExpireItemsSet(600, "wait_for_runners"))
        self.idle_since = {}
        self.queue_nonempty_since = {}
        self.runner_delete_retry_after = {}
        self.last_ignored_presets_log = 0
        self.exit_event = exit_event

    def get_preset_config(self, preset_name):
        preset = self.cfg.vm_presets["default"].copy()
        if preset_name in self.cfg.vm_presets:
            preset.update(self.cfg.vm_presets[preset_name])
        return preset

    def tick(self):
        queues = get_jobs_summary(self.ch)

        runner_vms, vm_count, vm_provisioning = self.yc.get_vm_list(self.prefix)
        self.logger.info("vms: %s/%s (total/provisioning)", vm_count, vm_provisioning)

        runner_list = self.gh.get_runners()
        managed_runners = [runner for runner in runner_list if runner.has_tag(self.prefix)]
        registered_runner_names = {runner.name for runner in managed_runners}

        queued_by_preset = defaultdict(int)
        in_progress_by_preset = defaultdict(int)
        for queue in queues:
            queued_by_preset[queue.preset] += queue.in_queue
            in_progress_by_preset[queue.preset] += queue.in_progress

        online_by_preset = defaultdict(int)
        available_by_preset = defaultdict(int)
        for runner in managed_runners:
            if runner.preset is None or not runner.online:
                continue
            online_by_preset[runner.preset] += 1
            if not runner.busy:
                available_by_preset[runner.preset] += 1

        presets = set(self.cfg.vm_presets)
        ignored_presets = (set(queued_by_preset) | set(self.wait_for_runners)) - presets
        now_ts = time.time()
        if ignored_presets and now_ts - self.last_ignored_presets_log >= self.ignored_presets_log_interval:
            ignored_summary = ", ".join(
                f"{preset_name}={queued_by_preset[preset_name]}/{in_progress_by_preset[preset_name]}"
                for preset_name in sorted(ignored_presets)
            )
            self.logger.warning("ignore unconfigured presets (jobs queued/in_progress): %s", ignored_summary)
            self.last_ignored_presets_log = now_ts

        resource_exhausted = bool(self.resource_exhausted)
        for preset_name in sorted(presets):
            wait_for_runners = self.wait_for_runners[preset_name]
            wait_for_runners.evict_expired()
            pending_runners = sum(name not in registered_runner_names for name in wait_for_runners.items)
            preset = self.get_preset_config(preset_name)
            minimum_workers = int(preset.get("minimum_workers", 0))
            queue_scale_up_delay_seconds = int(preset.get("queue_scale_up_delay_seconds", 30))

            queued_jobs = queued_by_preset[preset_name]
            if queued_jobs > 0:
                self.queue_nonempty_since.setdefault(preset_name, now_ts)
                queue_age_seconds = now_ts - self.queue_nonempty_since[preset_name]
            else:
                self.queue_nonempty_since.pop(preset_name, None)
                queue_age_seconds = 0

            runners_needed_for_queue = 0
            if queue_age_seconds >= queue_scale_up_delay_seconds:
                runners_needed_for_queue = max(
                    0, queued_jobs - available_by_preset[preset_name] - pending_runners
                )

            effective_workers = max(online_by_preset[preset_name], in_progress_by_preset[preset_name])
            runners_needed_for_minimum = max(0, minimum_workers - effective_workers - pending_runners)
            runner_deficit = max(runners_needed_for_queue, runners_needed_for_minimum)

            exhausted_suffix = " RESOURCE EXHAUSTED" if resource_exhausted and runner_deficit > 0 else ""
            self.logger.info(
                "preset %s: jobs %s/%s, online: %s, effective: %s, available: %s, wait_runners: %s, "
                "minimum: %s, queue_age: %.0f/%ss, runners_needed_for_queue: %s%s",
                preset_name,
                queued_by_preset[preset_name],
                in_progress_by_preset[preset_name],
                online_by_preset[preset_name],
                effective_workers,
                available_by_preset[preset_name],
                pending_runners,
                minimum_workers,
                queue_age_seconds,
                queue_scale_up_delay_seconds,
                runners_needed_for_queue,
                exhausted_suffix,
            )

            if runner_deficit > 0:
                if resource_exhausted:
                    continue

                try:
                    runner_name = self.start_runner(preset_name)
                except VMQuotaError:
                    self.logger.info("QUOTA_ERROR, update maximum_vm=%s for %s seconds",
                                     vm_count, self.resource_exhausted_pause)
                    self.resource_exhausted.set()
                    break
                else:
                    wait_for_runners.add(runner_name)

        # remove idle github runners one per tick
        self.check_idle_runners(runner_vms, runner_list)

    def check_idle_runners(self, runner_vms, runner_list):
        # FIXME: too complex
        self.logger.info("check for idle and new runners")

        wait_list = {}

        for preset, wait_for_runners in self.wait_for_runners.items():
            wait_for_runners.evict_expired()
            for runner_id in wait_for_runners.items:
                wait_list[runner_id] = preset

        runner_names = {r.name for r in runner_list}
        managed_runner_names = {r.name for r in runner_list if r.has_tag(self.prefix)}
        for runner_name in set(self.idle_since) - managed_runner_names:
            del self.idle_since[runner_name]
        for runner_name in set(self.runner_delete_retry_after) - managed_runner_names:
            del self.runner_delete_retry_after[runner_name]

        now_ts = time.time()
        online_by_preset = defaultdict(int)
        for runner in runner_list:
            if not runner.has_tag(self.prefix):
                continue
            if runner.online and not runner.busy:
                # Runner objects are recreated on every GitHub API request, so idle state
                # belongs to the controller. After a controller restart every idle runner
                # gets a new grace period, which prevents immediate deletion.
                self.idle_since.setdefault(runner.name, now_ts)
            else:
                self.idle_since.pop(runner.name, None)
            if runner.online and runner.preset is not None:
                online_by_preset[runner.preset] += 1

        for runner in runner_list:
            if not runner.has_tag(self.prefix):
                continue

            runner_names.add(runner.name)

            if self.runner_delete_retry_after.get(runner.name, 0) > now_ts:
                continue

            if runner.name in wait_list:
                preset = wait_list[runner.name]
                self.logger.info("runner %s is ready", runner.full_name)
                self.wait_for_runners[preset].remove(runner.name)
            elif runner.online and not runner.busy and runner.preset is not None:
                preset = self.get_preset_config(runner.preset)
                minimum_workers = (
                    int(preset.get("minimum_workers", 0)) if runner.preset in self.cfg.vm_presets else 0
                )
                runner_recycle_after_seconds = int(preset.get("runner_recycle_after_seconds", 86400))
                idle_grace_period_seconds = int(preset.get("idle_grace_period_seconds", 0))
                vm = runner_vms.get(runner.name)
                runner_age = None
                if vm is not None:
                    _, created_at = vm
                    now = datetime.datetime.now(tz=created_at.tzinfo)
                    runner_age = (now - created_at).total_seconds()

                needs_recycle = runner_age is not None and runner_age >= runner_recycle_after_seconds
                idle_duration = now_ts - self.idle_since[runner.name]

                if needs_recycle:
                    reason = f"recycle after {runner_age:.0f} seconds"
                else:
                    if online_by_preset[runner.preset] <= minimum_workers:
                        continue
                    if idle_duration < idle_grace_period_seconds:
                        continue
                    reason = f"idle for {idle_duration:.0f} seconds"

                self.logger.info(
                    "remove GH runner (%s): #%s %s (%s)",
                    reason,
                    runner.id,
                    runner.name,
                    ", ".join(runner.tags),
                )
                if self.delete_runner(runner):
                    self.idle_since.pop(runner.name, None)
                    self.runner_delete_retry_after.pop(runner.name, None)
                    online_by_preset[runner.preset] -= 1
                else:
                    self.runner_delete_retry_after[runner.name] = now_ts + self.runner_delete_retry_seconds
                break
            elif runner.offline:
                self.logger.info(
                    "remove offline GH runner: #%s %s (%s)", runner.id, runner.name, ", ".join(runner.tags)
                )
                if self.delete_runner(runner):
                    self.runner_delete_retry_after.pop(runner.name, None)
                else:
                    self.runner_delete_retry_after[runner.name] = now_ts + self.runner_delete_retry_seconds
                break

        stale_runners = set(runner_vms.keys()) - runner_names

        for runner_name in stale_runners:
            instance_id, created_at = runner_vms[runner_name]
            if datetime.datetime.now() - created_at > self.stale_runner_threshold:
                self.logger.warning("remove stale VM %s (%s), created_at=%s", runner_name, instance_id, created_at)
                self.delete_vm(instance_id)

    def start_runner(self, preset_name: str):
        if preset_name not in self.cfg.vm_presets:
            raise ValueError(f"Unconfigured runner preset: {preset_name!r}")
        preset = self.cfg.vm_presets[preset_name]

        runner_name = f"{self.prefix}-{generate_short_id()}"
        new_runner_token = self.gh.get_new_runner_token()
        # FIXME: auto-provisioned defined twice
        labels = [self.prefix, "auto-provisioned", f"build-preset-{preset_name}"]

        if 'additional_labels' in preset:
            labels.extend(preset['additional_labels'])

        vm_labels = {self.prefix: runner_name}
        user_data = create_userdata(self.gh.html_url, new_runner_token, runner_name, labels, self.cfg.ssh_keys,
                                    self.cfg.agent_mirror_url_prefix, preset_name)

        placement = random.choice(self.cfg.yc_zones)
        zone_id = placement['zone_id']
        subnet_id = placement['subnet_id']

        self.logger.info("start runner %s in %s (%s)", runner_name, zone_id, labels)

        try:
            response = self.yc.start_vm(zone_id, subnet_id, runner_name, preset_name, user_data, vm_labels)
        except grpc.RpcError as rpc_error:
            # noinspection PyUnresolvedReferences
            if rpc_error.code() == grpc.StatusCode.RESOURCE_EXHAUSTED:
                raise VMQuotaError()
            else:
                raise

        self.logger.info("starting, operation_id=%s", response.id)
        return runner_name

    def delete_runner(self, runner):
        self.logger.info("remove runner %s from github", runner.full_name)
        try:
            self.gh.delete_runner(runner.id)
        except requests.RequestException as error:
            response = error.response
            status_code = response.status_code if response is not None else None
            response_body = response.text if response is not None else str(error)

            if status_code == 404:
                self.logger.info("runner %s has been already removed from github", runner.full_name)
            else:
                self.logger.warning(
                    "unable to remove runner %s from github, status=%s, response=%s; retry in %s seconds",
                    runner.full_name,
                    status_code,
                    response_body,
                    self.runner_delete_retry_seconds,
                )
                return False

        self.logger.info("stop runner %s VM %s", runner.full_name, runner.instance_id)
        self.delete_vm(runner.instance_id)
        return True

    def delete_vm(self, instance_id):
        try:
            self.yc.delete_vm(instance_id, self.prefix)
        except grpc.RpcError as rpc_error:
            # noinspection PyUnresolvedReferences
            error_code = rpc_error.code()
            if error_code == grpc.StatusCode.NOT_FOUND:
                self.logger.info("vm %s has been already deleted (%s)", instance_id, rpc_error)
            elif error_code == grpc.StatusCode.RESOURCE_EXHAUSTED:
                self.logger.error("RESOURCE_EXHAUSTED while deleting VMs")

    def loop(self):
        self.logger.info(
            "start main loop, gh_repo=%s, ch_url=%s, folder_id=%s",
            self.gh.repo,
            self.ch.url,
            self.cfg.yc_folder_id,
        )
        sleep_seconds = 15
        while not self.exit_event.is_set():
            try:
                self.tick()
            except Exception:
                self.logger.exception("controller tick failed")
            self.exit_event.wait(sleep_seconds)
