# -*- coding: utf-8 -*-
import pytest

from ydb.tests.functional.nbs.lib.fixtures.base import NbsCase


class TestF2_15TabletRestartWithHostDown(NbsCase):
    """F2.15 — a tablet restarted while one DBG host is down serves IO again
    once the host is back, and an acked write is still there."""

    def _disk_with_stoppable_host(self):
        # Node 1 serves mon and dstool and cannot be stopped.
        disk = self.make_disk()
        self.write_and_verify(disk, 100, 1)
        hosts = [
            h for h in self.dbg_hosts(disk.tablet_id)
            if h.pbuffer_node_id and h.pbuffer_node_id != 1
        ]
        assert hosts, 'no DBG host with a PBuffer off node 1'
        return disk, min(hosts, key=lambda h: h.index)

    @pytest.mark.timeout(150)
    def test_tablet_restart_with_host_down(self):
        disk, host = self._disk_with_stoppable_host()
        generation = self.tablet_generation(disk.tablet_id)
        assert generation is not None

        self.faults.stop_node(host.pbuffer_node_id)
        # Acked while the host is down.
        payloads = self.write_pattern(disk, 0, 1)
        self.faults.tablet_kill(disk.tablet_id)
        self.wait_tablet_restarted(disk.tablet_id, generation)

        self.faults.start_node(host.pbuffer_node_id)
        self.wait_io_ok(disk, timeout_seconds=60)
        self.assert_pattern(disk, payloads)
