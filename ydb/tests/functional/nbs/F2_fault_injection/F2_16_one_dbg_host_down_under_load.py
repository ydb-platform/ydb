# -*- coding: utf-8 -*-
import pytest

from ydb.tests.functional.nbs.lib.fixtures.base import NbsCase


class TestF2_16OneDbgHostDownUnderLoad(NbsCase):
    """F2.16 — one DBG host stops under vhost IO: IO goes on and the tablet is
    not restarted."""

    def _disk_with_stoppable_host(self):
        # Writes are acked by PBuffers, so the test stops a PBuffer node.
        # Node 1 serves mon and dstool, so it cannot be stopped.
        disk = self.make_disk()
        stoppable = [
            h for h in self.dbg_hosts(disk.tablet_id)
            if h.pbuffer_node_id and h.pbuffer_node_id != 1
        ]
        assert stoppable, 'every PBuffer of the disk is on node 1: there is no node to stop'
        return disk, min(stoppable, key=lambda h: h.index)

    @pytest.mark.timeout(150)
    def test_one_dbg_host_down_under_load(self):
        disk, host = self._disk_with_stoppable_host()
        payloads = self.write_and_verify(disk, 0, 8)
        generation = self.tablet_generation(disk.tablet_id)
        assert generation is not None

        io = self.start_vhost_io(disk, start_index=8)
        self.wait_until(
            lambda: io.mismatches or io.writes[0] > 20,
            timeout_seconds=15,
            description='vhost read-after-write started',
        )

        self.faults.stop_node(host.pbuffer_node_id)
        # The node is down. Wait for 100 more verified writes.
        writes_at_stop = io.writes[0]
        self.wait_until(
            lambda: io.mismatches or io.writes[0] >= writes_at_stop + 100,
            timeout_seconds=30,
            sleep_seconds=0.05,
            description='vhost IO goes on after the host stop',
        )
        io.stop_and_join()

        assert not io.mismatches, io.mismatches
        assert self.tablet_generation(disk.tablet_id) == generation, 'the tablet was restarted'

        self.assert_pattern(disk, payloads)
        # Every block acked under load, before and after the stop, is there.
        self.assert_pattern(disk, io.acked)
        self.write_and_verify(disk, 400, 4)
