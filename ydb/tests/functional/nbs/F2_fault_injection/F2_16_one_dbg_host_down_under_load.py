# -*- coding: utf-8 -*-
import pytest

from ydb.tests.functional.nbs.lib.fixtures.base import NbsCase


class TestF2_16OneDbgHostDownUnderLoad(NbsCase):
    """F2.16 — one DBG host stops under vhost IO: IO goes on and the tablet is
    not restarted."""

    def _disk_with_stoppable_host(self):
        # Writes are acked by PBuffers. Node 1 serves mon and dstool and
        # cannot be stopped.
        disk = self.make_disk()
        hosts = [
            h for h in self.dbg_hosts(disk.tablet_id)
            if h.pbuffer_node_id and h.pbuffer_node_id != 1
        ]
        assert hosts, 'no DBG host with a PBuffer off node 1'
        return disk, min(hosts, key=lambda h: h.index)

    @pytest.mark.timeout(150)
    def test_one_dbg_host_down_under_load(self):
        disk, host = self._disk_with_stoppable_host()
        payloads = self.write_and_verify(disk, 0, 8)
        generation = self.tablet_generation(disk.tablet_id)
        assert generation is not None

        io = self.start_vhost_io(disk, start_index=8)

        def mismatches():
            return [e for e in io.errors if isinstance(e, str)]

        self.wait_until(
            lambda: mismatches() or io.writes[0] > 20,
            timeout_seconds=15,
            description='vhost read-after-write started',
        )

        self.faults.stop_node(host.pbuffer_node_id)
        # Counted from here: the node is down for these writes.
        written_after_stop = io.writes[0]

        self.wait_until(
            lambda: mismatches() or io.writes[0] >= written_after_stop + 100,
            timeout_seconds=30,
            sleep_seconds=0.05,
            description='vhost IO goes on after the host stop',
        )
        io.stop_and_join()

        assert not mismatches(), mismatches()
        assert self.tablet_generation(disk.tablet_id) == generation, 'the tablet was restarted'

        self.assert_pattern(disk, payloads)
        # Every block acked under load, before and after the stop, is there.
        self.assert_pattern(disk, io.payloads)
        self.write_and_verify(disk, 400, 4)
