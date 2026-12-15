# -*- coding: utf-8 -*-
from ydb.tests.functional.nbs.lib.fixtures.base import NbsCase


class TestF2_16OneDbgHostDownUnderLoad(NbsCase):
    """F2.16 — one DBG host stops under vhost IO: IO goes on and the tablet is
    not restarted."""

    def test_one_dbg_host_down_under_load(self):
        disk = self.make_disk()
        payloads = self.write_and_verify(disk, 0, 8)
        generation = self.tablet_generation(disk.tablet_id)
        assert generation is not None

        io = self.start_vhost_io(disk, start_index=8)
        self.wait_until(
            lambda: io.writes[0] > 20,
            timeout_seconds=15,
            description='vhost read-after-write started',
        )

        host = self.pick_dbg_storage_node(disk.tablet_id)
        written_before = io.writes[0]
        self.faults.stop_node(host.node_id)

        self.wait_until(
            lambda: io.writes[0] >= written_before + 100,
            timeout_seconds=30,
            sleep_seconds=0.05,
            description='vhost IO goes on after the host stop',
        )
        io.stop_and_join()

        mismatches = [e for e in io.errors if isinstance(e, str)]
        assert not mismatches, mismatches
        assert self.tablet_generation(disk.tablet_id) == generation, 'the tablet was restarted'

        self.assert_pattern(disk, payloads)
        self.write_and_verify(disk, 400, 4)
