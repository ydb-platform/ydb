# -*- coding: utf-8 -*-
import threading
import time

import pytest

from ydb.tests.functional.nbs.lib.fixtures.base import NbsCase

FIRST = b'version A'
SECOND = b'version B'


class TestF2_20LostWriteRepliesThenRestart(NbsCase):
    """F2.20 — the replies to a write are lost, the write is retried and then
    overwritten, the tablet restarts: every block keeps its last acked data."""

    def _payload(self, disk, text):
        return text + b' ' * (disk.block_size - len(text))

    def _read(self, disk, index):
        ok, got = self.try_read(disk, index, timeout=15.0)
        assert ok, 'block {} is not readable: {}'.format(index, got)
        return bytes(got[:len(SECOND)])

    def _write_with_lost_replies(self, disk, index, pbuffer_nodes):
        # The first attempt reaches the PBuffers and gets no reply. The write
        # is retried once the replies are back and is acked.
        result = {}

        def write():
            result['write'] = self.try_write(disk, index, self._payload(disk, FIRST), timeout=60.0)

        for node_id in pbuffer_nodes:
            self.set_chaos_mode(disk.tablet_id, node_id, 'lose_write_replies')
        thread = threading.Thread(target=write, daemon=True)
        thread.start()
        time.sleep(0.05)
        for node_id in pbuffer_nodes:
            self.set_chaos_mode(disk.tablet_id, node_id, 'enable')
        thread.join(70)
        assert result.get('write') and result['write'][0], 'the write to block {} was not acked'.format(index)

    @pytest.mark.timeout(300)
    def test_lost_write_replies_then_restart(self):
        disk = self.make_disk()
        self.write_and_verify(disk, 0, 1)
        pbuffer_nodes = sorted({h.pbuffer_node_id for h in self.dbg_hosts(disk.tablet_id) if h.pbuffer_node_id})
        blocks = [50, 51, 52]

        for index in blocks:
            self._write_with_lost_replies(disk, index, pbuffer_nodes)
            time.sleep(1)

        for index in blocks:
            self.write_blocks(disk, index, self._payload(disk, SECOND))
        for index in blocks:
            assert self._read(disk, index) == SECOND

        # The second writes are flushed to DDisk and erased from the PBuffers.
        time.sleep(10)

        generation = self.tablet_generation(disk.tablet_id)
        self.faults.tablet_kill(disk.tablet_id)
        self.wait_tablet_restarted(disk.tablet_id, generation)
        self.wait_io_ok(disk, timeout_seconds=60)
        time.sleep(5)

        for index in blocks:
            assert self._read(disk, index) == SECOND, 'block {} after the tablet restart'.format(index)
