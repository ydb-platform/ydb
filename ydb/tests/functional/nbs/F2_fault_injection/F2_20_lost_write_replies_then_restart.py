# -*- coding: utf-8 -*-
import threading
import time

import pytest

from ydb.tests.functional.nbs.lib.fixtures.base import NbsCase

FIRST = b'version A'
SECOND = b'version B'


class TestF2_20LostWriteRepliesThenRestart(NbsCase):
    """F2.20 - a write loses its replies on a quorum of hosts and is forgotten,
    the block is rewritten, the tablet restarts: the block keeps the last acked
    data, not the data of the write whose replies were lost."""

    def _payload(self, disk, text):
        return text + b' ' * (disk.block_size - len(text))

    def _read(self, disk, index):
        ok, got = self.try_read(disk, index, timeout=15.0)
        assert ok, 'block {} is not readable: {}'.format(index, got)
        return bytes(got[:len(SECOND)])

    @pytest.mark.timeout(300)
    def test_lost_write_replies_then_restart(self):
        disk = self.make_disk()
        self.write_and_verify(disk, 0, 1)
        pb_nodes = sorted({h.pbuffer_node_id for h in self.dbg_hosts(disk.tablet_id) if h.pbuffer_node_id})
        # Lose replies on a quorum (3 of 5): the write cannot be confirmed, but
        # its data still lands on the hosts.
        victims = pb_nodes[:3]
        assert len(victims) == 3, 'need 3 PBuffer nodes, got {}'.format(pb_nodes)
        block = 50

        # The first attempt reaches the PBuffers and gets no reply. The write is
        # retried once the replies are back and is acked.
        result = {}

        def write():
            result['write'] = self.try_write(disk, block, self._payload(disk, FIRST), timeout=60.0)

        for node_id in victims:
            self.set_chaos_mode(disk.tablet_id, node_id, 'lose_write_replies')
        thread = threading.Thread(target=write, daemon=True)
        thread.start()
        time.sleep(0.05)
        for node_id in victims:
            self.set_chaos_mode(disk.tablet_id, node_id, 'enable')
        thread.join(70)
        assert result.get('write') and result['write'][0], 'the write to block {} was not acked'.format(block)

        time.sleep(1)
        self.write_blocks(disk, block, self._payload(disk, SECOND))
        assert self._read(disk, block) == SECOND

        # The second write is flushed to DDisk and erased from the PBuffers.
        time.sleep(10)

        generation = self.tablet_generation(disk.tablet_id)
        self.faults.tablet_kill(disk.tablet_id)
        self.wait_tablet_restarted(disk.tablet_id, generation)
        self.wait_io_ok(disk, timeout_seconds=60)
        time.sleep(5)

        assert self._read(disk, block) == SECOND, 'block {} after the tablet restart'.format(block)
