# -*- coding: utf-8 -*-
import threading
import time

import pytest

from ydb.tests.functional.nbs.lib.fixtures.base import NbsCase
from ydb.tests.functional.nbs.lib.vhost_user_blk_client import VIRTIO_BLK_S_OK

FIRST = b'version A'
SECOND = b'version B'
BLOCK = 50


class TestF2_20LostWriteRepliesThenRestart(NbsCase):
    """F2.20 - a write loses its replies on a quorum of hosts and is forgotten,
    the block is rewritten, the tablet restarts: the block keeps the last acked
    data, not the data of the write whose replies were lost."""

    def _payload(self, disk, text):
        return text + b' ' * (disk.block_size - len(text))

    def _read_block(self, disk):
        ok, got = self.try_read(disk, BLOCK, timeout=15.0)
        assert ok, 'block {} is not readable: {}'.format(BLOCK, got)
        return bytes(got[:disk.block_size])

    @pytest.mark.timeout(300)
    def test_lost_write_replies_then_restart(self):
        disk = self.make_disk()
        self.write_and_verify(disk, 0, 1)
        pb_nodes = sorted({h.pbuffer_node_id for h in self.dbg_hosts(disk.tablet_id) if h.pbuffer_node_id})
        # Lose replies on a quorum (3 of 5): the write cannot be confirmed, but
        # its data still lands on the hosts.
        victims = pb_nodes[:3]
        assert len(victims) == 3, 'need 3 PBuffer nodes, got {}'.format(pb_nodes)

        result = {}
        first = self._payload(disk, FIRST)

        # Open the client first, so the vhost handshake is out of the window and
        # the write is issued while the replies are being lost.
        with self.open_vhost(disk) as client:
            def write():
                try:
                    result['status'] = client.write(disk.byte_offset(BLOCK), first, timeout=90.0)
                except Exception as e:  # noqa: BLE001
                    result['error'] = repr(e)

            for node_id in victims:
                self.set_chaos_mode(disk.tablet_id, node_id, 'lose_write_replies')
            thread = threading.Thread(target=write, daemon=True)
            thread.start()

            # While the replies are lost the write cannot reach quorum, so it
            # must stay unacked. If it completes here, the fault did not apply.
            time.sleep(5)
            assert not result, 'the write to block {} completed while its replies were lost: {}'.format(BLOCK, result)

            for node_id in victims:
                self.set_chaos_mode(disk.tablet_id, node_id, 'enable')
            thread.join(90)
            assert result.get('status') == VIRTIO_BLK_S_OK, 'the write was not acked: {}'.format(result)

        # The first attempt left unconfirmed copies of FIRST on the PBuffers.
        self.write_blocks(disk, BLOCK, self._payload(disk, SECOND))
        assert self._read_block(disk) == self._payload(disk, SECOND)

        # The second write is flushed to DDisk and erased from the PBuffers.
        time.sleep(10)

        generation = self.tablet_generation(disk.tablet_id)
        self.faults.tablet_kill(disk.tablet_id)
        self.wait_tablet_restarted(disk.tablet_id, generation)
        self.wait_io_ok(disk, timeout_seconds=60)
        time.sleep(5)

        assert self._read_block(disk) == self._payload(disk, SECOND), 'block {} after the tablet restart'.format(BLOCK)
