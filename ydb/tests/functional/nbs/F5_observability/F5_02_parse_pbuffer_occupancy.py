# -*- coding: utf-8 -*-
from ydb.tests.functional.nbs.lib.fixtures.base import NbsCase


class TestF5_02ParsePbufferOccupancy(NbsCase):
    """F5.2 — parse PBuffer occupancy / tablet LSN presence."""

    def test_parse_pbuffer_occupancy(self):
        disk = self.make_disk()
        self.write_blocks(disk, 0, self.generate_random_data(4096))

        listing = self.fetch_partition_dbg_page(disk.tablet_id)
        indexes = self.parse_dbg_indexes(listing)
        pb_ids = self.collect_pbuffer_service_ids(disk.tablet_id, indexes[: min(3, len(indexes))])
        assert pb_ids, 'expected PBuffer service ids on DBG pages'

        tablets = self.fetch_pbuffer_tablets(pb_ids, disk.tablet_id)
        assert any(row['tabletId'] == str(disk.tablet_id) and int(row['lsnsCount']) > 0 for row in tablets), (
            f'expected tablet {disk.tablet_id} LSNs on PBuffers; tablets={tablets}'
        )
