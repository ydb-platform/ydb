import unittest

from ydb.apps.dstool.lib import common


class TestPDiskFilter(unittest.TestCase):
    def setUp(self):
        self.config = common.kikimr_bsconfig.TBaseConfig()
        self.pdisk = self.config.PDisk.add(NodeId=1, PDiskId=1, BoxId=1, Type=common.EPDiskType.ROT)
        self.pool = common.kikimr_bsconfig.TDefineStoragePool(BoxId=1, StoragePoolId=1)

    def matches(self):
        return common.pdisk_matches_storage_pool(self.pdisk, self.pool)

    def test_unknown_location_does_not_expand_usage(self):
        branch = self.pool.PDiskFilter.add()
        branch.Property.add(Type=common.EPDiskType.ROT)
        # Field 5 is Location { DataCenter: "dc" } on a newer controller.
        branch.Property.add().MergeFromString(b'\x2a\x04\x52\x02dc')
        self.assertEqual(common.build_pdisk_usage_map(self.config, storage_pool=self.pool), {})
        self.pool.PDiskFilter.add().Property.add(Type=common.EPDiskType.ROT)
        self.assertEqual(common.build_pdisk_usage_map(self.config, storage_pool=self.pool), {(1, 1): 0})

    def test_unknown_metadata_does_not_affect_matching(self):
        branch = self.pool.PDiskFilter.add()
        branch.Property.add(Type=common.EPDiskType.ROT)
        branch.MergeFromString(b'\xa0\x06\x07')
        self.assertTrue(self.matches())

    def test_invalid_branches_do_not_match_or_hide_alternatives(self):
        for variant in ('missing_type', 'duplicate_property', 'unknown_type', 'known_and_unknown', 'empty'):
            with self.subTest(variant=variant):
                del self.pool.PDiskFilter[:]
                invalid = self.pool.PDiskFilter.add()
                if variant == 'missing_type':
                    invalid.Property.add(Kind=self.pdisk.Kind)
                elif variant == 'unknown_type':
                    invalid.Property.add(Type=100)
                    self.pdisk.Type = 100
                elif variant == 'duplicate_property':
                    invalid.Property.add(Type=common.EPDiskType.ROT)
                    invalid.Property.add(Type=common.EPDiskType.ROT)
                elif variant == 'known_and_unknown':
                    invalid.Property.add(Type=common.EPDiskType.ROT).MergeFromString(b'\xa0\x06\x07')
                self.assertFalse(self.matches())
                self.pdisk.Type = common.EPDiskType.ROT
                self.pool.PDiskFilter.add().Property.add(Type=common.EPDiskType.ROT)
                self.assertTrue(self.matches())
