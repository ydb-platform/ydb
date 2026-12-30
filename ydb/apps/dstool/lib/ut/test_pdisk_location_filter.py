import unittest

from ydb.apps.dstool.lib import common


class TestPDiskLocationFilter(unittest.TestCase):
    def setUp(self):
        self.config = common.kikimr_bsconfig.TBaseConfig()
        self.pdisk = self.config.PDisk.add(NodeId=1, PDiskId=1, BoxId=1, Type=common.EPDiskType.ROT)
        self.location = self.config.Node.add(NodeId=1).Location
        self.pool = common.kikimr_bsconfig.TDefineStoragePool(BoxId=1, StoragePoolId=1)
        self.filter = self.pool.PDiskFilter.add()
        self.filter.Property.add(Type=common.EPDiskType.ROT)
        self.required = self.filter.Property.add().Location
        self.required.SetInParent()

    def matches(self):
        return common.pdisk_matches_storage_pool(self.pdisk, self.pool, self.location)

    def test_supplied_fields_and_presence(self):
        self.assertTrue(self.matches())
        for name in ('DataCenter', 'Module', 'Rack', 'Unit', 'BridgePileName'):
            for value in ('value', ''):
                with self.subTest(field=name, value=value):
                    self.required.Clear()
                    self.location.Clear()
                    setattr(self.required, name, value)
                    self.assertFalse(self.matches())
                    setattr(self.location, name, value)
                    self.assertTrue(self.matches())
                    setattr(self.location, name, 'different')
                    self.assertFalse(self.matches())

    def test_conjunction_and_alternative_filters(self):
        self.required.DataCenter = 'dc1'
        self.required.Rack = 'rack1'
        self.location.DataCenter = 'dc1'
        self.location.Rack = 'rack2'
        self.assertFalse(self.matches())
        self.pool.PDiskFilter.add().CopyFrom(self.filter)
        self.pool.PDiskFilter[1].Property[1].Location.Rack = 'rack2'
        self.assertTrue(self.matches())
        self.pdisk.Type = common.EPDiskType.SSD
        self.assertFalse(self.matches())
        self.pdisk.Type = common.EPDiskType.ROT
        self.pdisk.BoxId = 2
        self.assertFalse(self.matches())

    def test_all_additional_lists_must_match(self):
        locations = self.pool.AdditionalPDiskFilters.add()
        for dc in ('dc1', 'dc2'):
            locations.Filters.add().Property.add().Location.DataCenter = dc
        properties = self.pool.AdditionalPDiskFilters.add(Purpose=42)  # A second purpose from a newer controller.
        properties.Filters.add().Property.add(Kind=7)
        properties.Filters.add().Property.add().Location.Rack = 'rack1'
        self.assertFalse(common.pdisk_matches_storage_pool(self.pdisk, self.pool))
        self.location.Rack = 'rack1'
        self.assertFalse(self.matches())
        for dc in ('dc1', 'dc2'):
            self.location.DataCenter = dc
            self.assertTrue(self.matches())
        self.location.Rack = 'other'
        self.assertFalse(self.matches())
        self.pdisk.Kind = 7
        self.assertTrue(self.matches())
        self.location.DataCenter = 'dc3'
        self.assertFalse(self.matches())
        self.pool.ClearField('AdditionalPDiskFilters')
        self.assertTrue(self.matches())
        self.pool.AdditionalPDiskFilters.add()
        self.assertFalse(self.matches())

    def test_usage_excludes_disks_outside_location(self):
        self.location.DataCenter = 'dc1'
        self.required.DataCenter = 'dc1'
        self.pdisk.NumStaticSlots = 2
        self.config.Node.add(NodeId=2).Location.DataCenter = 'dc2'
        self.config.PDisk.add(NodeId=2, PDiskId=1, BoxId=1, Type=common.EPDiskType.ROT)
        self.assertEqual(common.build_pdisk_usage_map(self.config, storage_pool=self.pool), {(1, 1): 2})
        self.assertEqual(set(common.build_pdisk_usage_map(self.config)), {(1, 1), (2, 1)})
        self.required.DataCenter = 'missing'
        self.assertEqual(common.build_pdisk_usage_map(self.config, storage_pool=self.pool), {})

    def test_unknown_constraints_do_not_match_or_hide_alternatives(self):
        for variant in ('unknown_only', 'known_and_unknown', 'nested'):
            with self.subTest(variant=variant):
                self.setUp()
                if variant == 'unknown_only':
                    target = self.filter.Property.add()
                elif variant == 'known_and_unknown':
                    target = self.filter.Property[0]
                else:
                    target = self.required
                target.MergeFromString(b'\xa0\x06\x07')  # Future field 100 = 7.
                self.assertFalse(self.matches())
                self.pool.PDiskFilter.add().Property.add(Type=common.EPDiskType.ROT)
                self.assertTrue(self.matches())

    def test_unknown_additional_filter_requires_a_known_alternative(self):
        filters = self.pool.AdditionalPDiskFilters.add().Filters
        filters.add().Property.add().MergeFromString(b'\xa0\x06\x07')
        self.assertFalse(self.matches())
        filters.add().Property.add(Kind=self.pdisk.Kind)
        self.assertTrue(self.matches())

    def test_invalid_branches_do_not_match_or_hide_alternatives(self):
        for variant in ('missing_type', 'duplicate_property', 'legacy_location', 'unknown_type'):
            with self.subTest(variant=variant):
                self.setUp()
                del self.pool.PDiskFilter[:]
                invalid = self.pool.PDiskFilter.add()
                if variant == 'missing_type':
                    invalid.Property.add(Kind=self.pdisk.Kind)
                elif variant == 'unknown_type':
                    invalid.Property.add(Type=100)  # A newer version's device type, reported for the disk as well.
                    self.pdisk.Type = 100
                elif variant == 'duplicate_property':
                    invalid.Property.add(Type=common.EPDiskType.ROT)
                    invalid.Property.add(Type=common.EPDiskType.ROT)
                else:
                    invalid.Property.add(Type=common.EPDiskType.ROT)
                    invalid.Property.add().Location.DataCenterNum = 1
                    self.location.DataCenterNum = 1
                self.assertFalse(self.matches())  # The controller keeps this branch inactive.
                if variant == 'unknown_type':
                    self.pdisk.Type = common.EPDiskType.ROT  # A valid sibling can only match a known type.
                self.pool.PDiskFilter.add().Property.add(Type=common.EPDiskType.ROT)
                self.assertTrue(self.matches())
