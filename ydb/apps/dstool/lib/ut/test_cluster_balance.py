from argparse import ArgumentParser
from types import SimpleNamespace

import pytest

from ydb.apps.dstool.lib import dstool_cmd_cluster_balance as balance


@pytest.fixture
def strategy():
    args = SimpleNamespace(
        group_ids=None, pdisk_type=None, only_from_overpopulated_pdisks=False, max_donors_per_pdisk=0,
    )
    info = balance.ClusterInfo()
    info.base_config = balance.common.kikimr_bsconfig.TBaseConfig()
    for node in range(1, 4):
        info.base_config.PDisk.add(NodeId=node, PDiskId=1)
        vslot = info.base_config.VSlot.add(GroupId=node, Status='READY')
        vslot.VSlotId.NodeId = node
        vslot.VSlotId.PDiskId = 1
        vslot.VSlotId.VSlotId = 1
    info.pdisk_map = balance.common.build_pdisk_map(info.base_config)
    info.pdisk_usage = {(1, 1): 6, (2, 1): 5, (3, 1): 0}
    info.vdisks_groups_count_map = {}
    groups = balance.GroupsInfo()
    groups.healthy_groups = {1, 2, 3}
    return balance.VSlotBalancingStrategy(args, info, groups)


@pytest.mark.parametrize('pdisk_type, expected_groups, expected_histo', [
    (None, {101, 202, 303}, {6: 1, 5: 1, 2: 1}),
    ('ROT', {101}, {6: 1}),
    ('SSD', {202}, {5: 1}),
    ('NVME', {303}, {2: 1}),
])
def test_pdisk_type_selection(strategy, pdisk_type, expected_groups, expected_histo):
    info = strategy.cluster_info
    vslots = balance.common.build_vslot_map(info.base_config)
    for node, media_type, group_id, used_slots in (
        (1, 'ROT', 101, 6),
        (2, 'SSD', 202, 5),
        (3, 'NVME', 303, 2),
    ):
        info.pdisk_map[node, 1].Type = balance.common.EPDiskType.Value(media_type)
        vslots[node, 1, 1].GroupId = group_id
        info.pdisk_usage[node, 1] = used_slots
    strategy.groups_info.healthy_groups = {101, 202, 303}

    by_type_args = SimpleNamespace(**vars(strategy.args))
    by_type_args.pdisk_type = pdisk_type
    by_type = balance.VSlotBalancingStrategy(by_type_args, info, strategy.groups_info)
    by_type.calculate_extra_info()
    candidates, _ = by_type.list_candidate_vslots()
    assert {vslot.GroupId for vslot in candidates} == expected_groups
    assert by_type.histo == expected_histo

    by_group_ids_args = SimpleNamespace(**vars(strategy.args))
    by_group_ids_args.group_ids = expected_groups
    by_group_ids = balance.VSlotBalancingStrategy(by_group_ids_args, info, strategy.groups_info)
    assert by_group_ids.list_candidate_vslots()[0] == candidates


@pytest.mark.parametrize('pdisk_type, limit, expect_wait', [
    (None, 2, True),
    ('NVME', 2, False),
    ('NVME', 1, True),
])
def test_replication_limit_respects_pdisk_type(strategy, pdisk_type, limit, expect_wait):
    info = strategy.cluster_info
    for pdisk, vslot, media_type in zip(info.base_config.PDisk, info.base_config.VSlot, ('NVME', 'NVME', 'SSD')):
        pdisk.Type = balance.common.EPDiskType.Value(media_type)
        vslot.Status = 'REPLICATING'

    parser = ArgumentParser()
    balance.add_options(parser)
    parser.set_defaults(quiet=True)
    options = ['--max-replicating-pdisks', str(limit)]
    if pdisk_type is not None:
        options.extend(['--pdisk-type', pdisk_type])
    args = parser.parse_args(options)
    by_type = balance.VSlotBalancingStrategy(args, info, strategy.groups_info)
    assert bool(by_type.check_waiting_conditions()) == expect_wait


def test_space_ratio_accounts_for_donor_allocated_size(strategy):
    info = strategy.cluster_info
    source, other, _ = info.base_config.PDisk
    source.PDiskMetrics.TotalSize = 100
    source.PDiskMetrics.AvailableSize = 10
    other.PDiskMetrics.TotalSize = 200
    other.PDiskMetrics.AvailableSize = 70

    source_vslot, other_vslot, acceptor = info.base_config.VSlot
    for slot_id, allocated_size in ((2, 10), (3, 20)):
        donor = acceptor.Donors.add()
        donor.VSlotId.CopyFrom(source_vslot.VSlotId)
        donor.VSlotId.VSlotId = slot_id
        donor.VDiskMetrics.AllocatedSize = allocated_size

    by_space = balance.SpaceRatioBalancingStrategy(strategy.args, info, strategy.groups_info)
    assert by_space.order_candidate_vslots([source_vslot, other_vslot]) == [[other_vslot], [source_vslot]]
