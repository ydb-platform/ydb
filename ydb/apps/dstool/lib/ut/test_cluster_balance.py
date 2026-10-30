from types import SimpleNamespace

import pytest

from ydb.apps.dstool.lib import dstool_cmd_cluster_balance as balance


@pytest.mark.parametrize('disk_kind, disk_name, matches', [
    (17, 'qlc', True), (17, '', True), (18, 'qlc', False), (18, 'tlc', False),
])
def test_named_pdisk_filter_uses_resolved_kind(disk_kind, disk_name, matches):
    common = balance.common
    pdisk = common.kikimr_bsconfig.TBaseConfig().PDisk.add(BoxId=1, Kind=disk_kind, KindName=disk_name)
    pool = common.kikimr_bsconfig.TDefineStoragePool(BoxId=1)
    props = pool.PDiskFilter.add().Property
    props.add(Type=pdisk.Type)
    props.add(KindName='qlc')
    assert not common.pdisk_matches_storage_pool(pdisk, pool)
    props.add(Kind=17)
    assert common.pdisk_matches_storage_pool(pdisk, pool) is matches


@pytest.fixture
def strategy():
    args = SimpleNamespace(
        group_ids=None, storage_pool=None, pdisk_type=None, only_from_overpopulated_pdisks=False,
        max_donors_per_pdisk=0, max_replicating_pdisks=None,
        prefer_less_occupied_rack=False, with_attention_to_replication=False,
        dry_run=False, quiet=True,
    )
    info = balance.ClusterInfo()
    info.base_config = balance.common.kikimr_bsconfig.TBaseConfig()
    for node in range(1, 4):
        info.base_config.PDisk.add(NodeId=node, PDiskId=1, DriveStatus=balance.common.kikimr_bs3.EDriveStatus.ACTIVE)
        vslot = info.base_config.VSlot.add(GroupId=node, Status='READY')
        vslot.VSlotId.NodeId = node
        vslot.VSlotId.PDiskId = 1
        vslot.VSlotId.VSlotId = 1
    info.pdisk_map = balance.common.build_pdisk_map(info.base_config)
    info.pdisk_usage = {(1, 1): 6, (2, 1): 5, (3, 1): 0}
    info.pdisk_usage_w_donors = dict(info.pdisk_usage)
    info.expected_slot_count_map = {(1, 1): 10, (2, 1): 10, (3, 1): 0}
    info.pdisk_slot_size_in_units_map = {}
    info.group_map = {}
    info.group_id_to_storage_pool_name_map = {}
    info.vdisks_groups_count_map = {}
    groups = balance.GroupsInfo()
    groups.healthy_groups = {1, 2, 3}
    result = balance.VSlotBalancingStrategy(args, info, groups)
    result.calculate_extra_info()
    return result


def response_to(node, index=0):
    response = balance.common.kikimr_bsconfig.TConfigResponse(Success=True)
    for _ in range(index + 1):
        status = response.Status.add(Success=True)
    item = status.ReassignedItem.add()
    item.From.NodeId, item.From.PDiskId = 1, 1
    item.To.NodeId, item.To.PDiskId = node, 1
    return response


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

    strategy.args.pdisk_type = pdisk_type
    strategy.args.max_replicating_pdisks = limit
    by_type = balance.VSlotBalancingStrategy(strategy.args, info, strategy.groups_info)
    assert bool(by_type.check_waiting_conditions()) == expect_wait


@pytest.fixture
def inferred_settings_strategy(strategy, monkeypatch):
    base_config = balance.common.kikimr_bsconfig.TBaseConfig()
    base_config.PDisk.add(NodeId=1, PDiskId=1, ExpectedSlotCount=8)
    base_config.PDisk.add(NodeId=3, PDiskId=1, ExpectedSlotCount=4)
    for i, group_size_in_units in enumerate((8, 1)):
        group = base_config.Group.add(GroupId=0x80000001 + i, GroupSizeInUnits=group_size_in_units)
        vslot = base_config.VSlot.add(GroupId=group.GroupId, Status='READY', Ready=True)
        vslot.VSlotId.NodeId = 1
        vslot.VSlotId.PDiskId = 1
        vslot.VSlotId.VSlotId = i + 1
        group.VSlotId.add().CopyFrom(vslot.VSlotId)
    monkeypatch.setattr(balance.common, 'fetch_base_config', lambda: base_config)
    monkeypatch.setattr(balance.common, 'fetch_storage_pools', lambda: [])
    return strategy


@pytest.mark.parametrize('expected_slot_count, metrics_expected_slot_count, overpopulated', [(8, 16, False), (16, 8, True)])
def test_source_metrics_expected_slot_count_precedence(
    inferred_settings_strategy, expected_slot_count, metrics_expected_slot_count, overpopulated,
):
    strategy = inferred_settings_strategy
    source = balance.common.fetch_base_config().PDisk[0]
    source.ExpectedSlotCount = expected_slot_count
    source.PDiskMetrics.ExpectedSlotCount = metrics_expected_slot_count
    strategy.cluster_info = balance.ClusterInfo.collect_cluster_info()
    strategy.calculate_extra_info()
    assert strategy.cluster_info.pdisk_usage[1, 1] == 9
    assert strategy.cluster_info.expected_slot_count_map[1, 1] == metrics_expected_slot_count
    assert ((1, 1) in strategy.overpopulated_pdisks) == overpopulated


def test_destination_metrics_expected_slot_count_precedence(inferred_settings_strategy, monkeypatch):
    strategy = inferred_settings_strategy
    destination = balance.common.fetch_base_config().PDisk[1]
    destination.PDiskMetrics.ExpectedSlotCount = 10
    strategy.cluster_info = balance.ClusterInfo.collect_cluster_info()
    strategy.calculate_extra_info()
    assert strategy.cluster_info.expected_slot_count_map[3, 1] == 10
    vslot = strategy.cluster_info.base_config.VSlot[0]
    assert strategy.cluster_info.get_vslot_weight_on_pdisk(vslot.GroupId, (3, 1)) == 8
    requests = []

    def invoke(request):
        requests.append(request.Rollback)
        return response_to(3)

    monkeypatch.setattr(balance.common, 'invoke_bsc_request', invoke)
    assert strategy.reassign_vslot(vslot, False)
    assert requests == [True, False]


@pytest.mark.parametrize('expected_slot_count, donors, accepted', [(0, 0, True), (1, 0, True), (1, 1, False)])
@pytest.mark.parametrize('overpopulated', [False, True])
def test_destination_capacity(strategy, monkeypatch, expected_slot_count, donors, accepted, overpopulated):
    info = strategy.cluster_info
    # No metrics or ExpectedSlotCount means the inferred expected_slot_count is zero.
    destination = info.pdisk_map[3, 1]
    if expected_slot_count:
        destination.ExpectedSlotCount = expected_slot_count
    info.expected_slot_count_map[3, 1] = balance.common.get_pdisk_inferred_settings(destination)[0]
    info.pdisk_usage_w_donors[3, 1] = donors
    if overpopulated:
        info.expected_slot_count_map[1, 1] = 5
    strategy.calculate_extra_info()
    requests = []

    def invoke(request):
        requests.append(request.Rollback)
        return response_to(3)

    monkeypatch.setattr(balance.common, 'invoke_bsc_request', invoke)
    assert strategy.reassign_vslot(info.base_config.VSlot[0], False) == accepted
    assert requests == ([True, False] if accepted else [True])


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


@pytest.mark.parametrize('strategy_type', [balance.VSlotBalancingStrategy, balance.SpaceRatioBalancingStrategy])
@pytest.mark.parametrize('only_overpopulated', [False, True])
def test_unmovable_overpopulated_sources(strategy, monkeypatch, strategy_type, only_overpopulated):
    info = strategy.cluster_info
    info.expected_slot_count_map[1, 1] = 5
    # Give the regular candidate a size mismatch to check that source priority wins.
    info.pdisk_slot_size_in_units_map[2, 1] = 2
    for pdisk in info.base_config.PDisk:
        pdisk.PDiskMetrics.TotalSize = 100
        pdisk.PDiskMetrics.AvailableSize = 50
    strategy.args.only_from_overpopulated_pdisks = only_overpopulated
    strategy = strategy_type(strategy.args, info, strategy.groups_info)
    attempts = []

    def reassign(vslot, blocking):
        attempts.append((vslot.GroupId, blocking))
        return vslot.GroupId == 2

    monkeypatch.setattr(strategy, 'reassign_vslot', reassign)
    result = balance.balance_iteration(strategy.args, strategy, 1)
    assert attempts[:2] == [(1, False), (1, True)]
    if only_overpopulated:
        assert result is True
        assert len(attempts) == 2
    else:
        assert result is None
        assert attempts[2:] == [(2, False)]


@pytest.mark.parametrize('only_overpopulated', [False, True])
def test_cluster_with_unknown_capacity(strategy, monkeypatch, only_overpopulated):
    info = strategy.cluster_info
    info.expected_slot_count_map = {
        pdisk_id: balance.common.get_pdisk_inferred_settings(pdisk)[0]
        for pdisk_id, pdisk in info.pdisk_map.items()
    }
    assert set(info.expected_slot_count_map.values()) == {0}
    strategy.args.only_from_overpopulated_pdisks = only_overpopulated
    requests = []

    def invoke(request):
        requests.append(request.Rollback)
        return response_to(3)

    monkeypatch.setattr(balance.common, 'invoke_bsc_request', invoke)
    result = balance.balance_iteration(strategy.args, strategy, 1)
    assert not strategy.overpopulated_pdisks
    if only_overpopulated:
        assert result is True
        assert requests == []
    else:
        assert result is None
        assert requests == [True, False]


@pytest.mark.parametrize('unknown_capacity', [False, True])
@pytest.mark.parametrize('dry_run', [False, True])
@pytest.mark.parametrize('failed_command_index', [None, 0, 1, 2, 3, 4])
def test_blocking_reassignment(strategy, monkeypatch, dry_run, failed_command_index, unknown_capacity):
    strategy.args.dry_run = dry_run
    info = strategy.cluster_info
    if unknown_capacity:
        info.expected_slot_count_map = {
            pdisk_id: balance.common.get_pdisk_inferred_settings(pdisk)[0]
            for pdisk_id, pdisk in info.pdisk_map.items()
        }
    else:
        info.expected_slot_count_map[3, 1] = 10
    strategy.calculate_extra_info()
    requests = []

    def invoke(request):
        copy = balance.common.kikimr_bsconfig.TConfigRequest()
        copy.CopyFrom(request)
        requests.append(copy)
        if len(requests) == 1:
            return response_to(2)  # Does not improve balance; force blocking.
        commands = request.Command
        assert len(commands) == 5
        for i, node in enumerate((1, 2)):
            inactive = commands[i].UpdateDriveStatus
            restored = commands[3 + i].UpdateDriveStatus
            assert (inactive.HostKey.NodeId, inactive.PDiskId) == (node, 1)
            assert inactive.Status == balance.common.kikimr_bs3.EDriveStatus.INACTIVE
            assert (restored.HostKey.NodeId, restored.PDiskId) == (node, 1)
            assert restored.Status == balance.common.kikimr_bs3.EDriveStatus.ACTIVE
        assert commands[2].ReassignGroupDisk.GroupId == 1
        response = response_to(3, index=2)
        response.Status.add(Success=True)
        response.Status.add(Success=True)
        if failed_command_index is not None:
            # BSC stops processing commands at the first failure.
            del response.Status[failed_command_index + 1:]
            response.Status[failed_command_index].Success = False
            response.Status[failed_command_index].ClearField('ReassignedItem')
            response.Success = False
            response.ErrorDescription = 'Simulated command failure'
        return response

    monkeypatch.setattr(balance.common, 'invoke_bsc_request', invoke)
    assert strategy.reassign_vslot(strategy.cluster_info.base_config.VSlot[0], True) == (failed_command_index is None)
    assert [r.Rollback for r in requests] == ([True, True, dry_run] if failed_command_index is None else [True, True])
    if failed_command_index is None:
        assert requests[1].Command == requests[2].Command


@pytest.mark.parametrize('expected_slot_size', [0, 100])
@pytest.mark.parametrize('slot_size_in_units, expected_usage', [(0, 4), (1, 4), (2, 2), (3, 2)])
def test_fixed_quota_preserves_weighted_slot_usage(
        inferred_settings_strategy, expected_slot_size, slot_size_in_units, expected_usage):
    base_config = balance.common.fetch_base_config()
    disk = base_config.PDisk[0]
    for group in base_config.Group:
        group.GroupSizeInUnits = 2
    disk.ExpectedSlotSize = expected_slot_size
    disk.PDiskConfig.SlotSizeInUnits = slot_size_in_units
    assert balance.common.build_pdisk_usage_map(base_config)[1, 1] == expected_usage


@pytest.mark.parametrize('source_slot_size', [0, 100])
@pytest.mark.parametrize('destination_slot_size', [0, 100])
@pytest.mark.parametrize('destination_units, accepted', [(0, False), (1, False), (2, True)])
def test_multi_unit_group_reassignment_to_last_slot(
        inferred_settings_strategy, monkeypatch, source_slot_size, destination_slot_size, destination_units, accepted):
    strategy = inferred_settings_strategy
    base_config = balance.common.fetch_base_config()
    for group in base_config.Group:
        group.GroupSizeInUnits = 2
    base_config.PDisk[0].ExpectedSlotSize = source_slot_size
    destination = base_config.PDisk[1]
    destination.ExpectedSlotSize = destination_slot_size
    destination.ExpectedSlotCount = 1
    destination.PDiskConfig.SlotSizeInUnits = destination_units
    strategy.cluster_info = balance.ClusterInfo.collect_cluster_info()
    strategy.calculate_extra_info()
    requests = []

    def invoke(request):
        requests.append(request.Rollback)
        return response_to(3)

    monkeypatch.setattr(balance.common, 'invoke_bsc_request', invoke)
    assert strategy.reassign_vslot(base_config.VSlot[0], False) == accepted
    assert requests == ([True, False] if accepted else [True])


@pytest.mark.parametrize('slot_size', [0, 100])
@pytest.mark.parametrize('donor_slot_size', [0, 100])
@pytest.mark.parametrize('count_donors', [False, True])
def test_donor_weight_uses_its_pdisk_capacity_model(
        inferred_settings_strategy, slot_size, donor_slot_size, count_donors):
    base_config = balance.common.fetch_base_config()
    for group in base_config.Group:
        group.GroupSizeInUnits = 5
    disk, donor_disk = base_config.PDisk
    disk.ExpectedSlotSize = slot_size
    disk.PDiskConfig.SlotSizeInUnits = 2
    donor_disk.ExpectedSlotSize = donor_slot_size
    donor_disk.PDiskConfig.SlotSizeInUnits = 4
    donor_disk.NumStaticSlots = 1
    donor = base_config.VSlot[0].Donors.add()
    donor.VSlotId.NodeId = donor_disk.NodeId
    donor.VSlotId.PDiskId = donor_disk.PDiskId
    donor.VSlotId.VSlotId = 1

    usage = balance.common.build_pdisk_usage_map(base_config, count_donors=count_donors)
    assert usage[1, 1] == 6
    assert usage[3, 1] == 1 + (2 if count_donors else 0)


@pytest.mark.parametrize(
    'usage, limit, weight, expected_node',
    [
        (10, 10, 1, 3),
        (11, 10, 1, 3),
        (9, 10, 1, 2),
        (9, 10, 2, 3),
        (8, 10, 2, 2),
        (10, 0, 1, 2),
    ],
)
def test_group_slots_skips_targets_without_capacity(strategy, monkeypatch, usage, limit, weight, expected_node):
    strategy.args.allow_same_node = False
    info = strategy.cluster_info
    info.pdisk_usage[2, 1] = 0
    info.pdisk_usage_w_donors[2, 1] = usage
    info.expected_slot_count_map[2, 1] = limit
    info.group_map[1] = SimpleNamespace(GroupSizeInUnits=weight)
    group_strategy = balance.GroupVSlotsBalancingStrategy(strategy.args, info, strategy.groups_info)
    group_strategy.pdisk_groups_usage = {(1, 1): 4, (2, 1): 0, (3, 1): 1}
    group_strategy.ideal_distribution = 2
    group_strategy.max_vdisks_per_pdisk = 4
    group_strategy.group_pdisks = {1: {(1, 1)}}
    group_strategy.group_nodes = {1: {1}}
    requests = []

    def invoke(request):
        requests.append(request)
        return response_to(expected_node)

    monkeypatch.setattr(balance.common, 'invoke_bsc_request', invoke)
    assert group_strategy.reassign_vslot(info.base_config.VSlot[0], False)
    assert len(requests) == 1
    assert requests[0].Command[0].ReassignGroupDisk.TargetPDiskId.NodeId == expected_node
