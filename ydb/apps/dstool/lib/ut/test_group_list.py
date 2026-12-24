from types import SimpleNamespace

from ydb.apps.dstool.lib import common, table
from ydb.apps.dstool.lib import dstool_cmd_group_list as group_list


def test_group_list_keeps_pools_with_unsupported_filters(monkeypatch):
    base_config = common.kikimr_bsconfig.TBaseConfig()
    base_config.Node.add(NodeId=1).HostKey.Fqdn = 'node-1'
    pdisk = base_config.PDisk.add(NodeId=1, PDiskId=1, ExpectedSlotSize=100)
    pdisk.PDiskMetrics.TotalSize = 1800
    pdisk.PDiskMetrics.ExpectedSlotCount = 10
    group = base_config.Group.add(GroupId=0x80000001, BoxId=1, StoragePoolId=1)
    vslot = base_config.VSlot.add(GroupId=group.GroupId, Status='READY')
    vslot.VSlotId.NodeId = 1
    vslot.VSlotId.PDiskId = 1
    vslot.VSlotId.VSlotId = 1
    vslot.VDiskMetrics.AllocatedSize = 24
    vslot.VDiskMetrics.AvailableSize = 76
    group.VSlotId.add().CopyFrom(vslot.VSlotId)
    storage_pool = common.kikimr_bsconfig.TDefineStoragePool(BoxId=1, StoragePoolId=1, Name='pool')
    state = group_list._convert_legacy_storage_state({'BaseConfig': base_config, 'StoragePools': [storage_pool]})
    # A filter written by a newer version is reported as a flag on the pool, not as an error for the whole snapshot.
    state.storage_pools[0].has_unsupported_pdisk_filters = True
    monkeypatch.setattr(common, 'has_explicit_grpc_endpoints', lambda: True)
    monkeypatch.setattr(common, 'fetch_storage_state', lambda **kwargs: state)
    rows = []
    monkeypatch.setattr(table.TableOutput, 'dump', lambda self, result, args: rows.extend(result))
    group_list.do(SimpleNamespace(show_pdisk_status=False, show_vdisk_usage=False, show_vdisk_status=False,
                                  show_group_status=False, show_vdisk_estimated_usage=False, all_columns=False,
                                  virtual_groups_only=False, show_donors=False))
    assert [(row['GroupId'], row['PoolName']) for row in rows] == [(0x80000001, 'pool')]
