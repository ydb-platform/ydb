from types import SimpleNamespace
from unittest.mock import Mock

from ydb.apps.dstool.lib import dstool_cmd_group_show_blob_info as blob_info


def test_getblob_uses_each_vslot_node(monkeypatch):
    fetch = Mock(return_value=b'{"logoblobs": []}')
    monkeypatch.setattr(blob_info.common, 'fetch', fetch)

    for node_id in (4, 19):
        vslot_id = SimpleNamespace(NodeId=node_id, PDiskId=2, VSlotId=3)
        blob_info.process_vslot(SimpleNamespace(VSlotId=vslot_id), {}, 'test-blob')

    assert [(call.args[0], call.args[1]['node_id']) for call in fetch.call_args_list] == [
        ('node/4/vdisk/json/getblob', 4),
        ('node/19/vdisk/json/getblob', 19),
    ]
