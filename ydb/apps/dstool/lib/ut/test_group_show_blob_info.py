from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from ydb.apps.dstool.lib import dstool_cmd_group_show_blob_info as blob_info


def test_getblob_uses_each_vslot_node(monkeypatch):
    fetch = Mock(return_value=b'{"logoblobs": []}')
    monkeypatch.setattr(blob_info.common, 'fetch', fetch)

    for node_id in (4, 19):
        vslot_id = SimpleNamespace(NodeId=node_id, PDiskId=2, VSlotId=3)
        blob_info.process_vslot(SimpleNamespace(VSlotId=vslot_id), {}, '[1:2:3:4:5:6:0]')

    assert [(call.args[0], call.args[1]['node_id']) for call in fetch.call_args_list] == [
        ('node/4/vdisk/json/getblob', 4),
        ('node/19/vdisk/json/getblob', 19),
    ]


@pytest.mark.parametrize('invalid_id', ('', ' ', 'garbage', '[1:2:3:4:5:6:]', '[1:2:3:4:5:6:16]'))
def test_invalid_blob_id_fails_before_fetch(monkeypatch, invalid_id):
    fetch_base_config = Mock()
    print_status = Mock()
    monkeypatch.setattr(blob_info.common, 'fetch_base_config', fetch_base_config)
    monkeypatch.setattr(blob_info.common, 'print_status', print_status)

    with pytest.raises(SystemExit) as exc:
        blob_info.do(SimpleNamespace(group_id=1, blob_id=invalid_id))

    assert exc.value.code == 1
    fetch_base_config.assert_not_called()
    assert isinstance(print_status.call_args.kwargs['error_reason'], ValueError)


@pytest.mark.parametrize('blob_id', ('[1:2:3:4:5:6:0]', '[1:2:3:4:5:6:3]'))
def test_accepts_whole_blob_and_part_ids(blob_id):
    assert blob_info.normalize_blob_id(blob_id) == blob_id


@pytest.mark.parametrize('all_failed', (False, True))
def test_vslot_errors_do_not_discard_other_replies(monkeypatch, capsys, all_failed):
    slots = [SimpleNamespace(VSlotId=SimpleNamespace(NodeId=node, PDiskId=2, VSlotId=3)) for node in (4, 5, 6)]
    error = b'{"error_msg":"VDisk is not ready"}'
    replies = [error] * 3 if all_failed else [
        b'{"logoblobs":[{"id":"first","status":"OK","ingress":"a"}]}',
        error,
        b'{"logoblobs":[{"id":"last","status":"OK","ingress":"b"}]}',
    ]
    fetch = Mock(side_effect=replies)
    output = Mock()
    monkeypatch.setattr(blob_info.common, 'fetch', fetch)
    monkeypatch.setattr(blob_info.common, 'fetch_base_config', Mock())
    monkeypatch.setattr(blob_info.common, 'build_group_map', Mock(return_value={1: object()}))
    monkeypatch.setattr(blob_info.common, 'build_vslot_map', Mock())
    monkeypatch.setattr(blob_info.common, 'fetch_node_mon_map', Mock())
    monkeypatch.setattr(blob_info.common, 'vslots_of_group', Mock(return_value=slots))
    monkeypatch.setattr(blob_info.common, 'print_status', Mock())
    monkeypatch.setattr(blob_info.table, 'TableOutput', Mock(return_value=output))

    args = SimpleNamespace(group_id=1, blob_id='[1:2:3:4:5:6:0]')
    if all_failed:
        with pytest.raises(SystemExit) as exc:
            blob_info.do(args)
        assert exc.value.code == 1
        output.dump.assert_not_called()
    else:
        blob_info.do(args)
        output.dump.assert_called_once_with([
            {'BlobId': 'first', 'Status': 'OK', 'Ingress': 'a'},
            {'BlobId': 'last', 'Status': 'OK', 'Ingress': 'b'},
        ], args)
    assert fetch.call_count == 3
    captured = capsys.readouterr()
    assert 'VSlot 5:2:3: VDisk is not ready' in captured.err
    assert not captured.out
