import argparse
import json
from unittest.mock import patch

import pytest

from ydb.apps.dstool.lib import dstool_cmd_pool_list, dstool_cmd_pool_set, dstool_cmd_pool_set_bridge_mode
from ydb.core.protos.blobstorage_config_pb2 import TBaseConfig, TDefineStoragePool


@pytest.mark.parametrize('size', [0, 1, 524288, -1, 524289, None])
def test_set_huge_blob_size(size):
    parser = argparse.ArgumentParser()
    dstool_cmd_pool_set.add_options(parser)
    option = ['--min-huge-blob-size-in-bytes', str(size)] if size is not None else ['--reset-min-huge-blob-size-in-bytes']
    args = parser.parse_args(['--pool-name', 'pool', *option])
    args.dry_run = False
    pools = [TDefineStoragePool(BoxId=1, StoragePoolId=2)]
    if size is not None and not 0 <= size <= 524288:
        with pytest.raises(ValueError, match='MinHugeBlobSizeInBytes'):
            dstool_cmd_pool_set.create_request(args, pools)
        return
    cmd = dstool_cmd_pool_set.create_request(args, pools).Command[0].UpdateStoragePoolSettings
    assert (cmd.BoxId, cmd.StoragePoolId) == (1, 2)
    assert cmd.Settings.HasField('MinHugeBlobSizeInBytes') == (size is not None)
    if size is None:
        assert list(cmd.Reset) == ['MinHugeBlobSizeInBytes']
    else:
        assert cmd.Settings.MinHugeBlobSizeInBytes == size


def test_set_bridge_mode_deduplicates_storage_pools():
    parser = argparse.ArgumentParser()
    dstool_cmd_pool_set_bridge_mode.add_options(parser)
    args = parser.parse_args(['--pool-name', 'first', '--pool-name', 'second', '--pool-name', 'first', '--bridged'])
    args.dry_run = False
    first = TDefineStoragePool(BoxId=1, StoragePoolId=2, ItemConfigGeneration=11)
    second = TDefineStoragePool(BoxId=3, StoragePoolId=2, ItemConfigGeneration=21)

    request = dstool_cmd_pool_set_bridge_mode.create_request(args, [first, second, first])

    commands = [entry.ChangeStoragePoolBridgeMode for entry in request.Command]
    assert [(cmd.BoxId, cmd.StoragePoolId, cmd.ItemConfigGeneration) for cmd in commands] == [(1, 2, 11), (3, 2, 21)]


def test_list_huge_blob_size(capsys):
    parser = argparse.ArgumentParser()
    dstool_cmd_pool_list.add_options(parser)
    pools = [TDefineStoragePool(BoxId=1, StoragePoolId=i) for i in [1, 2]]
    pools[1].Settings.MinHugeBlobSizeInBytes = 16384
    with patch.object(dstool_cmd_pool_list.common, 'fetch_base_config_and_storage_pools',
                      return_value={'BaseConfig': TBaseConfig(), 'StoragePools': pools}):
        dstool_cmd_pool_list.do(parser.parse_args(['--format=json']))
        assert all('MinHugeBlobSizeInBytes' not in row for row in json.loads(capsys.readouterr().out))
        dstool_cmd_pool_list.do(parser.parse_args(['--format=json', '--columns', 'MinHugeBlobSizeInBytes']))
    assert [row['MinHugeBlobSizeInBytes'] for row in json.loads(capsys.readouterr().out)] == ['inherit', '16384']


@pytest.mark.parametrize(('mode', 'retain_pile', 'error'), [
    ('--ordinary', None, None),
    ('--ordinary', '', '--retain-pile must not be empty'),
    ('--ordinary', 'pile-a', None),
    ('--bridged', None, None),
    ('--bridged', '', '--retain-pile requires --ordinary'),
    ('--bridged', 'pile-a', '--retain-pile requires --ordinary'),
])
def test_set_bridge_mode_retain_pile(mode, retain_pile, error):
    parser = argparse.ArgumentParser()
    dstool_cmd_pool_set_bridge_mode.add_options(parser)
    option = [] if retain_pile is None else ['--retain-pile', retain_pile]
    args = parser.parse_args(['--pool-name', 'pool', mode, *option])
    args.dry_run = False
    pools = [TDefineStoragePool(BoxId=1, StoragePoolId=2)]

    if error:
        with pytest.raises(ValueError, match=error):
            dstool_cmd_pool_set_bridge_mode.create_request(args, pools)
        return

    request = dstool_cmd_pool_set_bridge_mode.create_request(args, pools)
    cmd = request.Command[0].ChangeStoragePoolBridgeMode
    assert cmd.BridgeMode == (mode == '--bridged')
    assert cmd.RetainPileName == (retain_pile if retain_pile is not None else '')


@pytest.mark.parametrize(('mode', 'error'), [
    ('--ordinary', '--retain-pile must not be empty'),
    ('--bridged', '--retain-pile requires --ordinary'),
])
def test_set_bridge_mode_reports_empty_retain_pile_as_json(mode, error, capsys):
    command = dstool_cmd_pool_set_bridge_mode
    parser = argparse.ArgumentParser()
    command.add_options(parser)
    args = parser.parse_args(['--pool-name', 'pool', mode, '--retain-pile=', '--format=json'])
    pool = TDefineStoragePool(Name='pool', BoxId=1, StoragePoolId=2)

    with patch.object(command.common, 'fetch_storage_pools', return_value=[pool]), \
            patch.object(command, 'perform_request') as perform_request:
        with pytest.raises(SystemExit) as exc:
            command.do(args)

    perform_request.assert_not_called()
    assert exc.value.code == 1
    assert json.loads(capsys.readouterr().out) == {'status': 'error', 'description': error}
