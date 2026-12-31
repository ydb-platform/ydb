import argparse
import json
from unittest.mock import patch

import pytest

from ydb.apps.dstool.lib import dstool_cmd_pool_list, dstool_cmd_pool_set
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
