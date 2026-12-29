# -*- coding: utf-8 -*-
import argparse
import json
import sys
import os
import logging
import contextlib
import pytest
import yatest
import yaml
import urllib.parse
import random

from io import StringIO
from types import SimpleNamespace
from unittest.mock import patch
from google.protobuf import text_format
from ydb.tests.oss.canonical import set_canondata_root

from ydb.apps.dstool.main import main as dstool_main
from ydb.apps.dstool.lib import common
from ydb.apps.dstool.lib import dstool_cmd_group_list
from ydb.apps.dstool.lib import dstool_cmd_pdisk_set
from ydb.apps.dstool.lib import dstool_cmd_vdisk_evict
from ydb.apps.dstool.lib import table
from ydb.tests.library.common.types import Erasure
from ydb.tests.library.common.wait_for import retry_assertions
from ydb.tests.library.harness.kikimr_cluster import KiKiMR
from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator
from ydb.tests.library.harness.util import LogLevels
from ydb.tests.library.clients.kikimr_dynconfig_client import DynConfigClient
from ydb.core.protos.whiteboard_disk_states_pb2 import EVDiskState
from ydb.public.api.protos.ydb_status_codes_pb2 import StatusIds
import ydb.public.api.protos.draft.ydb_dynamic_config_pb2 as dynconfig
import ydb.public.api.protos.draft.ydb_distributed_storage_pb2 as ydb_distributed_storage
from .conftest import BaseConfigBuilder, FakePopulatePDiskHandler, FakeReassignGroupDiskHandler

logger = logging.getLogger(__name__)
C_4GB = 4 * 2**30

# local configuration for the ydb cluster (fetched by ydb_cluster_configuration fixture)
NODES_COUNT = 8
CLUSTER_CONFIG = dict(
    erasure=Erasure.BLOCK_4_2,
    nodes=NODES_COUNT,
    dynamic_pdisks=[{'user_kind': 0}],
    dynamic_pdisk_size=C_4GB,
    static_pdisk_config={'expected_slot_count': 9},
    dynamic_pdisks_config={'expected_slot_count': 9},
    dynamic_storage_pools=[dict(name="dynamic_storage_pool:1", kind="hdd", pdisk_user_kind=0, num_groups=1)],
    extra_grpc_services=['distributed_storage'],
    additional_log_configs={
        'BS_NODE': LogLevels.DEBUG,
        'BS_CONTROLLER': LogLevels.DEBUG,
    },
)


def test_group_list_formats_unknown_enum_value():
    assert dstool_cmd_group_list._enum_name(
        ydb_distributed_storage.GroupStatus,
        100500,
        'GROUP_STATUS_',
    ) == 'UNKNOWN(100500)'


@pytest.mark.parametrize(
    'dry_run, expected_generations',
    [
        (False, [7, 8, 3]),
        (True, [7, 7, 3]),
    ],
)
@pytest.mark.parametrize('ignore_layout', [False, True])
def test_vdisk_evict_uses_single_state_snapshot(dry_run, expected_generations, ignore_layout, capsys):
    storage = ydb_distributed_storage.StorageStateResult()

    def add_vdisk(group_id, group_generation, fail_domain_idx):
        vdisk = storage.vdisks.add()
        vdisk.id.group_id = group_id
        vdisk.id.group_generation = group_generation
        vdisk.id.fail_domain_idx = fail_domain_idx

    add_vdisk(0x80000001, 7, 0)
    add_vdisk(0x80000001, 7, 1)
    add_vdisk(0x80000002, 3, 0)

    args = SimpleNamespace(
        vdisk_ids=[
            '[80000001:7:0:0:0]',
            '[80000001:7:0:1:0]',
            '[80000002:3:0:0:0]',
        ],
        dry_run=dry_run,
        suppress_donor_mode=False,
        allow_unusable_pdisks=False,
        move_only_to_operational_pdisks=False,
        ignore_vslot_quotas=False,
        ignore_degraded_group_check=False,
        ignore_failure_model_group_check=False,
        ignore_group_layout_check=ignore_layout,
        format='json',
        quiet=False,
    )
    response = ydb_distributed_storage.ReassignVDiskResponse()
    response.operation.ready = True
    response.operation.status = StatusIds.SUCCESS

    with (
        patch.object(common, 'fetch_storage_state', return_value=storage) as fetch_storage_state,
        patch.object(dstool_cmd_vdisk_evict, 'perform_request', return_value=response) as perform_request,
    ):
        dstool_cmd_vdisk_evict._do_distributed_storage(args)

    captured = capsys.readouterr()
    fetch_storage_state.assert_called_once_with(vdisks=True)
    assert json.loads(captured.out) == {'status': 'success'}
    assert [
        call.args[0].vdisk_id.group_generation for call in perform_request.call_args_list
    ] == expected_generations
    for call in perform_request.call_args_list:
        safety = call.args[0].options.safety
        assert safety.ignore_group_layout_checks == ignore_layout
        assert not safety.ignore_group_failure_model
        assert not safety.ignore_degraded_groups
    legacy_request = common.create_bsc_request(args)
    assert legacy_request.IgnoreGroupLayoutChecks == ignore_layout
    assert not legacy_request.IgnoreGroupFailModelChecks
    assert not legacy_request.IgnoreDegradedGroupsChecks
    assert not legacy_request.IgnoreGroupSanityChecks
    if dry_run:
        assert 'dry-run for multiple VDisks is approximate' in captured.err
    else:
        assert not captured.err


@pytest.mark.parametrize('ignore_layout', [False, True])
def test_pdisk_set_broken_passes_layout_override(ignore_layout):
    parser = argparse.ArgumentParser()
    dstool_cmd_pdisk_set.add_options(parser)
    arguments = ['--pdisk-ids', '[1:1]', '--status', 'BROKEN']
    if ignore_layout:
        arguments.append('--ignore-group-layout-check')
    args = parser.parse_args(arguments)
    args.dry_run = False
    base_config = BaseConfigBuilder().add_node().add_pdisk().build()['BaseConfig']
    pdisks = dstool_cmd_pdisk_set.get_pdisks(args.pdisk_ids, base_config)
    node_id_to_host, _ = common.build_node_fqdn_maps(base_config)
    request = dstool_cmd_pdisk_set.create_request(args, pdisks, node_id_to_host)

    assert request.IgnoreGroupLayoutChecks == ignore_layout
    assert not request.IgnoreGroupFailModelChecks
    assert not request.IgnoreDegradedGroupsChecks
    assert not request.IgnoreGroupSanityChecks
    assert len(request.Command) == 1
    command = request.Command[0].UpdateDriveStatus
    assert command.HostKey.Fqdn == 'localhost'
    assert command.PDiskId == 1
    assert command.Status == dstool_cmd_pdisk_set.kikimr_bs3.BROKEN


@pytest.fixture(scope='function')
def ydb_configurator(ydb_cluster_configuration):
    # cluster.stop() releases the configurator's ports, so each cluster needs a new allocator.
    return KikimrConfigGenerator(**ydb_cluster_configuration)


@pytest.fixture(scope='function')
def ydb_cluster(ydb_configurator, request):
    """Override ydb_cluster fixture to use function scope for test isolation."""
    test_name = request.node.name

    logger.info("Setting up ydb_cluster for test %s", test_name)
    cluster = KiKiMR(
        configurator=ydb_configurator,
    )
    cluster.is_local_test = True
    cluster.start(timeout_seconds=20)

    yield cluster

    logger.info("Tearing down ydb_cluster for test %s", test_name)
    cluster.stop()


class TestBase:
    @pytest.fixture(autouse=True)
    def setup(self, ydb_cluster):
        set_canondata_root('ydb/tests/functional/dstool/canondata')
        self.cluster = ydb_cluster
        self.host = ydb_cluster.nodes[1].host
        self.grpc_port = ydb_cluster.nodes[1].grpc_port
        self.mon_port = ydb_cluster.nodes[1].mon_port
        self.endpoint = 'grpc://%s:%s' % (self.host, self.grpc_port)
        self.http_endpoint = 'http://%s:%s' % (self.host, self.mon_port)

    def _canonical_file(self, filename, content):
        path = os.path.join(yatest.common.output_path(), filename)
        with open(path, 'w') as w:
            w.write(content)
        return yatest.common.canonical_file(path, local=True, universal_lines=True)

    def _canonize_request(self, request):
        for command in request.Command:
            if command.HasField('UpdateDriveStatus'):
                cmd = command.UpdateDriveStatus
                if cmd.HasField('HostKey'):
                    cmd.HostKey.IcPort = 999999

    def _canonical_grpc_param(self, param):
        canonical_param = type(param)()
        canonical_param.CopyFrom(param)
        if hasattr(canonical_param, 'Request'):
            self._canonize_request(canonical_param.Request)
        descriptor = getattr(canonical_param, 'DESCRIPTOR', None)
        if descriptor is not None and 'SecurityToken' in descriptor.fields_by_name:
            canonical_param.ClearField('SecurityToken')
        return canonical_param

    def _canonize_table_output(self, rows, canonize_columns=None):
        for row in rows:
            if 'Guid' in row and row['Guid'] > 1000:
                row['Guid'] = '<Guid>'
            if 'IcPort' in row:
                row['IcPort'] = '<IcPort>'
            if canonize_columns:
                for column in canonize_columns:
                    if column in row:
                        # Numeric replacements must remain numeric until -H formats bytes and percentages.
                        row[column] = (canonize_columns[column] if isinstance(canonize_columns, dict)
                                       else f'<{column}>')

    def check_pdisk_metrics_collected(self):
        base_config = self.cluster.client.query_base_config().BaseConfig
        assert len(base_config.PDisk) == 2 * NODES_COUNT
        for pdisk in base_config.PDisk:
            assert pdisk.PDiskMetrics.HasField('UpdateTimestamp')
        return base_config

    def check_vdisks_state_ok(self):
        base_config = self.cluster.client.query_base_config().BaseConfig
        assert len(base_config.VSlot) == 16  # 1 static + 1 dynamic group
        for vslot in base_config.VSlot:
            assert vslot.VDiskMetrics.State == EVDiskState.OK

    def _trace(self, *args, with_grpc_calls=False, with_response=False, canonize_columns=None,
               mock_base_config=None, allow_http_fetch=False, fake_grpc_handler=None, suppress_table_dump=False,
               endpoint=None, expected_storage_api=None, unimplemented_grpc_methods=(),
               expected_grpc_methods=None, expected_exit_status=None):
        random.seed(42)
        common.cache.clear()
        results = []
        results.append(' '.join(['dstool -e <endpoint> --mon-port <mon_port>', *args]))
        args = ['-e', endpoint or self.endpoint, '--mon-port', self.mon_port, *args]

        grpc_calls = []
        grpc_method_calls = []
        http_calls = []
        storage_api_calls = []
        original_invoke_grpc = common.invoke_grpc

        def mock_invoke_grpc(func, *params, **kwargs):
            grpc_method_calls.append(func)
            if func in ('StreamStorageState', 'ReassignVDisk'):
                storage_api_calls.append('distributed_storage')
            elif func == 'BlobStorageConfig':
                storage_api_calls.append('blob_storage_config')

            grpc_calls.append(f'=== Invoke {func} ===')
            for param in params:
                canonical_param = self._canonical_grpc_param(param)
                grpc_calls.append(text_format.MessageToString(canonical_param, as_one_line=False))

            if func in unimplemented_grpc_methods:
                grpc_calls.extend(['--- Error ---', 'UNIMPLEMENTED'])
                raise common.DistributedStorageUnavailable(
                    'gRPC method %s is unavailable (mocked UNIMPLEMENTED)' % func)

            if fake_grpc_handler is not None:
                response = fake_grpc_handler.handle(func, *params)
            else:
                response = original_invoke_grpc(func, *params, **kwargs)

            if with_response:
                grpc_calls.append('--- Response ---')
                grpc_calls.append(text_format.MessageToString(response, as_one_line=False))
            return response

        def mock_exit(code=0):
            raise SystemExit(code)

        def mock_get_terminal_size():
            return os.terminal_size((80, 24))

        original_table_dump = table.TableOutput.dump

        def mock_table_dump(table_self, rows, args):
            self._canonize_table_output(rows, canonize_columns=canonize_columns)
            return original_table_dump(table_self, rows, args)

        def mock_fetch_json_info(entity, nodes=None, enums=1):
            if not allow_http_fetch:
                raise RuntimeError('Mock: HTTP fetch is forbidden')

            if entity == 'vdiskinfo':
                # Build synthetic vdisk info from mock base config VSlots
                http_calls.append('GET viewer/json/vdiskinfo?... (mocked)')
                res = {}
                for vslot in mock_base_config['BaseConfig'].VSlot:
                    key = (vslot.VSlotId.NodeId, vslot.VSlotId.PDiskId, vslot.VSlotId.VSlotId)
                    res[key] = {
                        'NodeId': vslot.VSlotId.NodeId,
                        'PDiskId': vslot.VSlotId.PDiskId,
                        'VDiskSlotId': vslot.VSlotId.VSlotId,
                        'Replicated': True,
                        'VDiskState': 'OK',
                        'VDiskId': {
                            'GroupID': vslot.GroupId,
                            'GroupGeneration': vslot.GroupGeneration,
                            'Ring': vslot.FailRealmIdx,
                            'Domain': vslot.FailDomainIdx,
                            'VDisk': vslot.VDiskIdx,
                        },
                    }
                return res
            raise RuntimeError('Mock: fetch_json_info(%r) is not supported' % entity)

        original_http_fetch = common.fetch

        def mock_http_fetch(path, params={}, *args, **kwargs):
            method = kwargs.get('method') or 'GET'

            if not allow_http_fetch:
                raise RuntimeError(f'Mock: HTTP fetch is forbidden: {method} {path}')

            response = original_http_fetch(path, params, *args, **kwargs)

            params = dict(params)
            if 'sessionId' in params:
                params['sessionId'] = 'SESSION_ID'
            query_string = urllib.parse.urlencode(params, doseq=True)
            http_calls.append(f'{method} {path}?{query_string}')
            if method == 'POST' and path == 'tablets/app':
                storage_api_calls.append('blob_storage_config')

            return response

        patches = contextlib.ExitStack()
        if mock_base_config is not None:
            patches.enter_context(patch.object(common, 'fetch_base_config_and_storage_pools', return_value=mock_base_config))
            patches.enter_context(patch.object(common, 'fetch_json_info', side_effect=mock_fetch_json_info))
        exit_status = 0
        captured_stdout = StringIO()
        captured_stderr = StringIO()
        patches.enter_context(patch.object(common, 'invoke_grpc', side_effect=mock_invoke_grpc))
        patches.enter_context(patch.object(common, 'fetch', side_effect=mock_http_fetch))
        patches.enter_context(patch.object(sys, 'exit', side_effect=mock_exit))
        patches.enter_context(patch.object(sys, 'argv', ['dstool']))
        patches.enter_context(patch('sys.stdout', captured_stdout))
        patches.enter_context(patch('sys.stderr', captured_stderr))
        patches.enter_context(patch('shutil.get_terminal_size', side_effect=mock_get_terminal_size))
        if suppress_table_dump:
            patches.enter_context(patch.object(table.TableOutput, 'dump', lambda *args, **kwargs: None))
        else:
            patches.enter_context(patch.object(table.TableOutput, 'dump', mock_table_dump))

        with patches:
            try:
                dstool_main(args)
            except SystemExit as e:
                exit_status = e.code

        if expected_storage_api is not None:
            assert storage_api_calls, 'Expected %s API call, got none' % expected_storage_api
            assert set(storage_api_calls) == {expected_storage_api}, (
                'Expected only %s API calls, got %s' % (expected_storage_api, storage_api_calls)
            )
        if expected_grpc_methods is not None:
            assert grpc_method_calls == expected_grpc_methods, (
                'Expected gRPC methods %s, got %s' % (expected_grpc_methods, grpc_method_calls)
            )
        if expected_exit_status is not None:
            assert exit_status == expected_exit_status, 'Expected exit status %s, got %s' % (
                expected_exit_status, exit_status)

        results.append(f'Exit Status: {exit_status}')

        captured_stdout = captured_stdout.getvalue()
        captured_stderr = captured_stderr.getvalue()
        if captured_stdout:
            results.extend(['===== stdout =====', captured_stdout])
        if captured_stderr:
            results.extend(['===== stderr =====', captured_stderr])
        if with_grpc_calls:
            results.extend(['===== grpc_calls =====', '\n'.join(grpc_calls)])
        if allow_http_fetch:
            http_calls.append('')
            results.extend(['===== http_calls =====', '\n'.join(http_calls)])
        if mock_base_config is not None:
            results.extend(['===== mock_base_config ====='])
            base_config_text = text_format.MessageToString(mock_base_config['BaseConfig'], as_one_line=False)
            results.extend(['', 'TBaseConfig {', base_config_text.strip(), '}'])
            for sp in mock_base_config['StoragePools']:
                sp_text = text_format.MessageToString(sp, as_one_line=False)
                results.extend(['', 'DefineStoragePool {', sp_text.strip(), '}'])
        return self._canonical_file('results.txt', '\n'.join(results))


class Test(TestBase):
    def test_essential(self):
        retry_assertions(self.check_pdisk_metrics_collected)
        retry_assertions(self.check_vdisks_state_ok)
        return [
            self._trace('--help'),
            self._trace('--unknown-arg'),
            self._trace('device', 'list', '-AH'),
            self._trace('vdisk', 'list', '-AH', canonize_columns=['NodeId:PDiskId', 'NodeId']),
            self._trace('group', 'list', '-AH', expected_storage_api='distributed_storage'),
            self._trace('pdisk', 'list', '-AH', canonize_columns={
                'Usage': 0.0, 'UsedSize': 0, 'AvailableSize': 0,
            }),
            self._trace('pool', 'list', '-AH'),
            self._trace('box', 'list', '-AH', canonize_columns={
                'Usage': 0.0, 'UsedSize': 0, 'AvailableSize': 0,
            }),
            self._trace('node', 'list', '-A'),
            self._trace('cluster', 'list', '-A'),
        ]

    def test_group_list_legacy_api(self):
        retry_assertions(self.check_pdisk_metrics_collected)
        retry_assertions(self.check_vdisks_state_ok)
        return self._trace('group', 'list', '-AH', endpoint=self.http_endpoint, allow_http_fetch=True,
                           expected_storage_api='blob_storage_config')

    def test_group_list_fallback_to_legacy_api(self):
        retry_assertions(self.check_pdisk_metrics_collected)
        retry_assertions(self.check_vdisks_state_ok)
        return self._trace(
            'group',
            'list',
            '-AH',
            with_grpc_calls=True,
            unimplemented_grpc_methods={'StreamStorageState'},
            expected_grpc_methods=['StreamStorageState', 'BlobStorageConfig'],
            expected_exit_status=0,
        )

    def test_pdisk_set_status_inactive(self):
        return [
            self._trace('--dry-run', 'pdisk', 'set', '--status=INACTIVE', '--pdisk-ids', '[1:1]', with_grpc_calls=True),
            self._trace('pdisk', 'set', '--status=INACTIVE', '--pdisk-ids', '[1:1000]', '[2:1]', with_grpc_calls=True),
            self._trace('pdisk', 'list', '--columns', 'NodeId:PDiskId', 'Status', with_grpc_calls=True),
        ]

    def test_pdisk_populate(self, monkeypatch):
        snapshot_file = 'pdisk-populate-snapshot.json'
        snapshot_dir = yatest.common.test_output_path()
        snapshot_path = os.path.join(snapshot_dir, snapshot_file)
        monkeypatch.chdir(snapshot_dir)
        group_id = 0x80000001
        group_nodes = range(1, 9)
        destination_node_id = 9
        destination_pdisk_id = 1000 + destination_node_id
        vslot_id = 1000

        builder = BaseConfigBuilder()
        for node_id in range(1, destination_node_id + 1):
            builder.add_node(node_id=node_id)
            builder.add_pdisk(node_id=node_id, pdisk_id=1000 + node_id, expected_slot_count=8)
        builder.add_group(
            group_id=group_id,
            erasure_species='block-4-2',
            vslot_ids=[(node_id, 1000 + node_id, vslot_id) for node_id in group_nodes],
        )
        for fail_domain_idx, node_id in enumerate(group_nodes):
            builder.add_vslot(
                node_id=node_id,
                pdisk_id=1000 + node_id,
                vslot_id=vslot_id,
                group_id=group_id,
                group_generation=1,
                fail_realm_idx=0,
                fail_domain_idx=fail_domain_idx,
                vdisk_idx=0,
            )
        base_config = builder.build()

        snapshot_trace = self._trace(
            'pdisk',
            'populate',
            '--snapshot-from-pdisk=[1:1001]',
            '--snapshot-file=' + snapshot_file,
            mock_base_config=base_config,
        )
        snapshot_canonical = yatest.common.canonical_file(snapshot_path, local=True, universal_lines=True)
        populate_trace = self._trace(
            '--dry-run',
            'pdisk',
            'populate',
            f'--destination-pdisk=[{destination_node_id}:{destination_pdisk_id}]',
            '--snapshot-file=' + snapshot_file,
            '--suppress-donor-mode',
            with_grpc_calls=True,
            mock_base_config=base_config,
            fake_grpc_handler=FakePopulatePDiskHandler(),
        )
        return [snapshot_trace, snapshot_canonical, populate_trace]

    def test_cluster_get_set(self):
        return [
            self._trace('cluster', 'get', with_grpc_calls=True),
            self._trace('cluster', 'get', '-A', '--format=json', with_grpc_calls=True),
            self._trace('cluster', 'set', '--default-max-slots=4', with_grpc_calls=True),
            self._trace('cluster', 'set', '--disable-self-heal', with_grpc_calls=True),
            self._trace('cluster', 'set', '--disable-donor-mode', with_grpc_calls=True),
            self._trace('cluster', 'set', '--scrub-periodicity', '1d1h1m1s', with_grpc_calls=True),
            self._trace('cluster', 'set', '--scrub-periodicity', 'disable', with_grpc_calls=True),
            self._trace('cluster', 'set', '--pdisk-space-margin-promille', '1000', with_grpc_calls=True),
            self._trace('cluster', 'set', '--pdisk-space-color-border', 'LIGHT_YELLOW', with_grpc_calls=True),
            self._trace('cluster', 'set', '--database-space-block-color', 'YELLOW',
                        '--database-space-unblock-color', 'LIGHT_YELLOW', with_grpc_calls=True),
            self._trace('cluster', 'get', '-A', '--format=json', with_grpc_calls=True),

            # Errors:
            self._trace('cluster', 'set', '--enable-self-heal', '--enable-donor-mode'),
            self._trace('cluster', 'set', '--pdisk-space-margin-promille', '1001'),
            self._trace('cluster', 'set', '--pdisk-space-color-border', 'UNKNOWN'),
            self._trace('cluster', 'set', '--database-space-unblock-color', 'CYAN'),
            self._trace('cluster', 'set', '--database-space-block-color', 'YELLOW', '--database-space-unblock-color', 'ORANGE'),
            self._trace('--dry-run', 'cluster', 'set', '--disable-self-heal'),

            self._trace('cluster', 'set', '--bridge-sync-total-rate', '1000000', with_grpc_calls=True),
            self._trace('cluster', 'set', '--bridge-sync-max-syncers', '32', with_grpc_calls=True),
            self._trace('cluster', 'set', '--bridge-sync-vertical-slots', '1', with_grpc_calls=True),
            self._trace('cluster', 'set', '--enable-separate-database-space-errors', with_grpc_calls=True),
            self._trace('cluster', 'set', '--disable-separate-database-space-errors', with_grpc_calls=True),
        ]

    def test_group_take_snapshot(self):
        retry_assertions(self.check_vdisks_state_ok)

        def check_vdisk_state_error():
            base_config = self.cluster.client.query_base_config().BaseConfig
            vslots = [vslot for vslot in base_config.VSlot if vslot.VSlotId.NodeId == 1 and vslot.VSlotId.PDiskId == 1]
            assert len(vslots) == 1
            vslot = vslots[0]
            assert vslot.GroupId == 0
            assert vslot.VDiskMetrics.State == EVDiskState.PDiskError

        return [
            self._trace('group', 'take-snapshot', '--group-ids=0', '--output=group0_1.bin', allow_http_fetch=True),
            self._trace('pdisk', 'stop', '--node-id=1', '--pdisk-id=1'),
            retry_assertions(check_vdisk_state_error, timeout_seconds=20),
            self._trace('group', 'take-snapshot', '--group-ids=0', '--output=group0_2.bin', allow_http_fetch=True),
        ]

    def test_capacity_metrics(self):
        retry_assertions(self.check_pdisk_metrics_collected)
        retry_assertions(self.check_vdisks_state_ok)

        vdisk_columns = [
            'VDiskId',
            'VDiskSlotUsage',
            'VDiskRawUsage',
            'NormalizedOccupancy',
            'UsedSize',
            'SlotSize',
            'TotalSize',
            'CapacityAlert',
            'GroupSizeInUnits',
        ]
        group_columns = [
            'GroupId',
            'SizeInUnits',
            'VDiskSlotUsage',
            'VDiskRawUsage',
            'NormalizedOccupancy',
            'UsedSize',
            'Limit',
            'TotalSize',
            'CapacityAlert',
        ]

        return [
            self._trace('vdisk', 'list', '-H', '--columns', *vdisk_columns),
            self._trace('group', 'list', '-H', '--columns', *group_columns),
            self._trace('pool', 'list', '-H', '--show-vdisk-estimated-usage'),
        ]

    def test_group_add(self):
        retry_assertions(self.check_pdisk_metrics_collected)
        retry_assertions(self.check_vdisks_state_ok)
        pool_name = 'dynamic_storage_pool:1'
        return [
            self._trace('--dry-run', 'group', 'add', '--pool-name', pool_name, '--groups', '1', '--size-in-units', '4', with_grpc_calls=True, suppress_table_dump=True),
            self._trace('group', 'add', '--pool-name', pool_name, '--groups', '1', '--size-in-units', '2', with_grpc_calls=True, suppress_table_dump=True),
            self._trace('group', 'add', '--pool-name', pool_name, '--groups', '1', with_grpc_calls=True, suppress_table_dump=True),
            self._trace('group', 'list', '--columns', 'GroupId', 'PoolName', 'SizeInUnits'),
        ]

    def test_group_resize(self):
        group_id = 2181038080
        return [
            self._trace('group', 'resize', '--size-in-units', '2', '--group-ids', str(group_id), with_grpc_calls=True),
            self._trace('vdisk', 'list', '-H', '--columns', 'VDiskId', 'GroupSizeInUnits'),
            self._trace('group', 'list', '-H', '--columns', 'GroupId', 'SizeInUnits'),
            # Errors:
            self._trace('group', 'resize', '--size-in-units', '1', '--group-ids', str(group_id+1), '--format', 'json'),
        ]

    def test_infer_pdisk_slot_count(self):
        dynconfig_client = DynConfigClient(self.host, self.grpc_port)

        def generate_config():
            generate_config_response = dynconfig_client.fetch_startup_config()
            logger.info(f"{generate_config_response=}")
            assert generate_config_response.operation.status == StatusIds.SUCCESS

            result = dynconfig.FetchStartupConfigResult()
            generate_config_response.operation.result.Unpack(result)

            return {
                "metadata": {
                    "kind": "MainConfig",
                    "version": 0,
                    "cluster": "",
                },
                "config": yaml.safe_load(result.config)
            }

        def replace_config(full_config):
            replace_config_response = dynconfig_client.replace_config(yaml.dump(full_config))
            logger.info(f"{replace_config_response=}")
            assert replace_config_response.operation.status == StatusIds.SUCCESS

        full_config = generate_config()
        full_config["config"]["blob_storage_config"]["infer_pdisk_slot_count_settings"] = {
            "rot": {
                "prefer_inferred_settings_over_explicit": True,
                "unit_size": C_4GB,
                "max_slots": 12,
            }
        }
        replace_config(full_config)

        def check_pdisk_metrics_updated():
            base_config = self.check_pdisk_metrics_collected()
            for pdisk in base_config.PDisk:
                assert pdisk.PDiskMetrics.SlotSizeInUnits > 0
        retry_assertions(check_pdisk_metrics_updated)

        pdisk_columns = [
            'NodeId:PDiskId',
            'Path',
            'TotalSize',
            'ExpectedSlotCount',
            'SlotSizeInUnits',
        ]

        trace1 = self._trace('pdisk', 'list', '-H', '--columns', *pdisk_columns)

        del full_config["config"]["blob_storage_config"]["infer_pdisk_slot_count_settings"]
        full_config["metadata"]["version"] = 1
        replace_config(full_config)

        def check_pdisk_metrics_updated():
            base_config = self.check_pdisk_metrics_collected()
            for pdisk in base_config.PDisk:
                assert pdisk.PDiskMetrics.SlotSizeInUnits == 0
        retry_assertions(check_pdisk_metrics_updated)

        trace2 = self._trace('pdisk', 'list', '-H', '--columns', *pdisk_columns)

        return [trace1, trace2]

    def _run_pdisk_check_leaked_slots(self, endpoint, storage_api):
        retry_assertions(self.check_pdisk_metrics_collected)

        # Initialize dstool connection params to allow common.fetch_json_info
        import argparse
        p = argparse.ArgumentParser()
        common.add_host_access_options(p)
        common.apply_args(p.parse_args(['-e', endpoint, '--mon-port', str(self.mon_port), '-q']))

        base_config = self.cluster.client.query_base_config().BaseConfig
        pdisk_node_ids = sorted({pdisk.NodeId for pdisk in base_config.PDisk})
        expected_pdisk_ids = {(pdisk.NodeId, pdisk.PDiskId) for pdisk in base_config.PDisk}

        def check_whiteboard_pdisk_info_available():
            pdisk_whiteboard_info = common.fetch_json_info('pdiskinfo', nodes=pdisk_node_ids)
            for pdisk_id in expected_pdisk_ids:
                wb_info = pdisk_whiteboard_info.get(pdisk_id, {})
                assert 'NumActiveSlots' in wb_info

        retry_assertions(check_whiteboard_pdisk_info_available)

        vdisk_evict_cmd = ['vdisk', 'evict', '--ignore-degraded-group-check', '--ignore-failure-model-group-check']

        def check_donors_dropped():
            base_config = self.cluster.client.query_base_config().BaseConfig
            for vslot in base_config.VSlot:
                assert vslot.Status == 'READY'
                assert len(vslot.Donors) == 0

        def check_no_leaked_slots():
            base_config = self.cluster.client.query_base_config().BaseConfig
            num_active_slots_map = common.build_pdisk_usage_map(base_config, count_donors=True)
            pdisk_whiteboard_info = common.fetch_json_info('pdiskinfo', nodes=pdisk_node_ids)
            for pdisk_id in expected_pdisk_ids:
                expected = num_active_slots_map.get(pdisk_id, 0)
                wb_info = pdisk_whiteboard_info.get(pdisk_id, {})
                assert wb_info['NumActiveSlots'] == expected

        pdisk_columns = [
            'NodeId:PDiskId',
            'LeakedSlots',
        ]
        use_http = storage_api == 'blob_storage_config'

        return [
            self._trace(*vdisk_evict_cmd, '--vdisk-ids', '[82000000:_:0:0:0]', endpoint=endpoint,
                        with_grpc_calls=not use_http, allow_http_fetch=use_http,
                        expected_storage_api=storage_api),
            self._trace(*vdisk_evict_cmd, '--vdisk-ids', '[82000000:_:0:1:0]', '--suppress-donor-mode',
                        endpoint=endpoint, with_grpc_calls=not use_http, allow_http_fetch=use_http,
                        expected_storage_api=storage_api),
            retry_assertions(check_donors_dropped),
            retry_assertions(check_no_leaked_slots),
            self._trace('--quiet', 'pdisk', 'list', '--check-leaked-slots', '--columns', *pdisk_columns,
                        endpoint=endpoint, allow_http_fetch=True),
        ]

    def test_pdisk_check_leaked_slots(self):
        return self._run_pdisk_check_leaked_slots(self.endpoint, 'distributed_storage')

    def test_pdisk_check_leaked_slots_legacy_api(self):
        return self._run_pdisk_check_leaked_slots(self.http_endpoint, 'blob_storage_config')

    def test_vdisk_evict_fallback_to_legacy_api(self):
        retry_assertions(self.check_pdisk_metrics_collected)
        retry_assertions(self.check_vdisks_state_ok)
        return self._trace(
            'vdisk',
            'evict',
            '--ignore-degraded-group-check',
            '--ignore-failure-model-group-check',
            '--vdisk-ids',
            '[82000000:_:0:0:0]',
            with_grpc_calls=True,
            unimplemented_grpc_methods={'StreamStorageState'},
            expected_grpc_methods=['StreamStorageState', 'BlobStorageConfig', 'BlobStorageConfig'],
            expected_exit_status=0,
        )

    def test_pool_estimated_usage(self):
        builder = (
            BaseConfigBuilder()
            .add_node(node_id=1)
            .add_pdisk(node_id=1, pdisk_id=1001, expected_slot_count=16, enforced_dynamic_slot_size=int(200e9))  # 3.2 TB
            .add_group(group_id=0x80000001, vslot_ids=[(1, 1001, 1000)])
            .add_vslot(
                node_id=1, pdisk_id=1001, vslot_id=1000, group_id=0x80000001,
                allocated_size=int(40e9),
                available_size=0,
            )
            .add_storage_pool(name='test-pool', erasure_species='none', kind='hdd')
        )

        def _trace_pool_list():
            return self._trace('pool', 'list', '-H', '--format=json', '--show-vdisk-estimated-usage', mock_base_config=builder.build())

        return [
            _trace_pool_list(),

            # Replace pdisk 3.2 -> 6.4 TB and markup SlotSizeInUnits = 2
            builder.update_pdisk(node_id=1, pdisk_id=1001, slot_size_in_units=2, enforced_dynamic_slot_size=int(400e9)) and None,
            builder.update_vslot(node_id=1, pdisk_id=1001, vslot_id=1000, available_size=int(360e9)) and None,
            _trace_pool_list(),

            # Change GroupSizeInUnits = 4
            builder.update_group(group_id=0x80000001, group_size_in_units=4) and None,
            _trace_pool_list(),
        ]

    def test_cluster_balance(self):
        builder = (
            BaseConfigBuilder()
            .add_node(node_id=1)
            .add_pdisk(node_id=1, pdisk_id=1001, expected_slot_count=8)
            .add_pdisk(node_id=1, pdisk_id=1002, expected_slot_count=4)
            .add_group(group_id=0x80000001, vslot_ids=[(1, 1001, 1000)], group_size_in_units=1)
            .add_group(group_id=0x80000002, vslot_ids=[(1, 1001, 1001)], group_size_in_units=1)
            .add_vslot(node_id=1, pdisk_id=1001, vslot_id=1000, group_id=0x80000001, group_generation=1)
            .add_vslot(node_id=1, pdisk_id=1001, vslot_id=1001, group_id=0x80000002, group_generation=1)
            .add_storage_pool(name='test-pool', erasure_species='none', kind='hdd')
        )

        def _trace_cluster_balance(*args, pending_reassigns=None):
            base_config = builder.build()
            if pending_reassigns is None:
                pending_reassigns = {}
            fake_grpc_handler = FakeReassignGroupDiskHandler(pending_reassigns, base_config)
            return self._trace('--verbose', 'cluster', 'balance', '--storage-pool=test-pool', '--max-iterations=1', *args,
                               with_grpc_calls=True,
                               mock_base_config=base_config,
                               fake_grpc_handler=fake_grpc_handler)

        return [
            # No overpopulated pdisks yet; no relocation is expected.
            _trace_cluster_balance('--only-from-overpopulated-pdisks'),

            # Increasing GroupSizeInUnits makes PDisk 1001 overpopulated;
            # Group 0x80000002 is expected to move to PDisk 1002.
            builder.update_group(group_id=0x80000001, group_size_in_units=8) and None,
            _trace_cluster_balance('--only-from-overpopulated-pdisks', pending_reassigns={0x80000002: (1, 1002, 1000)}),

            # Metrics ExpectedSlotCount=16 takes precedence over configured ExpectedSlotCount=8;
            # PDisk 1001 is not overpopulated and no relocation is expected.
            builder.update_pdisk(node_id=1, pdisk_id=1001, expected_slot_count=8, metrics_expected_slot_count=16) and None,
            _trace_cluster_balance('--only-from-overpopulated-pdisks'),

            # With usages 5/4, 10/16 and 0/16, the overpopulated PDisk 1001 is preferred over PDisk 1002;
            # Group 0x80000002 is expected to move from PDisk 1001 to PDisk 1003.
            (
                builder.update_group(group_id=0x80000001, group_size_in_units=4),
                builder.update_pdisk(node_id=1, pdisk_id=1001, expected_slot_count=4, metrics_expected_slot_count=4),
                builder.update_pdisk(node_id=1, pdisk_id=1002, expected_slot_count=16, metrics_expected_slot_count=16),
                builder.add_pdisk(node_id=1, pdisk_id=1003, expected_slot_count=16),
                builder.add_group(group_id=0x80000003, vslot_ids=[(1, 1002, 1000)], group_size_in_units=10),
                builder.add_vslot(node_id=1, pdisk_id=1002, vslot_id=1000, group_id=0x80000003, group_generation=1),
            ) and None,
            _trace_cluster_balance(pending_reassigns={0x80000002: (1, 1003, 1000)}),

            # With usages 5/10, 11/16 and 0/16, no PDisk is overpopulated and regular balancing applies;
            # The newly added group 0x80000004 is expected to move from PDisk 1002 to PDisk 1003.
            (
                builder.update_pdisk(node_id=1, pdisk_id=1001, expected_slot_count=10, metrics_expected_slot_count=10),
                builder.add_group(group_id=0x80000004, vslot_ids=[(1, 1002, 1001)], group_size_in_units=1),
                builder.add_vslot(node_id=1, pdisk_id=1002, vslot_id=1001, group_id=0x80000004, group_generation=1),
            ) and None,
            _trace_cluster_balance(pending_reassigns={0x80000004: (1, 1003, 1000)}),
        ]

    @pytest.mark.parametrize('scenario', ['move', 'dry_run', 'full', 'rejected', 'retry', 'unhealthy', 'balanced'])
    def test_cluster_balance_group_slots(self, scenario):
        builder = BaseConfigBuilder().add_storage_pool(name='test-pool')
        for node in range(1, 6):
            builder.add_node(node_id=node).add_pdisk(node_id=node, pdisk_id=1, expected_slot_count=10)
        balanced_targets = {(0, 2): 4, (1, 0): 5, (2, 1): 4}
        for index in range(3):
            group_id = 0x80000001 + index
            slots = []
            for domain in range(3):
                node = balanced_targets.get((index, domain), domain + 1) if scenario == 'balanced' else domain + 1
                slots.append((node, 1, index + 1))
                builder.add_vslot(
                    node_id=node,
                    pdisk_id=1,
                    vslot_id=index + 1,
                    group_id=group_id,
                    group_generation=1,
                    fail_domain_idx=domain,
                    ready=not (scenario == 'unhealthy' and index == 0 and domain == 0),
                )
            builder.add_group(group_id=group_id, erasure_species='mirror-3', vslot_ids=slots)

        base_config = builder.build()
        # Force destination selection past the first empty disk, which is full of static slots.
        if scenario != 'balanced':
            base_config['BaseConfig'].PDisk[3].NumStaticSlots = 10
        if scenario == 'full':
            base_config['BaseConfig'].PDisk[4].NumStaticSlots = 10
        pending_reassigns = (
            {}
            if scenario == 'rejected'
            else {
                0x80000001 if scenario == 'retry' else 0x80000002: (5, 1, 1000),
            }
        )
        handler = FakeReassignGroupDiskHandler(pending_reassigns, base_config)
        flags = ['--dry-run'] if scenario == 'dry_run' else []
        with patch.object(handler, 'handle', wraps=handler.handle) as calls:
            result = self._trace(
                *flags,
                'cluster',
                'balance',
                '--sort-by=group_slots',
                '--storage-pool=test-pool',
                '--max-iterations=1',
                with_grpc_calls=True,
                mock_base_config=base_config,
                fake_grpc_handler=handler,
                expected_exit_status=0,
            )
        if scenario in ('full', 'balanced'):
            assert calls.call_count == 0
        elif scenario in ('move', 'dry_run'):
            assert calls.call_count == 1
        elif scenario == 'retry':
            assert calls.call_count > 1
        return result

    def test_cluster_balance_mismatching_size_in_units(self):
        def make_builder(pu, vu_list):
            builder = (
                BaseConfigBuilder()
                .add_node(node_id=1)
                .add_pdisk(node_id=1, pdisk_id=1001, expected_slot_count=8, slot_size_in_units=pu)
                .add_pdisk(node_id=1, pdisk_id=1002, expected_slot_count=8, slot_size_in_units=pu)
                .add_storage_pool(name='test-pool', erasure_species='none', kind='hdd')
            )
            for i, vu in enumerate(vu_list):
                group_id = 0x80000001 + i
                vslot_id = 1001 + i
                builder.add_group(group_id=group_id, vslot_ids=[(1, 1001, vslot_id)], group_size_in_units=vu)
                builder.add_vslot(node_id=1, pdisk_id=1001, vslot_id=vslot_id, group_id=group_id, group_generation=1)
            return builder

        def _trace_cluster_balance(builder, pending_reassigns=None):
            base_config = builder.build()
            if pending_reassigns is None:
                pending_reassigns = {}
            fake_grpc_handler = FakeReassignGroupDiskHandler(pending_reassigns, base_config)
            return self._trace('--verbose', 'cluster', 'balance', '--only-from-overpopulated-pdisks',
                               '--storage-pool=test-pool', '--max-iterations=1',
                               with_grpc_calls=True,
                               mock_base_config=base_config,
                               fake_grpc_handler=fake_grpc_handler)

        return [
            _trace_cluster_balance(
                builder=make_builder(1, [0, 0, 0, 0, 2, 1, 1, 1]),
                pending_reassigns={0x80000005: (1, 1002, 1000)}),
            _trace_cluster_balance(
                builder=make_builder(2, [2, 2, 2, 2, 1, 2, 2, 2, 2]),
                pending_reassigns={0x80000005: (1, 1002, 1000)}),
        ]

    def test_filter_healthy_groups_requires_bsc_ready(self):
        """Status=READY alone is not enough: BSC ReadyStablePeriod uses TVSlot.Ready."""
        from ydb.apps.dstool.lib.dstool_cmd_cluster_balance import ClusterInfo, GroupsInfo

        builder = (
            BaseConfigBuilder()
            .add_node(node_id=1)
            .add_pdisk(node_id=1, pdisk_id=1001, expected_slot_count=8)
            .add_group(group_id=0x80000001, vslot_ids=[(1, 1001, 1000)])
            .add_group(group_id=0x80000002, vslot_ids=[(1, 1001, 1001)])
            # Fully BSC-ready
            .add_vslot(node_id=1, pdisk_id=1001, vslot_id=1000, group_id=0x80000001, group_generation=1)
            # Status=READY + metrics OK, but Ready=False (still in ReadyStablePeriod)
            .add_vslot(node_id=1, pdisk_id=1001, vslot_id=1001, group_id=0x80000002, group_generation=1, ready=False)
            .add_storage_pool(name='test-pool', erasure_species='none', kind='hdd')
        )
        mock_config = builder.build()
        base_config = mock_config['BaseConfig']
        vslot_map = common.build_vslot_map(base_config)
        groups = common.select_groups(base_config)

        healthy = common.filter_healthy_groups(groups, base_config, vslot_map)
        assert healthy == {0x80000001}, healthy

        with patch.object(common, 'fetch_base_config_and_storage_pools', return_value=mock_config):
            cluster_info = ClusterInfo.collect_cluster_info()
            groups_info = GroupsInfo.collect_groups_info(cluster_info)

        assert groups_info.healthy_groups == {0x80000001}
        assert 0x80000002 in groups_info.unhealthy_groups
        # One group fully ready (diff 0), one group missing BSC-ready (diff -1)
        assert cluster_info.vdisks_groups_count_map[0] == 1
        assert cluster_info.vdisks_groups_count_map[-1] == 1

    def test_cluster_balance_skips_not_bsc_ready(self):
        """Balance must not relocate VDisks from groups still in ReadyStablePeriod."""
        builder = (
            BaseConfigBuilder()
            .add_node(node_id=1)
            .add_pdisk(node_id=1, pdisk_id=1001, expected_slot_count=1)
            .add_pdisk(node_id=1, pdisk_id=1002, expected_slot_count=4)
            .add_group(group_id=0x80000001, vslot_ids=[(1, 1001, 1000)], group_size_in_units=1)
            .add_group(group_id=0x80000002, vslot_ids=[(1, 1001, 1001)], group_size_in_units=1)
            # Overpopulated pdisk 1001 has two slots; only group 2 is BSC-ready.
            .add_vslot(node_id=1, pdisk_id=1001, vslot_id=1000, group_id=0x80000001, group_generation=1, ready=False)
            .add_vslot(node_id=1, pdisk_id=1001, vslot_id=1001, group_id=0x80000002, group_generation=1)
            .add_storage_pool(name='test-pool', erasure_species='none', kind='hdd')
        )

        base_config = builder.build()
        # Fake handler would succeed for either group; balance must only pick the BSC-ready one.
        fake_grpc_handler = FakeReassignGroupDiskHandler(
            {
                0x80000001: (1, 1002, 1000),
                0x80000002: (1, 1002, 1001),
            },
            base_config,
        )
        return self._trace(
            '--verbose', 'cluster', 'balance',
            '--only-from-overpopulated-pdisks',
            '--storage-pool=test-pool',
            '--max-iterations=1',
            '--waiting-time=0',
            with_grpc_calls=True,
            mock_base_config=base_config,
            fake_grpc_handler=fake_grpc_handler,
        )
