import json
import logging
import os
import subprocess
import time
from contextlib import closing

import grpc
import requests
from google.protobuf.json_format import ParseDict

from ydb.core.protos import blobstorage_base3_pb2 as bs
from ydb.core.protos import blobstorage_distributed_config_pb2 as distconf
from ydb.core.protos import msgbus_pb2
from ydb.public.api.grpc.draft import ydb_distributed_storage_v1_pb2_grpc as storage_grpc
from ydb.public.api.protos.draft import ydb_distributed_storage_pb2 as storage
from ydb.public.api.protos.ydb_status_codes_pb2 import StatusIds
from ydb.tests.library.clients.kikimr_client import KiKiMRMessageBusClient
from ydb.tests.library.common.types import Erasure, TabletTypes
from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator
from ydb.tests.library.harness.kikimr_runner import KiKiMR
from ydb.tests.library.harness.util import LogLevels


class FileBackedCluster(KiKiMR):
    def _bootstrap_cluster(self, self_assembly_uuid="test-cluster", timeout=120, interval=2):
        # Formatting and starting nine persistent PDisks can outlast the harness's 30-second bootstrap timeout.
        return super()._bootstrap_cluster(self_assembly_uuid, timeout, interval)


def eventually(check, timeout=120):
    deadline = time.monotonic() + timeout
    while True:
        try:
            return check()
        except (AssertionError, grpc.RpcError, requests.RequestException, subprocess.TimeoutExpired):
            if time.monotonic() >= deadline:
                raise
            time.sleep(1)


def excluded(policy):
    return {entry.Name for entry in policy.DataCenter if entry.State == bs.TDataCenterState.EXCLUDED}


def read_distconf(node):
    response = requests.post(
        f'http://{node.host}:{node.mon_port}/actors/nodewarden?page=distconf',
        json={'QueryConfig': {'RequireFresh': True}}, timeout=5,
    )
    response.raise_for_status()
    reply = ParseDict(response.json(), distconf.TEvNodeConfigInvokeOnRootResult())
    assert reply.HasField('QueryConfig') and reply.QueryConfig.Fresh, reply.ErrorReason
    return reply.QueryConfig.Config


def read_bsc(node):
    with closing(KiKiMRMessageBusClient(node.host, node.grpc_port, retry_count=1, timeout=4)) as client:
        request = msgbus_pb2.TBlobStorageConfigRequest(Domain=1)
        request.Request.Command.add().QueryBaseConfig.SetInParent()
        return client.send(request, 'BlobStorageConfig').BlobStorageConfigResponse


def check_state(node, failed, group_states):
    config = read_distconf(node)
    assert excluded(config.DataCenterStates) == failed, config.DataCenterStates
    static, = config.BlobStorageConfig.ServiceSet.Groups
    assert static.Mirror3dcState in group_states, bs.TGroupState.EState.Name(static.Mirror3dcState)
    response = read_bsc(node)
    assert response.Success and response.Status[0].Success, response.ErrorDescription
    assert excluded(response.AppliedDataCenterStates) == failed, response.AppliedDataCenterStates
    groups = {group.GroupId: group for group in response.Status[0].BaseConfig.Group}
    assert len(groups) >= 2 and 0 in groups, list(groups)
    assert groups[0].GroupGeneration == static.GroupGeneration
    for group_id, group in groups.items():
        assert group.ErasureSpecies == 'mirror-3-dc'
        assert {realm.DataCenter for realm in group.FailRealms if realm.State == bs.TDataCenterState.EXCLUDED} == failed
        if group_id:
            assert group.Mirror3dcState in group_states, bs.TGroupState.EState.Name(group.Mirror3dcState)
    return {group_id: group.GroupGeneration for group_id, group in groups.items()}


def wait_for_survivor_quorum(nodes):
    snapshots = {}
    for node in nodes:
        url = f'http://{node.host}:{node.mon_port}'
        response = requests.get(f'{url}/actors/nodewarden?page=distconf&json=1', timeout=5)
        response.raise_for_status()
        state = response.json()
        response = requests.get(f'{url}/viewer/json/pdiskinfo', params={'node_id': '.', 'enums': 'true'}, timeout=5)
        response.raise_for_status()
        disks = {disk['PDiskId']: disk.get('State') for disk in response.json().get('PDiskStateInfo', [])}
        members = {item['node_id']['node_id'] for item in state['all_bound_nodes']} | {node.node_id}
        snapshots[node.node_id] = (members, disks)
    logging.info('Distconf subtree members and PDisk states on surviving nodes: %s', snapshots)
    expected = snapshots.keys()
    assert any(members == expected for members, _ in snapshots.values()), snapshots
    assert all(disks and all(status == 'Normal' for status in disks.values()) for _, disks in snapshots.values()), snapshots


def set_status(node, dc, status):
    request = storage.ChangeDataCenterStateRequest(datacenter_name=dc, operational_status=status)
    with grpc.insecure_channel(node.endpoint) as channel:
        stub = storage_grpc.DistributedStorageServiceStub(channel)
        operation = stub.ChangeDataCenterState(request, timeout=180, metadata=(('x-ydb-auth-ticket', 'root@builtin'),)).operation
    assert operation.ready and operation.status == StatusIds.SUCCESS, operation


def bsc_data_center(data_centers):
    tablet_id = TabletTypes.FLAT_BS_CONTROLLER.tablet_id_for(0)
    for dc, nodes in data_centers.items():
        for node in nodes:
            response = requests.get(
                f'http://{node.host}:{node.mon_port}/viewer/json/tabletinfo',
                params={'node_id': '.', 'enums': 'true', 'filter': f'(TabletId={tablet_id})'}, timeout=5,
            )
            response.raise_for_status()
            if any(int(t['TabletId']) == tablet_id and t['State'] == 'Active' and not int(t.get('FollowerId', 0))
                   for t in response.json().get('TabletStateInfo', [])):
                return dc
    raise AssertionError('No active BSController on the surviving nodes')


def run_failover(cold_restart):
    cfg = KikimrConfigGenerator(
        erasure=Erasure.MIRROR_3_DC, nodes=9, simple_config=True, use_self_management=True,
        use_config_store=True, separate_node_configs=True, use_in_memory_pdisks=not cold_restart,
        dynamic_storage_pools=[dict(name='mirror3dc', kind='hdd', pdisk_user_kind=0, num_groups=1)],
        extra_grpc_services=['config', 'distributed_storage'],
        additional_log_configs={'BS_NODE': LogLevels.INFO, 'BS_CONTROLLER': LogLevels.INFO},
    )
    # Nine file-backed PDisks may share one rotational device. Keep background coordinator
    # ticks from saturating it while the system tablets recover.
    cfg.yaml_config.setdefault('immediate_controls_config', {}).setdefault('coordinator_controls', {})['min_plan_resolution_ms'] = 500
    hosts = cfg.yaml_config['hosts']
    for i, host in enumerate(hosts, start=1):
        host['location']['rack'] = f'rack-{i}'

    def sql(node, statement):
        command = [cfg.get_ydb_cli_path(), '-e', f'grpc://{node.endpoint}', '-d', '/Root', '--no-discovery',
                   'sql', '-s', statement, '--format', 'json-unicode-array']
        result = subprocess.run(command, env=dict(os.environ, YDB_TOKEN='root@builtin'),
                                capture_output=True, text=True, timeout=15)
        assert result.returncode == 0, (statement, result.stderr, result.stdout)
        return result.stdout.strip()

    cluster = FileBackedCluster(configurator=cfg) if cold_restart else KiKiMR(configurator=cfg)
    cluster.start()
    try:
        by_dc = {}
        for node_id, host in enumerate(hosts, start=1):
            by_dc.setdefault(host['location']['data_center'], []).append(cluster.nodes[node_id])
        assert sorted(map(len, by_dc.values())) == [3, 3, 3]
        first_lost = sorted(by_dc)[-1]
        first_nodes = by_dc.pop(first_lost)
        entry = next(iter(by_dc.values()))[0]

        status = storage.ChangeDataCenterStateRequest
        normal = {bs.TGroupState.NORMAL}
        two_dc = {bs.TGroupState.DC_FAILURE_INV1, bs.TGroupState.DC_FAILURE_INV2}
        solo = {bs.TGroupState.DC_SOLO_INV1, bs.TGroupState.DC_SOLO_INV2}
        eventually(lambda: check_state(entry, set(), normal))
        sql(entry, 'CREATE TABLE failover_marker (k Uint64, v Utf8, PRIMARY KEY (k))')
        sql(entry, "UPSERT INTO failover_marker (k,v) VALUES (1u, 'before'u)")
        for node in first_nodes:
            node.force_stop()
        # If the first DC hosted the root, let the two remaining DCs elect its successor.
        eventually(lambda: read_distconf(entry))
        set_status(entry, first_lost, status.FAILED)
        eventually(lambda: check_state(entry, {first_lost}, two_dc), timeout=200)

        # Lose the data center currently hosting BSC. The second command must be
        # able to reach distconf while the controller cannot boot on the old layout.
        second_lost = eventually(lambda: bsc_data_center(by_dc))
        second_nodes = by_dc.pop(second_lost)
        assert len(by_dc) == 1
        surviving_nodes = next(iter(by_dc.values()))
        entry = surviving_nodes[0]
        for node in second_nodes:
            node.force_stop()

        def check_bsc_unavailable():
            try:
                reply = read_bsc(entry)
            except grpc.RpcError:
                return
            assert not reply.Success, 'BSC still answers with the second data center down'

        eventually(check_bsc_unavailable)
        # Re-enter through a process without a cached root database description.
        if cold_restart:
            entry.force_stop()
            entry.start()

        eventually(lambda: wait_for_survivor_quorum(surviving_nodes))
        set_status(entry, second_lost, status.FAILED)
        failed = {first_lost, second_lost}
        generations = eventually(lambda: check_state(entry, failed, solo))
        set_status(entry, second_lost, status.FAILED)
        assert check_state(entry, failed, solo) == generations
        read = 'SELECT v FROM failover_marker ORDER BY k'

        def check_rows(*expected, node=entry):
            rows = json.loads(sql(node, read))
            assert rows == [{'v': value} for value in expected], rows

        eventually(lambda: check_rows('before'))
        sql(entry, "UPSERT INTO failover_marker (k,v) VALUES (2u, 'after'u)")

        if not cold_restart:
            check_rows('before', 'after')
            return

        for node in surviving_nodes:
            node.force_stop()
        for node in surviving_nodes:
            node.start()
        eventually(lambda: check_state(entry, failed, solo))
        eventually(lambda: check_rows('before', 'after'))

        # Returning nodes must learn the solo policy before voting again. Keep the first DC down.
        for node in second_nodes:
            node.start()
        eventually(lambda: wait_for_survivor_quorum(surviving_nodes + second_nodes))
        check_state(entry, failed, solo)
        set_status(entry, second_lost, status.WORKING)
        rejoined = eventually(lambda: check_state(entry, {first_lost}, two_dc), timeout=200)
        eventually(lambda: check_rows('before', 'after', node=second_nodes[0]))
        set_status(entry, second_lost, status.WORKING)
        assert check_state(entry, {first_lost}, two_dc) == rejoined
    finally:
        cluster.stop()


def test_mirror3dc_failover_with_one_surviving_data_center():
    run_failover(cold_restart=False)


def test_mirror3dc_failover_with_cold_restart_and_rejoin():
    run_failover(cold_restart=True)
