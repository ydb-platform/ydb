#!/usr/bin/env python
# -*- coding: utf-8 -*-

import json
import logging
import os
import time
from types import SimpleNamespace
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import pytest

from ydb.core.protos import msgbus_pb2
from ydb.public.api.protos.ydb_status_codes_pb2 import StatusIds
from ydb.tests.library.clients.kikimr_http_client import SwaggerClient
from ydb.tests.library.common.types import Erasure
from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator
from ydb.tests.library.harness.kikimr_runner import KiKiMR
from ydb.tests.library.kv.helpers import create_kv_tablets_and_wait_for_start


MIB = 1 << 20
VALUE_SIZE = 4 << 20
PARTITIONS = 8
DATA_PER_PARTITION = 768 * MIB
REPLICATION_RATE = 8 * MIB
REPLICATION_QUANTUM = 384 * MIB

logger = logging.getLogger(__name__)


@pytest.fixture(scope="function")
def cluster():
    configurator = KikimrConfigGenerator(
        erasure=Erasure.BLOCK_4_2,
        # Two 4+2 block groups occupy at most 16 nodes. Two additional nodes guarantee a spare even when node 1, which
        # hosts the control endpoint used throughout the test, is the other node outside both groups.
        nodes=18,
        tiny_mode=True,
        dynamic_storage_pools=[{
            "name": "dynamic_storage_pool:1",
            "kind": "hdd",
            "pdisk_user_kind": 0,
            "num_groups": 2,
        }],
        extra_feature_flags=["enable_repl_token_priority"],
    )
    instance = KiKiMR(configurator=configurator)
    instance.start()
    try:
        yield instance
    finally:
        instance.stop()


class SlotIdView:
    def __init__(self, node_id, pdisk_id, vslot_id):
        self.node_id = node_id
        self.pdisk_id = pdisk_id
        self.vslot_id = vslot_id

    def CopyFrom(self, other):
        self.node_id = other.node_id
        self.pdisk_id = other.pdisk_id
        self.vslot_id = other.vslot_id


class VDiskView:
    def __init__(self, vslot):
        self.id = SimpleNamespace(
            group_id=vslot.GroupId,
            group_generation=vslot.GroupGeneration,
            fail_realm_idx=vslot.FailRealmIdx,
            fail_domain_idx=vslot.FailDomainIdx,
            vdisk_idx=vslot.VDiskIdx,
        )
        self.slot_id = SlotIdView(vslot.VSlotId.NodeId, vslot.VSlotId.PDiskId, vslot.VSlotId.VSlotId)
        self.allocated_size = vslot.AllocatedSize
        self.ready = vslot.Ready


def query_base_config(cluster):
    request = msgbus_pb2.TBlobStorageConfigRequest(Domain=1)
    request.Request.Rollback = True
    request.Request.Command.add().QueryBaseConfig.SetInParent()
    response = cluster.client.send(request, "BlobStorageConfig")
    assert response.Status == 1, response
    config_response = response.BlobStorageConfigResponse
    assert len(config_response.Status) == 1, config_response
    assert config_response.Status[0].Success, config_response.Status[0]
    return config_response.Status[0].BaseConfig


def stream_vdisks(cluster):
    base_config = query_base_config(cluster)
    group_ids = {
        group.GroupId
        for group in base_config.Group
        if group.BoxId == 1 and group.StoragePoolId == 1 and not group.HasField("VirtualGroupInfo")
    }
    return [VDiskView(vslot) for vslot in base_config.VSlot if vslot.GroupId in group_ids]


def wait_for_initial_vdisks(cluster, timeout=240):
    deadline = time.monotonic() + timeout
    expected = 2 * Erasure.BLOCK_4_2.min_fail_domains
    while time.monotonic() < deadline:
        vdisks = stream_vdisks(cluster)
        if len(vdisks) == expected and all(vdisk.ready for vdisk in vdisks):
            groups = {vdisk.id.group_id for vdisk in vdisks}
            if len(groups) == 2:
                return vdisks
        time.sleep(1)
    raise TimeoutError("Two dynamic groups did not become ready within %s seconds" % timeout)


def group_vdisks(vdisks):
    result = {}
    for vdisk in vdisks:
        result.setdefault(vdisk.id.group_id, []).append(vdisk)
    return result


def choose_sources_and_urgent_only_node(groups, target_node_id):
    # Calculate membership after both source slots have been moved to the common target. The node stopped to make the
    # urgent group -2 must be absent from the regular group's new membership and must not host its old source VDisk,
    # which remains the preferred donor for regular replication after the reassignment.
    candidates = []
    for regular_id, regular in groups.items():
        for urgent_id, urgent in groups.items():
            if regular_id == urgent_id:
                continue
            for regular_source in sorted(regular, key=lambda item: item.allocated_size, reverse=True):
                regular_donor_node = regular_source.slot_id.node_id
                regular_nodes = {vdisk.slot_id.node_id for vdisk in regular}
                regular_nodes.discard(regular_source.slot_id.node_id)
                regular_nodes.add(target_node_id)
                for urgent_source in sorted(urgent, key=lambda item: item.allocated_size, reverse=True):
                    urgent_nodes = {vdisk.slot_id.node_id for vdisk in urgent}
                    urgent_nodes.discard(urgent_source.slot_id.node_id)
                    urgent_nodes.add(target_node_id)
                    urgent_only_nodes = sorted(
                        urgent_nodes - regular_nodes - {1, target_node_id, regular_donor_node}
                    )
                    if urgent_only_nodes:
                        candidates.append((regular_source, urgent_source, urgent_only_nodes[0]))
    assert candidates, (
        "The reassigned groups need a non-control node exclusive to the urgent group and independent of the regular "
        "replication donor"
    )
    return max(candidates, key=lambda item: (item[0].allocated_size, item[1].allocated_size))


def test_identical_placement_does_not_use_regular_donor_as_failure_node():
    def make_vdisk(group_id, node_id):
        return SimpleNamespace(
            id=SimpleNamespace(group_id=group_id, group_generation=1),
            slot_id=SlotIdView(node_id, 1, 1),
            allocated_size=node_id,
        )

    groups = {
        group_id: [make_vdisk(group_id, node_id) for node_id in range(2, 10)]
        for group_id in (1, 2)
    }
    with pytest.raises(AssertionError, match="independent of the regular replication donor"):
        choose_sources_and_urgent_only_node(groups, target_node_id=10)


def find_spare_pdisks(cluster, groups):
    occupied_nodes = {
        vdisk.slot_id.node_id
        for vdisks in groups.values()
        for vdisk in vdisks
    }
    base_config = query_base_config(cluster)
    candidates = sorted(
        (pdisk.NodeId, pdisk.PDiskId)
        for pdisk in base_config.PDisk
        if pdisk.NodeId not in occupied_nodes and pdisk.NodeId != 1
    )
    assert candidates, "The test needs a spare PDisk outside both dynamic groups"
    return candidates


def make_group_placement_independent(cluster, groups, placement_pdisk):
    # Identically placed groups cannot provide an urgent-only failure node without stopping the regular donor. Move one
    # VDisk to a spare before writing the large test dataset; the moved slot then supplies an independent failure node.
    group = groups[sorted(groups)[-1]]
    source = min(group, key=lambda vdisk: vdisk.slot_id.node_id)
    source.slot_id.CopyFrom(reassign_vdisk(cluster, source, placement_pdisk))
    wait_for_all_ready(cluster, {vdisk_location(source)})
    return group_vdisks(wait_for_initial_vdisks(cluster))


def reassign_vdisk(cluster, vdisk, target_pdisk):
    current = next(
        item for item in query_base_config(cluster).VSlot
        if (
            item.GroupId,
            item.FailRealmIdx,
            item.FailDomainIdx,
            item.VDiskIdx,
        ) == vdisk_position(vdisk)
    )
    request = msgbus_pb2.TBlobStorageConfigRequest(Domain=1)
    command = request.Request.Command.add().ReassignGroupDisk
    command.GroupId = current.GroupId
    command.GroupGeneration = current.GroupGeneration
    command.FailRealmIdx = current.FailRealmIdx
    command.FailDomainIdx = current.FailDomainIdx
    command.VDiskIdx = current.VDiskIdx
    command.TargetPDiskId.NodeId = target_pdisk[0]
    command.TargetPDiskId.PDiskId = target_pdisk[1]
    response = cluster.client.send(request, "BlobStorageConfig")
    assert response.Status == 1, response
    config_response = response.BlobStorageConfigResponse
    assert len(config_response.Status) == 1, config_response
    assert config_response.Status[0].Success, config_response.Status[0]
    assert config_response.Success, config_response

    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        for item in query_base_config(cluster).VSlot:
            if (
                (item.GroupId, item.FailRealmIdx, item.FailDomainIdx, item.VDiskIdx) == vdisk_position(vdisk)
                and (item.VSlotId.NodeId, item.VSlotId.PDiskId) == target_pdisk
            ):
                vdisk.id.group_generation = item.GroupGeneration
                return SlotIdView(item.VSlotId.NodeId, item.VSlotId.PDiskId, item.VSlotId.VSlotId)
        time.sleep(1)
    raise TimeoutError("Reassigned VDisk did not appear on PDisk %s" % (target_pdisk,))


def set_replication_rate(node, value):
    url = "http://{}:{}/actors/icb".format(node.host, node.mon_port)
    name = "VDiskControls.ReplTotalRequestBytesPerSecond"
    data = urlencode({name: value}).encode("ascii")
    with urlopen(Request(url, data=data, method="POST"), timeout=30) as response:
        assert response.status == 200
        body = response.read().decode("utf-8")
    assert "name='{}' type='text' value='{}'".format(name, value) in body


def write_test_data(cluster, table_path):
    node = cluster.nodes[1]
    swagger = SwaggerClient(node.host, node.mon_port)
    create_kv_tablets_and_wait_for_start(
        cluster.client,
        cluster.kv_client,
        swagger,
        number_of_tablets=PARTITIONS,
        path=table_path,
        timeout_seconds=180,
    )
    value = os.urandom(VALUE_SIZE)
    keys_per_partition = DATA_PER_PARTITION // VALUE_SIZE
    for partition_id in range(PARTITIONS):
        keys = ["p%02d-key-%06d" % (partition_id, index) for index in range(keys_per_partition)]
        for key in keys:
            response = cluster.kv_client.kv_write(
                table_path,
                partition_id=partition_id,
                key=key,
                value=value,
            )
            assert response.operation.status == StatusIds.SUCCESS, response
    return value


def read_vdisk_info(node):
    url = "http://{}:{}/viewer/vdiskinfo?fields_required=all&enums=true".format(
        node.host, node.mon_port
    )
    with urlopen(url, timeout=30) as response:
        return json.load(response).get("VDiskStateInfo", [])


def vdisk_position(vdisk):
    return (
        vdisk.id.group_id,
        vdisk.id.fail_realm_idx,
        vdisk.id.fail_domain_idx,
        vdisk.id.vdisk_idx,
    )


def vdisk_location(vdisk):
    return vdisk_position(vdisk) + (
        vdisk.slot_id.node_id,
        vdisk.slot_id.pdisk_id,
        vdisk.slot_id.vslot_id,
    )


def find_vdisk(info, vdisk):
    expected_position = vdisk_position(vdisk)
    expected_slot = (
        vdisk.slot_id.node_id,
        vdisk.slot_id.pdisk_id,
        vdisk.slot_id.vslot_id,
    )
    for item in info:
        vdisk_id = item.get("VDiskId", {})
        actual_position = (
            vdisk_id.get("GroupID"),
            vdisk_id.get("Ring", 0),
            vdisk_id.get("Domain", 0),
            vdisk_id.get("VDisk", 0),
        )
        actual_slot = (
            item.get("NodeId"),
            item.get("PDiskId"),
            item.get("VDiskSlotId"),
        )
        if actual_position == expected_position and actual_slot == expected_slot:
            return item
    return None


def replication_status(vdisk):
    status = vdisk.get("DetailedReplicationStatus")
    return {
        0: "Replicated",
        1: "WaitingForToken",
        2: "InProgress",
        3: "PhantomsOnly",
    }.get(status, status)


def allocated_size(vdisk):
    return int(vdisk.get("AllocatedSize", 0))


def read_repl_token_counters(node, vdisk):
    url = "http://{}:{}/counters/json".format(node.host, node.mon_port)
    with urlopen(url, timeout=30) as response:
        counters = json.load(response)
    result = {}
    group_id = str(vdisk.id.group_id)
    for sensor in counters.get("sensors", []):
        labels = sensor.get("labels", {})
        name = labels.get("sensor")
        if (
            labels.get("group") == group_id
            and labels.get("subsystem") == "repl"
            and name in {
                "ReplIsHoldingToken",
                "ReplIsWaitingForToken",
                "ReplTokenGrants",
                "ReplTokenPreemptions",
            }
        ):
            result[name] = int(sensor.get("value", 0))
    return result


def wait_for_token_state(node, regular_vdisk, urgent_vdisk, predicate, description, timeout=300):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            regular = read_repl_token_counters(node, regular_vdisk)
            urgent = read_repl_token_counters(node, urgent_vdisk)
            last = regular, urgent
            if predicate(regular, urgent):
                logger.info("Reached %s: regular=%s urgent=%s", description, regular, urgent)
                return regular, urgent
        except (OSError, TimeoutError, ConnectionError):
            pass
        time.sleep(0.25)
    raise TimeoutError("Did not reach %s within %s seconds; last counters: %s" % (description, timeout, last))


def wait_for_target_states(node, regular_vdisk, urgent_vdisk, predicate, description, timeout=300):
    deadline = time.monotonic() + timeout
    last = None
    last_statuses = None
    while time.monotonic() < deadline:
        try:
            info = read_vdisk_info(node)
        except (OSError, TimeoutError, ConnectionError):
            time.sleep(1)
            continue
        regular = find_vdisk(info, regular_vdisk)
        urgent = find_vdisk(info, urgent_vdisk)
        last = regular, urgent
        if regular and urgent:
            statuses = (
                regular.get("Replicated", False),
                replication_status(regular),
                regular.get("ReplicationProgress"),
                allocated_size(regular),
                urgent.get("Replicated", False),
                replication_status(urgent),
                urgent.get("ReplicationProgress"),
                allocated_size(urgent),
            )
            if statuses != last_statuses:
                logger.info("Replication states: regular=%s urgent=%s", statuses[:4], statuses[4:])
                last_statuses = statuses
        if regular and urgent and predicate(regular, urgent):
            logger.info("Reached %s: regular=%s urgent=%s", description, regular, urgent)
            return regular, urgent
        time.sleep(1)
    raise TimeoutError("Did not reach %s within %s seconds; last states: %s" % (description, timeout, last))


def wait_for_target_state(node, vdisk, predicate, description, timeout=300):
    deadline = time.monotonic() + timeout
    last = None
    last_status = None
    while time.monotonic() < deadline:
        try:
            item = find_vdisk(read_vdisk_info(node), vdisk)
        except (OSError, TimeoutError, ConnectionError):
            time.sleep(1)
            continue
        last = item
        if item:
            status = (
                item.get("Replicated", False),
                replication_status(item),
                item.get("ReplicationProgress"),
                allocated_size(item),
            )
            if status != last_status:
                logger.info("Replication state: %s", status)
                last_status = status
        if item and predicate(item):
            logger.info("Reached %s: %s", description, item)
            return item
        time.sleep(1)
    raise TimeoutError("Did not reach %s within %s seconds; last state: %s" % (description, timeout, last))


def wait_for_all_ready(cluster, locations, timeout=300):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        ready_locations = {
            vdisk_location(vdisk)
            for vdisk in stream_vdisks(cluster)
            if vdisk.ready
        }
        if locations <= ready_locations:
            return
        time.sleep(1)
    raise TimeoutError("Reassigned VDisks did not finish replication within %s seconds" % timeout)


def test_more_degraded_group_preempts_replication_on_shared_pdisk(cluster):
    # End-to-end contract: first observe a real regular VDisk scheduler holding the shared-PDisk token. Then queue a
    # second scheduler and make its group -2. The urgent scheduler must preempt the still-active regular scheduler at a
    # quantum boundary; merely granting an initially free token to the urgent scheduler is not sufficient.
    table_path = "/Root/replication-token-priority"

    initial_vdisks = wait_for_initial_vdisks(cluster)
    groups = group_vdisks(initial_vdisks)
    spare_pdisks = find_spare_pdisks(cluster, groups)
    target_pdisk = spare_pdisks[0]
    try:
        choose_sources_and_urgent_only_node(groups, target_pdisk[0])
    except AssertionError:
        assert len(spare_pdisks) >= 2, "Identical placement requires separate placement and target PDisks"
        groups = make_group_placement_independent(cluster, groups, spare_pdisks[0])
        target_pdisk = spare_pdisks[1]

    # Normalize placement before writing the large dataset so that a preparatory reassignment remains cheap.
    value = write_test_data(cluster, table_path)
    groups = group_vdisks(wait_for_initial_vdisks(cluster))
    regular_source, urgent_source, urgent_only_node_id = choose_sources_and_urgent_only_node(
        groups, target_pdisk[0]
    )
    # Yield is cooperative at the 384 MiB production quantum boundary. Leave room for PDisk chunk overhead so
    # the regular VDisk has another quantum to run after the handoff.
    assert regular_source.allocated_size >= REPLICATION_QUANTUM + 128 * MIB
    assert urgent_source.allocated_size >= 32 * MIB

    target_node = cluster.nodes[target_pdisk[0]]
    set_replication_rate(target_node, REPLICATION_RATE)
    urgent_only_node = cluster.nodes[urgent_only_node_id]
    urgent_only_stopped = False
    try:
        regular_source.slot_id.CopyFrom(reassign_vdisk(cluster, regular_source, target_pdisk))
        wait_for_target_state(
            target_node,
            regular_source,
            lambda regular: (
                not regular.get("Replicated", False)
                and replication_status(regular) == "InProgress"
            ),
            "regular replication holding the token before urgent replication is queued",
        )

        urgent_source.slot_id.CopyFrom(reassign_vdisk(cluster, urgent_source, target_pdisk))
        wait_for_target_states(
            target_node,
            regular_source,
            urgent_source,
            lambda regular, urgent: (
                not regular.get("Replicated", False)
                and replication_status(regular) == "InProgress"
                and not urgent.get("Replicated", False)
                and replication_status(urgent) == "WaitingForToken"
            ),
            "regular replication holding the token while equally urgent replication waits",
        )
        regular_counters, urgent_counters = wait_for_token_state(
            target_node,
            regular_source,
            urgent_source,
            lambda regular, urgent: (
                regular.get("ReplIsHoldingToken") == 1
                and urgent.get("ReplIsWaitingForToken") == 1
            ),
            "regular token ownership and urgent broker queue registration",
        )
        regular_grants_before = regular_counters.get("ReplTokenGrants", 0)
        regular_preemptions_before = regular_counters.get("ReplTokenPreemptions", 0)
        urgent_grants_before = urgent_counters.get("ReplTokenGrants", 0)

        # Only after observing the regular holder and urgent waiter do we introduce the second failure. Therefore
        # the following handoff cannot be explained by the urgent scheduler receiving an initially free token.
        urgent_only_node.stop()
        urgent_only_stopped = True
        wait_for_token_state(
            target_node,
            regular_source,
            urgent_source,
            lambda regular, urgent: (
                regular.get("ReplTokenPreemptions", 0) > regular_preemptions_before
                and urgent.get("ReplTokenGrants", 0) > urgent_grants_before
            ),
            "regular yield request and urgent token grant",
        )
        wait_for_target_states(
            target_node,
            regular_source,
            urgent_source,
            lambda regular, urgent: urgent.get("Replicated", False),
            "urgent replication complete",
        )
        # A yield request can arrive during the final quantum, which then releases the token on completion.
        # A second grant confirms the regular VDisk still had work and reacquired the token.
        wait_for_token_state(
            target_node,
            regular_source,
            urgent_source,
            lambda regular, urgent: regular.get("ReplTokenGrants", 0) > regular_grants_before,
            "regular replication reacquired the token after the urgent grant",
        )
    finally:
        if urgent_only_stopped:
            urgent_only_node.start()

    wait_for_all_ready(cluster, {vdisk_location(source) for source in (regular_source, urgent_source)})

    for partition_id in range(PARTITIONS):
        key = "p%02d-key-%06d" % (partition_id, 0)
        response = cluster.kv_client.kv_read(table_path, partition_id=partition_id, key=key)
        assert response.operation.status == StatusIds.SUCCESS, response
        assert value in response.operation.result.value
