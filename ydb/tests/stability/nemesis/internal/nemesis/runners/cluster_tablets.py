# Copied and adapted from ydb/tests/tools/nemesis/library/tablet.py (no tools.nemesis imports).

from __future__ import annotations

import logging
import random
from typing import Optional

import grpc

from ydb.core.protos.node_whiteboard_pb2 import TTabletStateInfo
from ydb.tests.library.clients.kikimr_client import kikimr_client_factory
from ydb.tests.library.common.msgbus_types import MessageBusStatus
from ydb.tests.library.common.types import TabletTypes

from ydb.tests.stability.nemesis.internal.nemesis.cluster_context import require_external_cluster
from ydb.tests.stability.nemesis.internal.nemesis.monitored_actor import MonitoredAgentActor, NEMESIS_EXECUTION_LOGGER


def list_active_tablets(client, tablet_type):
    # Splits and merges can change tablet IDs between injections.
    response = client.tablet_state(tablet_type)
    if response.Status != MessageBusStatus.MSTATUS_OK:
        raise RuntimeError(f"Cannot list {tablet_type} tablets: {response.ErrorReason}")
    # Alive=True excludes only Dead. Hive also reports deleted tablets as leaders.
    return [
        info for info in response.TabletStateInfo
        if info.Leader and info.State == TTabletStateInfo.Active
    ]


def choose_tablet(candidates, tablet_type):
    if not candidates:
        raise RuntimeError(f"No active {tablet_type} leaders found in the cluster")
    return random.choice(candidates)


def restart_tablet(client, tablet):
    logging.getLogger(NEMESIS_EXECUTION_LOGGER).info(
        "Restarting tablet_id=%s host=%s generation=%s", tablet.TabletId, tablet.Host, tablet.Generation
    )
    client.tablet_kill(tablet.TabletId, assert_success=True)


class _ClusterTabletNemesis(MonitoredAgentActor):
    _tablet_type: TabletTypes

    def __init__(self) -> None:
        super().__init__(scope="tablets")
        self._client = None
        self._first_lookup = True
        self._cached_tablets = []

    def _grpc_client(self):
        if self._client is None:
            n = require_external_cluster().nodes[1]
            # Only the initial lookup may wait for cluster startup. Later refreshes
            # must not hold up agent shutdown, even if the first lookup failed.
            if self._first_lookup:
                self._first_lookup = False
                return kikimr_client_factory(n.host, n.grpc_port, retry_count=10)
            self._client = kikimr_client_factory(n.host, n.grpc_port, retry_count=1)
        return self._client

    def _choose_tablet(self, client):
        try:
            # A successful empty result invalidates all previously cached targets.
            self._cached_tablets = list_active_tablets(client, self._tablet_type)
        except (grpc.RpcError, RuntimeError) as error:
            if not self._cached_tablets:
                raise
            self._logger.warning("Cannot refresh %s tablets, using cached leaders: %s", self._tablet_type, error)
        return choose_tablet(self._cached_tablets, self._tablet_type)


class ClusterKillTabletByTypeNemesis(_ClusterTabletNemesis):
    """Kill one random tablet of ``_tablet_type`` (tablet_state + tablet_kill)."""

    def inject_fault(self, payload=None) -> None:
        client = self._grpc_client()
        tablet = self._choose_tablet(client)
        restart_tablet(client, tablet)
        self.on_success_inject_fault()

    def extract_fault(self, payload=None) -> None:
        del payload
        self._logger.info("extract_fault (no-op recovery) %s", self.__class__.__name__)
        self.on_success_extract_fault()


class ClusterKillCoordinatorNemesis(ClusterKillTabletByTypeNemesis):
    """Kill FLAT_TX_COORDINATOR tablet."""

    _tablet_type = TabletTypes.FLAT_TX_COORDINATOR


class ClusterKillMediatorNemesis(ClusterKillTabletByTypeNemesis):
    _tablet_type = TabletTypes.TX_MEDIATOR


class ClusterKillDataShardNemesis(ClusterKillTabletByTypeNemesis):
    _tablet_type = TabletTypes.FLAT_DATASHARD


class ClusterKillHiveNemesis(ClusterKillTabletByTypeNemesis):
    _tablet_type = TabletTypes.FLAT_HIVE


class ClusterKillBsControllerNemesis(ClusterKillTabletByTypeNemesis):
    _tablet_type = TabletTypes.FLAT_BS_CONTROLLER


class ClusterKillSchemeShardNemesis(ClusterKillTabletByTypeNemesis):
    _tablet_type = TabletTypes.FLAT_SCHEMESHARD


class ClusterKillPersQueueNemesis(ClusterKillTabletByTypeNemesis):
    _tablet_type = TabletTypes.PERSQUEUE


class ClusterKillKeyValueNemesis(ClusterKillTabletByTypeNemesis):
    _tablet_type = TabletTypes.KEYVALUEFLAT


class ClusterKillTxAllocatorNemesis(ClusterKillTabletByTypeNemesis):
    _tablet_type = TabletTypes.TX_ALLOCATOR


class ClusterKillNodeBrokerNemesis(ClusterKillTabletByTypeNemesis):
    _tablet_type = TabletTypes.NODE_BROKER


class ClusterKillTenantSlotBrokerNemesis(ClusterKillTabletByTypeNemesis):
    _tablet_type = TabletTypes.TENANT_SLOT_BROKER


class ClusterKillBlockstoreVolumeNemesis(ClusterKillTabletByTypeNemesis):
    _tablet_type = TabletTypes.BLOCKSTORE_VOLUME


class ClusterKillBlockstorePartitionNemesis(ClusterKillTabletByTypeNemesis):
    _tablet_type = TabletTypes.BLOCKSTORE_PARTITION


class ClusterChangeTabletGroupNemesis(_ClusterTabletNemesis):
    """change_tablet_group for one tablet id (after tablet_state)."""

    def __init__(self, tablet_type: TabletTypes, channels: tuple = ()) -> None:
        super().__init__()
        self._tablet_type = tablet_type
        self._channels = channels
        self._hive = None

    def _hive_client(self):
        if self._hive is None:
            cluster = require_external_cluster()
            from ydb.tests.library.clients.kikimr_http_client import HiveClient

            n = cluster.nodes[1]
            self._hive = HiveClient(n.host, n.mon_port)
        return self._hive

    def inject_fault(self, payload=None) -> None:
        tablet = self._choose_tablet(self._grpc_client())
        self._hive_client().change_tablet_group(tablet.TabletId, channels=self._channels)
        self.on_success_inject_fault()

    def extract_fault(self, payload=None) -> None:
        del payload
        self.on_success_extract_fault()


class ClusterBulkChangeTabletGroupNemesis(MonitoredAgentActor):
    """change_tablet_group_by_tablet_type."""

    def __init__(self, tablet_type: TabletTypes, *, percent: Optional[int] = None, channels: tuple = ()) -> None:
        super().__init__(scope="tablets")
        self._tablet_type = tablet_type
        self._percent = percent
        self._channels = channels
        self._hive = None

    def _hive_client(self):
        if self._hive is None:
            cluster = require_external_cluster()
            from ydb.tests.library.clients.kikimr_http_client import HiveClient

            n = cluster.nodes[1]
            self._hive = HiveClient(n.host, n.mon_port)
        return self._hive

    def inject_fault(self, payload=None) -> None:
        del payload
        try:
            self._hive_client().change_tablet_group_by_tablet_type(
                self._tablet_type, percent=self._percent, channels=self._channels
            )
            self.on_success_inject_fault()
        except Exception as e:
            self._logger.error("bulk change tablet group failed: %s", e)
            raise

    def extract_fault(self, payload=None) -> None:
        del payload
        self.on_success_extract_fault()
