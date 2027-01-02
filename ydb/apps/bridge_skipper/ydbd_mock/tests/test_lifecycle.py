"""Current Bridge API lifecycle, distributed detail revisions and deterministic RPC faults."""
import asyncio
import tempfile
import unittest

import grpc

from ydb.apps.bridge_skipper.ydbd_mock.lib import health, lifecycle, model, operations
from ydb.apps.bridge_skipper.ydbd_mock.lib.cluster import PileInstance
from ydb.apps.bridge_skipper.ydbd_mock.lib.peers import InMemoryNetwork
from ydb.apps.bridge_skipper.ydbd_mock.lib.replica import Replica
from ydb.apps.bridge_skipper.ydbd_mock.lib.testkit import LiveCluster, tiny_timings, wait_until
from ydb.apps.bridge_skipper.ydbd_mock.lib.topology import Policies, Topology
from ydb.public.api.protos.draft import ydb_bridge_pb2 as bridge


class RegistryTest(unittest.TestCase):
    def test_names_keep_slots_through_reorder_drop_and_reuse(self):
        names = ["a", "b", "c", "d"]
        state = lifecycle.configure(model.initial_state(4), {"configured_piles": ["a", "b", "c"]}, names, True)
        state.per_pile[1] = model.Stored.INACTIVE
        state.per_pile[2] = model.Stored.INACTIVE
        reordered = lifecycle.configure(state, {"configured_piles": ["c", "b", "a"]}, names)
        self.assertEqual(reordered.registry, ["a", "b", "c"])
        self.assertEqual(reordered.generation, state.generation)
        dropped = lifecycle.configure(reordered, {"configured_piles": ["c", "a"]}, names)
        self.assertEqual(dropped.registry, ["a", None, "c"])
        reused = lifecycle.configure(dropped, {"configured_piles": ["d", "c", "a"]}, names)
        self.assertEqual(reused.registry, ["a", "d", "c"])
        self.assertEqual(reused.generation, state.generation)
        trimmed = lifecycle.configure(reused, {"configured_piles": ["d", "a"]}, names)
        self.assertEqual(trimmed.registry, ["a", "d"])
        self.assertEqual(trimmed.generation, state.generation + 1)
        expanded = lifecycle.configure(trimmed, {"configured_piles": ["d", "a", "b"]}, names)
        self.assertEqual(expanded.registry, ["a", "d", "b"])
        self.assertEqual(expanded.generation, trimmed.generation + 1)

    def test_remove_cannot_cancel_add_on_another_pile(self):
        names = ["a", "b", "c"]
        state = model.initial_state(3)
        state.per_pile[1] = model.Stored.INACTIVE
        state.per_pile[2] = model.Stored.DISCONNECTED
        adding = lifecycle.start(state, "add", "b", names)
        rejected = lifecycle.start(adding, "remove", "c", names)
        self.assertIsInstance(rejected, model.MockError)
        self.assertEqual(rejected.status, model.INTERNAL_ERROR)
        self.assertEqual(adding.pending_pile_operation["pile_name"], "b")
        self.assertEqual(adding.pending_pile_operation["kind"], "ADD")

    def test_stale_admin_proposal_cannot_overwrite_metadata(self):
        replica = Replica(2)
        stale = model.derive(replica.state, updates={1: model.Stored.DISCONNECTED})
        detail = model.derive_metadata(replica.state)
        detail.conversion_in_progress = True
        self.assertTrue(replica.install(detail))
        self.assertEqual(replica.try_prepare("stale", stale, 0, 1), (False, "generation"))
        fresh = model.derive(replica.state, updates={1: model.Stored.DISCONNECTED})
        self.assertEqual(replica.try_prepare("fresh", fresh, 0, 1), (True, None))
        self.assertTrue(fresh.conversion_in_progress)

    def test_conversion_identity_survives_replication_and_snapshot_copy(self):
        names = ["a"]
        legacy = model.initial_state(1).to_json()
        del legacy["conversion_id"]
        del legacy["completed_pile_operations"]
        old = model.ClusterState.from_json(legacy)
        unbridged = lifecycle.configure(old, {"bridged": False}, names)
        converted = lifecycle.start(unbridged, "convert", "", names)
        self.assertNotEqual(converted.conversion_id, old.conversion_id)
        replica = model.ClusterState.from_json(converted.to_json())
        self.assertEqual(model.derive_metadata(replica).conversion_id, converted.conversion_id)

    def test_metadata_persists_and_older_details_are_ignored(self):
        with tempfile.TemporaryDirectory() as root:
            path = root + "/replica.json"
            replica = Replica(2, path)
            detail = model.derive_metadata(replica.state)
            detail.pending_pile_operation = {"kind": "REMOVE", "pile_name": "pile2", "pile_index": 1,
                                             "operation_id": 1, "error_reason": "retrying"}
            detail.completed_pile_operations["pile1"] = "earlier"
            self.assertTrue(replica.install(detail))
            loaded = Replica(2, path)
            self.assertTrue(loaded.load())
            self.assertEqual(loaded.state, detail)
            self.assertFalse(loaded.install(model.initial_state(2)))
            self.assertEqual(loaded.state, detail)

            reloaded = Replica(2, path)
            self.assertTrue(reloaded.load())
            self.assertEqual(reloaded.state, detail)


class LifecycleGrpcTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.clusters = []

    async def asyncTearDown(self):
        for cluster in self.clusters:
            await cluster.stop()

    async def make(self, **kwargs):
        cluster = LiveCluster(timings=tiny_timings(lifecycle_delay=0.05), **kwargs)
        self.clusters.append(cluster)
        await cluster.start()
        return cluster

    async def control(self, cluster, path, body, pile="pile1"):
        status, result = await cluster.http(pile, "POST", path, body)
        self.assertEqual(status, 200, result)
        return result

    async def gates(self, cluster, **values):
        for pile in cluster.topo.pile_names:
            await self.control(cluster, "/followups", values, pile)

    async def state(self, cluster, pile="pile1"):
        response = await cluster.bridge(cluster.label(pile)).GetClusterState(bridge.GetClusterStateRequest())
        self.assertEqual(response.operation.status, model.SUCCESS, response.operation.issues)
        return operations.unpack(response.operation, bridge.GetClusterStateResult)

    async def test_self_check_ring_issues_acquire_pile_context_on_conversion(self):
        cluster = await self.make(piles=3, initial={"configured_piles": ["pile1"], "bridged": False})
        inst = cluster.inst("pile1")
        inst.node_faults[2].down = True
        node = inst.pile_info.nodes[0]
        before = health.build(inst, node)
        stub = cluster.bridge(cluster.label("pile1"))
        response = await stub.ConvertToBridge(bridge.ConvertToBridgeRequest(), timeout=2)
        self.assertEqual(response.operation.status, model.SUCCESS)
        await wait_until(lambda: not inst.state.conversion_in_progress)
        after = health.build(inst, node)

        kinds = ["STATE_STORAGE", "SCHEME_BOARD", "BOARD"]
        self.assertEqual(after.location.pile.name, "pile1")
        self.assertCountEqual([i.type for i in after.issue_log], ["PILE_" + kind for kind in kinds])
        for issue in after.issue_log:
            self.assertEqual(issue.level, 2)
            self.assertEqual(issue.location.compute.state_storage.pile.name, "pile1")
        self.assertEqual(before.self_check_result, health.SelfCheck.DEGRADED)
        self.assertEqual(before.location.pile.name, "pile1")
        self.assertCountEqual([i.type for i in before.issue_log], kinds)
        for issue in before.issue_log:
            self.assertEqual(issue.level, 1)
            self.assertFalse(issue.location.compute.state_storage.HasField("pile"))
            self.assertEqual(issue.status, health.StatusFlag.BLUE)
            self.assertEqual(issue.message, "One ring has unavailable replicas")

    async def test_unbridged_report_requires_admin_and_excludes_inventory_only_nodes(self):
        cluster = await self.make(initial={"configured_piles": ["pile1"], "bridged": False},
                                  policies=Policies(admin_token="admin", read_token="reader"))
        stub = cluster.bridge(cluster.label("pile1"))
        reader = (("x-ydb-auth-ticket", "reader"),)
        admin = (("x-ydb-auth-ticket", "admin"),)
        request = bridge.GetClusterStateRequest(include_unbridged_status=True, include_pile_connectivity=True)
        plain = await stub.GetClusterState(bridge.GetClusterStateRequest(), metadata=reader, timeout=2)
        self.assertEqual(plain.operation.status, model.NOT_FOUND)
        denied = await stub.GetClusterState(request, metadata=reader, timeout=2)
        self.assertEqual(denied.operation.status, model.UNAUTHORIZED)
        cluster.inst("pile1").node_faults[1].down = True
        response = await stub.GetClusterState(request, metadata=admin, timeout=2)
        self.assertEqual(response.operation.status, model.SUCCESS)
        result = operations.unpack(response.operation, bridge.GetClusterStateResult)
        self.assertEqual(result, bridge.GetClusterStateResult(unbridged_status=bridge.UnbridgedStatus(
            bridge_config_node_ids=[1, 3], unreported_static_node_ids=[2])))

    async def test_unbridged_report_uses_reachable_peer_observations(self):
        cluster = await self.make(initial={"bridged": False})
        inst = cluster.inst("pile1")
        cluster.inst("pile2").node_faults[0].down = True
        await inst.heartbeat_once()
        stub = cluster.bridge(cluster.label("pile1"))
        request = bridge.GetClusterStateRequest(include_unbridged_status=True)

        async def report():
            response = await stub.GetClusterState(request, timeout=2)
            self.assertEqual(response.operation.status, model.SUCCESS)
            return operations.unpack(response.operation, bridge.GetClusterStateResult).unbridged_status

        self.assertEqual(await report(), bridge.UnbridgedStatus(
            bridge_config_node_ids=[1, 2, 3, 5, 6], unreported_static_node_ids=[4]))
        inst.set_blocked([1])
        self.assertEqual(await report(), bridge.UnbridgedStatus(
            bridge_config_node_ids=[1, 2, 3], unreported_static_node_ids=[4, 5, 6]))

    async def test_unbridged_report_preserves_read_policy_and_self_management_check(self):
        cluster = await self.make(initial={"bridged": False}, policies=Policies(read_token="reader"))
        stub = cluster.bridge(cluster.label("pile1"))
        request = bridge.GetClusterStateRequest(include_unbridged_status=True)
        self.assertEqual((await stub.GetClusterState(request, timeout=2)).operation.status, model.UNAUTHORIZED)
        await self.control(cluster, "/topology", {"self_management": False})
        response = await stub.GetClusterState(request, metadata=(("x-ydb-auth-ticket", "reader"),), timeout=2)
        self.assertEqual(response.operation.status, model.UNSUPPORTED)

    async def test_unbridged_flag_does_not_require_admin_for_bridge_snapshot(self):
        cluster = await self.make(policies=Policies(admin_token="admin"))
        stub = cluster.bridge(cluster.label("pile1"))
        response = await stub.GetClusterState(bridge.GetClusterStateRequest(include_unbridged_status=True), timeout=2)
        self.assertEqual(response.operation.status, model.SUCCESS)
        result = operations.unpack(response.operation, bridge.GetClusterStateResult)
        self.assertFalse(result.HasField("unbridged_status"))
        self.assertTrue(result.pile_states)

    async def test_preconversion_and_same_generation_completion(self):
        cluster = await self.make(piles=3, initial={"configured_piles": ["pile1"], "bridged": False})
        stub = cluster.bridge(cluster.label("pile1"))
        before = await stub.GetClusterState(bridge.GetClusterStateRequest())
        self.assertEqual(before.operation.status, model.NOT_FOUND)
        await self.gates(cluster, hold=["convert"])
        response = await stub.ConvertToBridge(bridge.ConvertToBridgeRequest())
        self.assertEqual(response.operation.status, model.SUCCESS)
        pending = await self.state(cluster)
        self.assertTrue(pending.conversion_in_progress)
        self.assertEqual(len(pending.pile_states), 1)
        await self.gates(cluster, release=["convert"])
        await wait_until(lambda: not cluster.inst("pile1").state.conversion_in_progress)
        completed = await self.state(cluster)
        self.assertFalse(completed.conversion_in_progress)
        self.assertEqual(completed.generation, pending.generation)

    async def test_refused_pull_retries_after_same_generation_registry_change(self):
        names = ["a", "b", "c", "d"]
        topo = Topology(names)
        network = InMemoryNetwork()
        source = PileInstance(topo, "a", network)
        target = PileInstance(topo, "b", network)
        network.register(0, source)
        network.register(1, target)
        current = lifecycle.configure(model.initial_state(4), {"configured_piles": ["a", "b", "c"]}, names, True)
        current.per_pile[1] = model.Stored.DISCONNECTED
        current.per_pile[2] = model.Stored.INACTIVE
        source.replica.force(current, False)
        target.replica.force(current, False)
        newer = model.derive_metadata(current)
        source.replica.force(newer, False)
        self.assertFalse(await target._pull(0, "test"))
        self.assertEqual(target._refused_pull[0], newer.version)
        configured = lifecycle.configure(newer, {"configured_piles": ["a", "b", "d"]}, names)
        self.assertEqual(configured.generation, newer.generation)
        source.replica.force(configured, False)
        target._running = True
        try:
            target._peer_versions[0] = configured.version
            target.reach.record_ok(0, True, configured.generation)
            await target._anti_entropy()
        finally:
            target._running = False
        self.assertEqual(target.state.registry, ["a", "b", "d"])
        self.assertEqual(target.state.version, configured.version)

    async def test_rpc_envelope_override_rejects_without_mutating_and_is_one_shot(self):
        cluster = await self.make()
        label = cluster.label("pile1")
        await self.control(cluster, "/rpc-override", {
            "label": label, "method": "UpdateClusterState", "once": True,
            "response": {"operation": {"ready": True, "status": "UNAVAILABLE", "issues": [{"message": "retry"}]}}})
        req = bridge.UpdateClusterStateRequest()
        req.updates.add(pile_name="pile2", state=model.PUB_DISCONNECTED)
        response = await cluster.bridge(label).UpdateClusterState(req)
        self.assertEqual(response.operation.status, model.UNAVAILABLE)
        self.assertEqual(cluster.inst("pile1").state.generation, 1)
        response = await cluster.bridge(label).UpdateClusterState(req)
        self.assertEqual(response.operation.status, model.SUCCESS)
        await self.control(cluster, "/rpc-override", {
            "label": label, "method": "GetClusterState", "once": True,
            "response": {"operation": {"ready": True, "status": "SUCCESS"}},
            "raw_result": {"type_url": "type.googleapis.com/unknown.Result", "value_base64": "AA=="}})
        response = await cluster.bridge(label).GetClusterState(bridge.GetClusterStateRequest())
        self.assertEqual(response.operation.result.type_url, "type.googleapis.com/unknown.Result")

    async def test_pending_add_blocks_another_inactive_pile(self):
        cluster = await self.make(piles=3, initial={"configured_piles": ["pile1"]})
        await self.control(cluster, "/topology", {"configured_piles": ["pile1", "pile2", "pile3"]})
        await self.gates(cluster, error_reason="disk allocation unavailable")
        stub = cluster.bridge(cluster.label("pile1"))
        first = await stub.AddPile(bridge.AddPileRequest(pile_name="pile2"), timeout=3)
        self.assertEqual(first.operation.status, model.GENERIC_ERROR)
        before = await self.state(cluster)
        self.assertEqual(before.pending_pile_operation.kind, bridge.PendingPileOperation.ADD)
        self.assertEqual(before.pending_pile_operation.pile_name, "pile2")
        self.assertEqual({p.pile_name: p.state for p in before.pile_states}["pile3"], model.PUB_INACTIVE)

        # Retrying pile2 would also fail because it is already DISCONNECTED.
        second = await stub.AddPile(bridge.AddPileRequest(pile_name="pile3"), timeout=3)
        self.assertEqual(second.operation.status, model.INTERNAL_ERROR)
        after = await self.state(cluster)
        self.assertEqual(after.generation, before.generation)
        self.assertEqual(after.pending_pile_operation, before.pending_pile_operation)
        self.assertEqual({p.pile_name: p.state for p in after.pile_states}["pile3"], model.PUB_INACTIVE)

    async def test_add_error_retry_rejoin_remove_and_registry_reorder(self):
        cluster = await self.make(piles=3, initial={"configured_piles": ["pile1"]})
        stub = cluster.bridge(cluster.label("pile1"))
        await self.control(cluster, "/topology", {"configured_piles": ["pile1", "pile2"]})
        self.assertEqual((await self.state(cluster)).pile_states[1].state, model.PUB_INACTIVE)
        await self.gates(cluster, error_reason="disk allocation unavailable")
        response = await stub.AddPile(bridge.AddPileRequest(pile_name="pile2"), timeout=3)
        self.assertEqual(response.operation.status, model.GENERIC_ERROR)
        pending = await self.state(cluster)
        self.assertEqual(pending.pending_pile_operation.kind, bridge.PendingPileOperation.ADD)
        self.assertEqual(pending.pending_pile_operation.error_reason, "disk allocation unavailable")
        generation = pending.generation
        duplicate = await stub.AddPile(bridge.AddPileRequest(pile_name="pile2"))
        self.assertEqual(duplicate.operation.status, model.INTERNAL_ERROR)
        await self.gates(cluster, error_reason=None)
        await wait_until(lambda: cluster.inst("pile1").state.pending_pile_operation is None)
        self.assertEqual((await self.state(cluster)).generation, generation)
        req = bridge.UpdateClusterStateRequest()
        req.updates.add(pile_name="pile2", state=model.PUB_NOT_SYNCHRONIZED)
        self.assertEqual((await stub.UpdateClusterState(req)).operation.status, model.SUCCESS)
        await wait_until(lambda: cluster.inst("pile1").state.stored(1) == model.Stored.SYNCHRONIZED)
        await self.control(cluster, "/topology", {"configured_piles": ["pile2", "pile1"]})
        self.assertEqual([p.pile_name for p in (await self.state(cluster)).pile_states], ["pile1", "pile2"])
        req.updates[0].state = model.PUB_DISCONNECTED
        self.assertEqual((await stub.UpdateClusterState(req)).operation.status, model.SUCCESS)
        response = await stub.RemovePile(bridge.RemovePileRequest(pile_name="pile2"), timeout=3)
        self.assertEqual(response.operation.status, model.SUCCESS)
        self.assertEqual((await self.state(cluster)).pile_states[1].state, model.PUB_INACTIVE)
        await self.control(cluster, "/topology", {"configured_piles": ["pile1", "pile3"]})
        self.assertEqual(cluster.inst("pile1").state.registry, ["pile1", "pile3"])

    async def test_delayed_add_reply_keeps_its_own_result(self):
        for add_error in (None, "allocation failed"):
            with self.subTest(add_error=add_error):
                cluster = await self.make(initial={"configured_piles": ["pile1"]})
                await self.control(cluster, "/topology", {"configured_piles": ["pile1", "pile2"]})
                await self.gates(cluster, error_reason=add_error)
                label = cluster.label("pile1")
                stub = cluster.bridge(label)
                gate = {"label": label, "method": "/Ydb.Bridge.V1.BridgeService/AddPile", "stage": "after_commit"}
                await self.control(cluster, "/failpoints", gate)
                added = stub.AddPile(bridge.AddPileRequest(pile_name="pile2"), timeout=10)
                try:
                    await wait_until(lambda: cluster.procs["pile1"].runtimes[0].failpoints_json()[0]["hits"] == 1)
                    inst = cluster.inst("pile1")
                    await wait_until(lambda: (inst.state.pending_pile_operation or {}).get("error_reason") == add_error)
                    self.assertEqual(inst.state.stored(1), model.Stored.DISCONNECTED)
                    await self.gates(cluster, error_reason="deletion failed")
                    removed = await stub.RemovePile(bridge.RemovePileRequest(pile_name="pile2"), timeout=3)
                    self.assertEqual(removed.operation.status, model.GENERIC_ERROR)
                    self.assertIn("deletion failed", removed.operation.issues[0].message)
                finally:
                    await self.control(cluster, "/failpoints", dict(gate, action="release"))
                result = (await added).operation
                if add_error:
                    self.assertEqual(result.status, model.GENERIC_ERROR)
                    self.assertIn(add_error, result.issues[0].message)
                else:
                    self.assertEqual(result.status, model.SUCCESS, result.issues)

    async def test_isolated_replica_does_not_credit_replacement_add(self):
        cluster = await self.make(piles=3, initial={"configured_piles": ["pile1", "pile2"]})
        await self.control(cluster, "/topology", {"configured_piles": ["pile1", "pile2", "pile3"]})
        await self.gates(cluster, hold=["add"])
        label = cluster.label("pile2")
        gate = {"label": label, "method": "/Ydb.Bridge.V1.BridgeService/AddPile", "stage": "after_commit"}
        await self.control(cluster, "/failpoints", gate, "pile2")
        add = bridge.AddPileRequest(pile_name="pile3")
        first = cluster.bridge(label).AddPile(add, timeout=10)
        origin = cluster.inst("pile2")
        try:
            await wait_until(lambda: cluster.procs["pile2"].runtimes[0].failpoints_json()[0]["hits"] == 1)
            await wait_until(lambda: cluster.inst("pile1").state.pending_pile_operation is not None)
            origin.set_blocked([0, 2])
            stub = cluster.bridge(cluster.label("pile1"))
            req = bridge.UpdateClusterStateRequest()
            req.updates.add(pile_name="pile2", state=model.PUB_DISCONNECTED)
            self.assertEqual((await stub.UpdateClusterState(req, timeout=3)).operation.status, model.SUCCESS)
            removed = await stub.RemovePile(bridge.RemovePileRequest(pile_name="pile3"), timeout=3)
            self.assertEqual(removed.operation.status, model.SUCCESS, removed.operation.issues)
            await self.control(cluster, "/followups", {"release": ["add"]})
            second = await stub.AddPile(add, timeout=3)
            self.assertEqual(second.operation.status, model.SUCCESS, second.operation.issues)
            req.updates[0].state = model.PUB_NOT_SYNCHRONIZED
            self.assertEqual((await stub.UpdateClusterState(req, timeout=3)).operation.status, model.SUCCESS)
            # The origin skips the cancellation and sees only the replacement's final state.
            self.assertEqual(origin.state.pending_pile_operation["kind"], "ADD")
            origin.set_blocked([])
            await origin._pull(0, why="reconnect")
            await wait_until(lambda: origin.state.pending_pile_operation is None)
            self.assertEqual(origin.state.stored(2), model.Stored.DISCONNECTED)
        finally:
            await self.control(cluster, "/failpoints", dict(gate, action="release"), "pile2")
        self.assertEqual((await first).operation.status, model.INTERNAL_ERROR)

    async def test_remove_supersedes_unfinished_add(self):
        cluster = await self.make(initial={"configured_piles": ["pile1"]})
        await self.control(cluster, "/topology", {"configured_piles": ["pile1", "pile2"]})
        await self.gates(cluster, hold=["add"])
        stub = cluster.bridge(cluster.label("pile1"))
        added = stub.AddPile(bridge.AddPileRequest(pile_name="pile2"), timeout=5)
        inst = cluster.inst("pile1")
        await wait_until(lambda: inst.state.pending_pile_operation is not None)
        removed = await stub.RemovePile(bridge.RemovePileRequest(pile_name="pile2"), timeout=3)
        self.assertEqual(removed.operation.status, model.SUCCESS, removed.operation.issues)
        self.assertEqual((await added).operation.status, model.INTERNAL_ERROR)
        self.assertFalse(inst._lifecycle_waiters)

    async def test_remove_cancels_stuck_add_on_same_pile(self):
        cluster = await self.make(initial={"configured_piles": ["pile1"]})
        await self.control(cluster, "/topology", {"configured_piles": ["pile1", "pile2"]})
        stub = cluster.bridge(cluster.label("pile1"))
        await self.gates(cluster, error_reason="disk allocation unavailable")
        added = await stub.AddPile(bridge.AddPileRequest(pile_name="pile2"), timeout=3)
        self.assertEqual(added.operation.status, model.GENERIC_ERROR)
        pending = await self.state(cluster)
        self.assertEqual(pending.pending_pile_operation.kind, bridge.PendingPileOperation.ADD)
        self.assertEqual(pending.pending_pile_operation.error_reason, "disk allocation unavailable")
        self.assertEqual(pending.pile_states[1].state, model.PUB_DISCONNECTED)

        # Keep AddPile from finishing on retry while allowing RemovePile to complete.
        await self.gates(cluster, hold=["add"], error_reason=None)
        removed = await stub.RemovePile(bridge.RemovePileRequest(pile_name="pile2"), timeout=3)
        self.assertEqual(removed.operation.status, model.SUCCESS, removed.operation.issues)
        after = await self.state(cluster)
        self.assertFalse(after.HasField("pending_pile_operation"))
        self.assertEqual(after.pile_states[1].state, model.PUB_INACTIVE)

    async def test_remove_after_add_timeout_drains_background_work(self):
        cluster = await self.make(initial={"configured_piles": ["pile1"]})
        await self.control(cluster, "/topology", {"configured_piles": ["pile1", "pile2"]})
        await self.gates(cluster, hold=["add"])
        stub = cluster.bridge(cluster.label("pile1"))
        request = bridge.AddPileRequest(pile_name="pile2")
        request.operation_params.operation_timeout.FromMilliseconds(100)
        added = await stub.AddPile(request, timeout=3)
        self.assertEqual(added.operation.status, model.TIMEOUT)
        self.assertEqual((await self.state(cluster)).pending_pile_operation.kind, bridge.PendingPileOperation.ADD)

        removed = await stub.RemovePile(bridge.RemovePileRequest(pile_name="pile2"), timeout=3)
        self.assertEqual(removed.operation.status, model.SUCCESS, removed.operation.issues)
        self.assertEqual((await self.state(cluster)).pile_states[1].state, model.PUB_INACTIVE)
        await wait_until(lambda: not cluster.inst("pile1")._bg, message="background work drained after RemovePile")

    async def test_add_rpc_timeout_does_not_cancel_bsc_work(self):
        cluster = await self.make(initial={"configured_piles": ["pile1"]})
        await self.control(cluster, "/topology", {"configured_piles": ["pile1", "pile2"]})
        await self.gates(cluster, hold=["add"])
        stub = cluster.bridge(cluster.label("pile1"))
        with self.assertRaises(grpc.aio.AioRpcError) as caught:
            await stub.AddPile(bridge.AddPileRequest(pile_name="pile2"), timeout=0.15)
        self.assertEqual(caught.exception.code(), grpc.StatusCode.DEADLINE_EXCEEDED)
        self.assertEqual((await self.state(cluster)).pending_pile_operation.kind, bridge.PendingPileOperation.ADD)
        await self.gates(cluster, release=["add"])
        await wait_until(lambda: cluster.inst("pile1").state.pending_pile_operation is None)

    async def test_same_generation_details_propagate_to_other_active_reporters(self):
        cluster = await self.make(piles=3, initial={"configured_piles": ["pile1", "pile2"]})
        await self.control(cluster, "/topology", {"configured_piles": ["pile1", "pile2", "pile3"]})
        await self.gates(cluster, hold=["add"])
        stub = cluster.bridge(cluster.label("pile1"))
        pending = asyncio.ensure_future(stub.AddPile(bridge.AddPileRequest(pile_name="pile3"), timeout=5))
        await wait_until(lambda: cluster.inst("pile2").state.pending_pile_operation is not None)
        generation = (await self.state(cluster, "pile2")).generation
        await self.gates(cluster, release=["add"])
        self.assertEqual((await pending).operation.status, model.SUCCESS)
        await wait_until(lambda: cluster.inst("pile2").state.pending_pile_operation is None)
        self.assertEqual((await self.state(cluster, "pile2")).generation, generation)

    async def test_operation_timeout_envelope_does_not_cancel_committed_add(self):
        cluster = await self.make(initial={"configured_piles": ["pile1"]})
        await self.control(cluster, "/topology", {"configured_piles": ["pile1", "pile2"]})
        await self.gates(cluster, hold=["add"])
        request = bridge.AddPileRequest(pile_name="pile2")
        request.operation_params.operation_timeout.FromMilliseconds(100)
        response = await cluster.bridge(cluster.label("pile1")).AddPile(request, timeout=3)
        self.assertEqual(response.operation.status, model.TIMEOUT)
        self.assertIsNotNone(cluster.inst("pile1").state.pending_pile_operation)
        await self.gates(cluster, release=["add"])
        await wait_until(lambda: cluster.inst("pile1").state.pending_pile_operation is None)

    async def test_reconversion_does_not_complete_a_delayed_remove(self):
        await self.check_delayed_remove_after_reconversion("pile1")

    async def test_reconversion_missed_by_isolated_replica_does_not_complete_remove(self):
        await self.check_delayed_remove_after_reconversion("pile3")

    async def check_delayed_remove_after_reconversion(self, survivor):
        remote = survivor != "pile1"
        cluster = await self.make(piles=3 if remote else 2)
        label = cluster.label("pile1")
        stub = cluster.bridge(label)
        req = bridge.UpdateClusterStateRequest()
        req.updates.add(pile_name="pile2", state=model.PUB_DISCONNECTED)
        self.assertEqual((await stub.UpdateClusterState(req, timeout=3)).operation.status, model.SUCCESS)
        await self.gates(cluster, hold=["remove"])
        gate = {"label": label, "method": "/Ydb.Bridge.V1.BridgeService/RemovePile", "stage": "after_commit"}
        await self.control(cluster, "/failpoints", gate)
        removed = stub.RemovePile(bridge.RemovePileRequest(pile_name="pile2"), timeout=10)
        try:
            await wait_until(lambda: cluster.procs["pile1"].runtimes[0].failpoints_json()[0]["hits"] == 1)
            self.assertEqual(cluster.inst("pile1").state.pending_pile_operation["kind"], "REMOVE")
            origin = cluster.inst("pile1")
            if remote:
                origin.set_blocked([1, 2])
            await self.control(cluster, "/topology", {"configured_piles": [survivor], "bridged": False}, survivor)
            target = cluster.bridge(cluster.label(survivor))
            converted = await target.ConvertToBridge(bridge.ConvertToBridgeRequest(), timeout=3)
            self.assertEqual(converted.operation.status, model.SUCCESS, converted.operation.issues)
            if remote:
                # The first snapshot seen after the partition is already bridged again.
                self.assertIsNotNone(origin.state.pending_pile_operation)
                origin.set_blocked([1])
                await origin._pull(cluster.inst(survivor).index, why="reconnect")
                await wait_until(lambda: origin.state.registry == [survivor] and origin.state.bridged)
            await self.control(cluster, "/reset-prepare", {})
            await self.control(cluster, "/reset-cancel", {})
        finally:
            await self.control(cluster, "/failpoints", dict(gate, action="release"))
        result = (await removed).operation
        self.assertEqual(result.status, model.INTERNAL_ERROR)
        self.assertIn("topology replaced", result.issues[0].message)

    async def test_pending_disappearance_without_postcondition_is_not_success(self):
        cluster = await self.make(initial={"configured_piles": ["pile1"]})
        await self.control(cluster, "/topology", {"configured_piles": ["pile1", "pile2"]})
        await self.gates(cluster, hold=["add"])
        pending = asyncio.ensure_future(cluster.inst("pile1").admin_lifecycle("add", "pile2"))
        await wait_until(lambda: cluster.inst("pile1").state.pending_pile_operation is not None)
        await self.control(cluster, "/topology", {"configured_piles": ["pile1"], "bridged": False})
        await asyncio.sleep(0)
        self.assertFalse(pending.done())
        await self.control(cluster, "/reset-prepare", {})
        await self.control(cluster, "/reset-cancel", {})
        outcome = await asyncio.wait_for(pending, 1)
        self.assertEqual(outcome.error.status, model.INTERNAL_ERROR)

    async def test_snapshot_hold_and_node_override_do_not_change_replica(self):
        cluster = await self.make()
        label = cluster.label("pile1")
        method = "/Ydb.Bridge.V1.BridgeService/GetClusterState"
        await self.control(cluster, "/failpoints", {"label": label, "method": method, "stage": "after_snapshot"})
        pending = asyncio.ensure_future(self.state(cluster))
        try:
            await wait_until(lambda: cluster.procs["pile1"].runtimes[0].failpoints_json()[0]["hits"] == 1)
            req = bridge.UpdateClusterStateRequest()
            req.updates.add(pile_name="pile2", state=model.PUB_DISCONNECTED)
            response = await cluster.bridge(label).UpdateClusterState(req)
            self.assertEqual(response.operation.status, model.SUCCESS, response.operation.issues)

            # The server can finish before gRPC delivers the response to the client.
            events = cluster.inst("pile1").events
            hit, = [event for event in events.query(kind="failpoint.hit")
                    if event["node"] == label and event["method"] == method and event["stage"] == "after_snapshot"]
            completed = [event["rpc_id"] for event in events.query(kind="rpc.end")]
            self.assertNotIn(hit["rpc_id"], completed, "GetClusterState finished before release")
            self.assertFalse(pending.done(), "GetClusterState returned before release")
        finally:
            await self.control(cluster, "/failpoints", {
                "label": label, "method": method, "stage": "after_snapshot", "action": "release"})
        self.assertEqual((await pending).generation, 1)
        await self.control(cluster, "/response-override", {
            "label": label, "method": "GetClusterState", "result": {"generation": "9007199254740993"}})
        self.assertEqual((await self.state(cluster)).generation, 9007199254740993)
        self.assertEqual(cluster.inst("pile1").state.generation, 2)
        other = await cluster.bridge(cluster.label("pile1", 2)).GetClusterState(bridge.GetClusterStateRequest())
        self.assertEqual(operations.unpack(other.operation, bridge.GetClusterStateResult).generation, 2)

    async def test_lost_reply_after_commit_and_accepted_cancellation(self):
        cluster = await self.make(piles=3)
        label = cluster.label("pile1")
        method = "/Ydb.Bridge.V1.BridgeService/UpdateClusterState"
        await self.control(cluster, "/failpoints", {
            "label": label, "method": method,
            "stage": "after_commit", "action": "unavailable"})
        req = bridge.UpdateClusterStateRequest()
        req.updates.add(pile_name="pile3", state=model.PUB_DISCONNECTED)
        with self.assertRaises(grpc.aio.AioRpcError) as caught:
            await cluster.bridge(label).UpdateClusterState(req)
        self.assertEqual(caught.exception.code(), grpc.StatusCode.UNAVAILABLE)
        self.assertEqual((await self.state(cluster)).generation, 2)
        await self.control(cluster, "/failpoints", {
            "label": label, "method": method,
            "stage": "after_commit", "action": "release"})
        await self.control(cluster, "/failpoints", {"label": label, "method": method, "stage": "after_acceptance"})
        req.updates[0].pile_name = "pile2"
        pending = cluster.bridge(label).UpdateClusterState(req, timeout=0.1)
        with self.assertRaises(grpc.aio.AioRpcError):
            await pending
        self.assertEqual(cluster.inst("pile1").state.generation, 2)
        await self.control(cluster, "/failpoints", {
            "label": label, "method": method,
            "stage": "after_acceptance", "action": "release"})
        await wait_until(lambda: cluster.inst("pile1").state.generation == 3)

    async def test_lifecycle_authentication_and_self_management(self):
        cluster = await self.make(initial={"configured_piles": ["pile1"], "bridged": False},
                                  policies=Policies(admin_token="admin", read_token="reader"))
        stub = cluster.bridge(cluster.label("pile1"))
        self.assertEqual((await stub.ConvertToBridge(bridge.ConvertToBridgeRequest())).operation.status,
                         model.UNAUTHORIZED)
        self.assertEqual((await stub.GetClusterState(bridge.GetClusterStateRequest())).operation.status,
                         model.UNAUTHORIZED)
        response = await stub.ConvertToBridge(bridge.ConvertToBridgeRequest(), metadata=(("x-ydb-auth-ticket", "admin"),))
        self.assertEqual(response.operation.status, model.SUCCESS)
        await self.control(cluster, "/topology", {"self_management": False})
        response = await stub.GetClusterState(bridge.GetClusterStateRequest(), metadata=(("x-ydb-auth-ticket", "reader"),))
        self.assertEqual(response.operation.status, model.UNSUPPORTED)
