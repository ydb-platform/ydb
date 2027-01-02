"""Persistence failures must not publish a replica change in memory."""
import copy
import json
import os
import tempfile
import unittest
from unittest import mock

from ydb.apps.bridge_skipper.ydbd_mock.lib import model
from ydb.apps.bridge_skipper.ydbd_mock.lib.replica import Prepared, Replica, ReplicaError


class ReplicaAtomicityTest(unittest.TestCase):
    def test_load_rejects_non_boolean_detached_before_publishing(self):
        with tempfile.TemporaryDirectory() as root:
            path = os.path.join(root, "replica.json")
            replica = Replica(2, path)
            before = replica.state.copy()
            newer = model.derive(before, updates={1: model.Stored.DISCONNECTED})
            for value in ("false", 0, 1, None):
                with self.subTest(detached=value):
                    with open(path, "w") as f:
                        json.dump({"state": newer.to_json(), "detached": value}, f)
                    with self.assertRaisesRegex(ReplicaError, "detached"):
                        replica.load()
                    self.assertEqual(replica.state, before)
                    self.assertEqual(replica.max_generation, before.generation)
                    self.assertFalse(replica.detached)

    def test_load_defaults_to_attached_for_legacy_replica(self):
        with tempfile.TemporaryDirectory() as root:
            path = os.path.join(root, "replica.json")
            replica = Replica(2, path)
            replica.detached = True
            with open(path, "w") as f:
                json.dump({"state": replica.state.to_json()}, f)
            self.assertTrue(replica.load())
            self.assertTrue(replica.install(model.derive(replica.state, updates={1: model.Stored.DISCONNECTED})))

    def test_load_rejects_pending_operation_for_a_different_pile(self):
        with tempfile.TemporaryDirectory() as root:
            path = os.path.join(root, "replica.json")
            state = model.initial_state(2)
            state.per_pile[1] = model.Stored.DISCONNECTED
            state.pending_pile_operation = {"kind": "REMOVE", "pile_name": "b", "pile_index": 1}
            Replica(2, path).save(state)
            replica = Replica(2, path)
            with self.assertRaises(ReplicaError):
                replica.load(["b", "a"])
            self.assertIsNone(replica.state.pending_pile_operation)
            self.assertTrue(replica.load(["a", "b"]))
            self.assertEqual(replica.state, state)

    def test_failed_install_preserves_memory_disk_and_prepared_state(self):
        with tempfile.TemporaryDirectory() as root:
            path = os.path.join(root, "replica.json")
            clock = mock.Mock(return_value=4.0)
            replica = Replica(2, path, clock=clock)
            replica.save()
            with open(path) as f:
                before_disk = json.load(f)
            before_state = replica.state.copy()
            prepared_state = model.derive(before_state, updates={1: model.Stored.DISCONNECTED})
            replica.prepared = Prepared("pending", prepared_state, 0, 1.0)
            before_prepared = copy.deepcopy(replica.prepared)
            proposed = model.derive(before_state, updates={1: model.Stored.DISCONNECTED})
            proposed.generation = 2
            with mock.patch("ydb.apps.bridge_skipper.ydbd_mock.lib.replica.os.replace",
                            side_effect=OSError("injected replace failure")):
                with self.assertRaisesRegex(OSError, "injected replace failure"):
                    replica.install(proposed)
            self.assertEqual(replica.state, before_state)
            self.assertEqual(replica.prepared, before_prepared)
            with open(path) as f:
                self.assertEqual(json.load(f), before_disk)

            # The original reservation expires at 6, a refreshed one would last until 9.
            clock.return_value = 7.0
            self.assertTrue(replica.expire_prepared(ttl=5.0))
            self.assertIsNone(replica.prepared)

    def test_failed_force_preserves_detached_flag_and_prepared_state(self):
        with tempfile.TemporaryDirectory() as root:
            path = os.path.join(root, "replica.json")
            replica = Replica(2, path)
            replica.save()
            before_state = replica.state.copy()
            prepared_state = model.derive(before_state, updates={1: model.Stored.DISCONNECTED})
            replica.prepared = Prepared("pending", prepared_state, 0, 1.0)
            with mock.patch("ydb.apps.bridge_skipper.ydbd_mock.lib.replica.os.replace",
                            side_effect=OSError("injected replace failure")):
                with self.assertRaisesRegex(OSError, "injected replace failure"):
                    replica.force(prepared_state, detached=True)
            self.assertEqual(replica.state, before_state)
            self.assertFalse(replica.detached)
            self.assertEqual(replica.prepared.proposal_id, "pending")

    def test_force_rejects_zero_generation_before_replacing_snapshot(self):
        with tempfile.TemporaryDirectory() as root:
            path = os.path.join(root, "replica.json")
            replica = Replica(2, path)
            valid = replica.state.copy()
            valid.generation = 1
            replica.force(valid, detached=True)

            invalid = valid.copy()
            invalid.generation = 0
            with self.assertRaisesRegex(ValueError, "generation"):
                replica.force(invalid, detached=False)
            self.assertEqual(replica.state, valid)
            self.assertTrue(replica.detached)

            reloaded = Replica(2, path)
            self.assertTrue(reloaded.load())
            self.assertEqual(reloaded.state, valid)
            self.assertTrue(reloaded.detached)

    def test_failed_reset_preserves_current_snapshot(self):
        with tempfile.TemporaryDirectory() as root:
            path = os.path.join(root, "replica.json")
            replica = Replica(2, path)
            before_state = model.derive(replica.state, updates={1: model.Stored.DISCONNECTED})
            replica.force(before_state, detached=False)
            with mock.patch("ydb.apps.bridge_skipper.ydbd_mock.lib.replica.os.replace",
                            side_effect=OSError("injected replace failure")):
                with self.assertRaisesRegex(OSError, "injected replace failure"):
                    replica.reset(9)
            self.assertEqual(replica.state, before_state)

            reloaded = Replica(2, path)
            self.assertTrue(reloaded.load())
            self.assertEqual(reloaded.state, before_state)

    def test_max_generation_survives_lower_force_and_reload(self):
        with tempfile.TemporaryDirectory() as root:
            path = os.path.join(root, "replica.json")
            replica = Replica(2, path)
            replica.save()
            high = replica.state.copy()
            high.generation = 8
            self.assertTrue(replica.install(high))
            self.assertEqual(replica.max_generation, 8)

            lower = replica.state.copy()
            lower.generation = 3
            replica.force(lower, detached=False)
            self.assertEqual(replica.state.generation, 3)
            self.assertEqual(replica.max_generation, 8)

            reloaded = Replica(2, path)
            self.assertTrue(reloaded.load())
            self.assertEqual(reloaded.state.generation, 3)
            self.assertEqual(reloaded.max_generation, 8)

    def test_failed_higher_install_does_not_advance_max_generation(self):
        with tempfile.TemporaryDirectory() as root:
            path = os.path.join(root, "replica.json")
            replica = Replica(2, path)
            replica.save()
            high = replica.state.copy()
            high.generation = 8
            with mock.patch("ydb.apps.bridge_skipper.ydbd_mock.lib.replica.os.replace",
                            side_effect=OSError("injected replace failure")):
                with self.assertRaisesRegex(OSError, "injected replace failure"):
                    replica.install(high)
            self.assertEqual(replica.max_generation, 1)
