"""Supervisor process bookkeeping that needs no running cluster."""
import argparse
import io
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

from ydb.apps.bridge_skipper.ydbd_mock.lib import supervisor
from ydb.apps.bridge_skipper.ydbd_mock.lib.topology import Topology


class PilePathsTest(unittest.TestCase):
    def test_path_like_pile_names_stay_local_and_have_distinct_files(self):
        with tempfile.TemporaryDirectory() as root:
            run = os.path.join(root, "run")
            os.makedirs(run)
            names = ["pile1", "", ".", "..", "%", "%2E", "../../foreign",
                     os.path.join(root, "absolute"), "a/b", "a\\b", "пайл", "pile%1", "pile one", "__pile_1"]
            Topology(names, 1).save(os.path.join(run, "topology.yaml"))
            with open(os.path.join(run, "cluster.json"), "w") as config:
                json.dump({"argv_prefix": ["mock"]}, config)
            cluster = supervisor.Cluster(run)
            states, events, logs, pids = [], [], [], []

            def spawn(argv, stdout, **kwargs):
                state = argv[argv.index("--state-dir") + 1]
                event = argv[argv.index("--log-events") + 1]
                self.assertEqual(os.path.commonpath([run, os.path.abspath(state)]), run)
                self.assertEqual(os.path.commonpath([run, os.path.abspath(event)]), run)
                self.assertEqual(os.path.commonpath([run, os.path.abspath(stdout.name)]), run)
                states.append(state)
                events.append(event)
                logs.append(stdout.name)
                stdout.write("child log\n")
                with open(event, "w") as sink:
                    sink.write('{"seq": 1, "kind": "start"}\n')
                proc = mock.Mock(pid=100 + len(states))
                proc.poll.return_value = None
                return proc

            with mock.patch.object(supervisor.subprocess, "Popen", side_effect=spawn):
                for name in names:
                    cluster.spawn(name)
                    self.assertEqual(cluster.log_tail(name), "child log\n")
                    self.assertEqual(supervisor.read_events(cluster, name), [{"seq": 1, "kind": "start"}])
                    pids.append(cluster.pid(name))
            for paths in (states, events, logs, pids):
                self.assertEqual(len(set(paths)), len(names), paths)
            for name in names:
                supervisor._remove_pid_file(cluster, name)
                self.assertIsNone(cluster.pid(name))
            self.assertEqual(os.listdir(os.path.join(run, "pids")), [])
            self.assertEqual(states[0], os.path.join(run, "state", "pile1"))

    def test_existing_literal_pid_logs_and_events_still_load(self):
        with tempfile.TemporaryDirectory() as run:
            names = ["pile%1", "pile one", "пайл"]
            Topology(names, 1).save(os.path.join(run, "topology.yaml"))
            for directory in ("pids", "logs"):
                os.makedirs(os.path.join(run, directory))
            for name in names:
                with open(os.path.join(run, "pids", name + ".pid"), "w") as sink:
                    sink.write("42")
                with open(os.path.join(run, "logs", name + ".log"), "w") as sink:
                    sink.write("existing log")
                with open(os.path.join(run, "logs", name + ".events.jsonl"), "w") as sink:
                    sink.write('{"seq": 17}\n')
            cluster = supervisor.Cluster(run)
            for name in names:
                self.assertEqual(cluster.pid(name), 42)
                self.assertEqual(cluster.log_tail(name), "existing log")
                self.assertEqual(supervisor.read_events(cluster, name), [{"seq": 17}])

    def test_fresh_up_cleans_owned_files_and_preserves_foreign_files(self):
        with tempfile.TemporaryDirectory() as root:
            run = os.path.join(root, "run")
            foreign = os.path.join(root, "foreign")
            os.makedirs(foreign)
            outside = [os.path.join(foreign, "replica.json"), foreign + ".events.jsonl"]
            for path in outside:
                with open(path, "w") as sink:
                    sink.write("foreign sentinel")
            owned = [os.path.join(run, "state", "__pile_0", "replica.json"),
                     os.path.join(run, "logs", "__pile_0.events.jsonl")]
            for path in owned:
                os.makedirs(os.path.dirname(path), exist_ok=True)
                with open(path, "w") as sink:
                    sink.write("old owned file")
            topology = os.path.join(root, "input.yaml")
            Topology(["../../foreign", "safe"], 1).save(topology)
            cluster = supervisor.Cluster(run)
            args = supervisor.build_parser().parse_args(["up", "--fresh", "--topology", topology])
            with mock.patch.object(cluster, "alive", return_value=False), mock.patch.object(
                    cluster, "spawn"), mock.patch.object(cluster, "wait_responsive"), mock.patch.object(
                    supervisor, "_print"):
                supervisor.cmd_up(cluster, args)
            for path in outside:
                with open(path) as source:
                    self.assertEqual(source.read(), "foreign sentinel")
            self.assertFalse(any(os.path.exists(path) for path in owned))


class PidIdentityTest(unittest.TestCase):
    """A stale pid file must never make the supervisor signal (or trust) somebody else's process."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.run_dir = os.path.join(self._tmp.name, "run")
        os.makedirs(os.path.join(self.run_dir, "pids"))
        Topology(["pile1", "pile2"], 3).save(os.path.join(self.run_dir, "topology.yaml"))
        self.cluster = supervisor.Cluster(self.run_dir)
        self._procs = []
        self.addCleanup(self._reap)

    def _reap(self):
        for proc in self._procs:
            if proc.poll() is None:
                proc.kill()
            proc.wait()

    def spawn(self, *argv):
        env = dict(os.environ, Y_PYTHON_ENTRY_POINT=":main")
        proc = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(60)"] + list(argv),
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=env)
        self._procs.append(proc)
        time.sleep(0.1)
        return proc

    def write_pid(self, pile, pid):
        with open(os.path.join(self.run_dir, "pids", "%s.pid" % pile), "w") as f:
            f.write("%d\n" % pid)

    def mock_argv(self, pile):
        return ["run", "--topology", os.path.join(self.run_dir, "topology.yaml"), "--pile", pile]

    def test_a_stranger_behind_a_pid_file_is_not_a_running_pile(self):
        stranger = self.spawn()
        self.write_pid("pile1", stranger.pid)
        self.assertFalse(self.cluster.alive("pile1"))

    def test_a_process_of_this_cluster_and_pile_is_alive(self):
        mine = self.spawn(*self.mock_argv("pile1"))
        self.write_pid("pile1", mine.pid)
        self.assertTrue(self.cluster.alive("pile1"))

    def test_the_other_piles_process_does_not_count(self):
        other = self.spawn(*self.mock_argv("pile2"))
        self.write_pid("pile1", other.pid)
        self.assertFalse(self.cluster.alive("pile1"))

    def test_a_process_of_another_run_dir_does_not_count(self):
        elsewhere = self.spawn("run", "--topology", "/somewhere/else/topology.yaml", "--pile", "pile1")
        self.write_pid("pile1", elsewhere.pid)
        self.assertFalse(self.cluster.alive("pile1"))

    def test_down_leaves_a_stranger_alone_and_removes_the_stale_pid_file(self):
        stranger = self.spawn()
        self.write_pid("pile1", stranger.pid)
        supervisor.cmd_down(self.cluster, argparse.Namespace())
        self.assertIsNone(stranger.poll(), "down signalled a process that is not ours")
        self.assertFalse(os.path.exists(os.path.join(self.run_dir, "pids", "pile1.pid")))

    def test_down_stops_our_own_process(self):
        mine = self.spawn(*self.mock_argv("pile1"))
        self.write_pid("pile1", mine.pid)
        supervisor.cmd_down(self.cluster, argparse.Namespace())
        deadline = time.monotonic() + 5
        while supervisor.pid_alive(mine.pid) and time.monotonic() < deadline:
            time.sleep(0.05)
        self.assertFalse(supervisor.pid_alive(mine.pid), "down must stop the pile's own process")

    def test_old_lab_cleanup_preserves_replacement_session(self):
        parser = supervisor.build_parser()

        def start(cluster, piles):
            args = parser.parse_args(["up", "--fresh", "--piles", piles])
            with mock.patch.object(cluster, "spawn"), mock.patch.object(
                    cluster, "wait_responsive"), mock.patch.object(supervisor, "_print"):
                supervisor.cmd_up(cluster, args)

        for piles in ("pile1,pile2", "a,b"):
            with self.subTest(piles=piles):
                start(self.cluster, "pile1,pile2")
                supervisor.cmd_down(supervisor.Cluster(self.run_dir), argparse.Namespace())
                replacement = supervisor.Cluster(self.run_dir)
                start(replacement, piles)
                pile = replacement.piles()[0]
                proc = self.spawn(*self.mock_argv(pile))
                self.write_pid(pile, proc.pid)

                supervisor.cmd_down(self.cluster, argparse.Namespace())
                self.assertEqual(replacement.pid(pile), proc.pid)
                self.assertTrue(replacement.alive(pile))
                supervisor.cmd_down(replacement, argparse.Namespace())
                self.assertFalse(supervisor.pid_alive(proc.pid))

    def test_legacy_duplicate_labels_allow_down_and_fresh_replacement(self):
        saved = self.cluster.path("topology.yaml")
        with open(saved, "w") as f:
            f.write('piles: [pile1, pile2]\nnodes_per_pile: 1\nlabel_format: "node-{n}"\n')
        mine = self.spawn(*self.mock_argv("pile1"))
        stranger = self.spawn()
        self.write_pid("pile1", mine.pid)
        self.write_pid("pile2", stranger.pid)
        parser = supervisor.build_parser()
        invalid = parser.parse_args(["up", "--fresh", "--topology", saved])
        with self.assertRaisesRegex(supervisor.TopologyError, "duplicate node label"):
            supervisor.cmd_up(self.cluster, invalid)
        incoming = self.cluster.path("fixed.yaml")
        Topology(["a", "b"], 1).save(incoming)
        args = parser.parse_args(["up", "--fresh", "--topology", incoming])
        with self.assertRaisesRegex(supervisor.SupervisorError, "already running"):
            supervisor.cmd_up(self.cluster, args)
        supervisor.cmd_down(self.cluster, argparse.Namespace())
        self.assertFalse(supervisor.pid_alive(mine.pid))
        self.assertIsNone(stranger.poll())
        with self.assertRaisesRegex(supervisor.TopologyError, "duplicate node label"):
            self.cluster.piles()
        with mock.patch.object(self.cluster, "spawn"), mock.patch.object(
                self.cluster, "wait_responsive"), mock.patch.object(supervisor, "_print"):
            supervisor.cmd_up(self.cluster, args)
        self.assertEqual(self.cluster.piles(), ["a", "b"])

    def test_kill_stop_and_cont_refuse_a_stranger(self):
        stranger = self.spawn()
        self.write_pid("pile1", stranger.pid)
        for fn in (supervisor.cmd_kill, supervisor.cmd_stop, supervisor.cmd_cont):
            with self.subTest(fn=fn.__name__):
                with self.assertRaises(supervisor.SupervisorError):
                    fn(self.cluster, argparse.Namespace(pile="pile1"))
        self.assertIsNone(stranger.poll())


class SupervisorRegressionTest(unittest.TestCase):
    def test_up_rejects_empty_csv_pile_segments_before_side_effects(self):
        parser = supervisor.build_parser()
        with tempfile.TemporaryDirectory() as root:
            run = os.path.join(root, "run")
            cluster = supervisor.Cluster(run)
            for piles in ("", ",named", "named,", "named,,other", ","):
                with self.subTest(piles=piles):
                    args = parser.parse_args(["up", "--fresh", "--piles", piles])
                    with mock.patch.object(cluster, "alive") as alive, mock.patch.object(cluster, "spawn") as spawn:
                        with self.assertRaisesRegex(supervisor.SupervisorError, "explicit empty pile name.*--topology"):
                            args.fn(cluster, args)
                        alive.assert_not_called()
                        spawn.assert_not_called()
                    self.assertFalse(os.path.exists(run))

    def test_up_empty_csv_rejection_preserves_an_existing_run(self):
        with tempfile.TemporaryDirectory() as run:
            topology_path = os.path.join(run, "topology.yaml")
            Topology(["named", "other"], 3).save(topology_path)
            with open(topology_path) as source:
                original = source.read()
            cluster = supervisor.Cluster(run)
            args = supervisor.build_parser().parse_args(["up", "--fresh", "--piles", "named,"])
            with self.assertRaises(supervisor.SupervisorError):
                args.fn(cluster, args)
            self.assertEqual(os.listdir(run), ["topology.yaml"])
            with open(topology_path) as source:
                self.assertEqual(source.read(), original)

    def test_up_topology_preserves_an_explicit_empty_pile_name(self):
        with tempfile.TemporaryDirectory() as root:
            topology_path = os.path.join(root, "input.yaml")
            Topology(["named", ""], 3).save(topology_path)
            cluster = supervisor.Cluster(os.path.join(root, "run"))
            args = supervisor.build_parser().parse_args(["up", "--topology", topology_path, "--piles", ""])
            with mock.patch.object(cluster, "alive", return_value=True) as alive, mock.patch.object(
                    cluster, "pid", return_value=42):
                with self.assertRaisesRegex(supervisor.SupervisorError, "already running"):
                    args.fn(cluster, args)
                alive.assert_called_once_with("")
            self.assertFalse(os.path.exists(cluster.run))

    def test_empty_pile_selectors_do_not_mean_all_piles(self):
        cluster = mock.Mock()
        cluster.pile.side_effect = lambda name: name
        cluster.request.return_value = {"pile": ""}
        with mock.patch.object(supervisor, "_print") as output:
            supervisor.cmd_state(cluster, argparse.Namespace(pile=""))
            output.assert_called_once_with({"pile": ""})
        cluster.request.assert_called_once_with("", "GET", "/state")
        cluster.live_piles.assert_not_called()
        with mock.patch.object(supervisor, "read_events", return_value=[]) as read, mock.patch.object(
                supervisor, "_print"):
            supervisor.cmd_events(cluster, argparse.Namespace(
                pile="", after_ts=None, since=None, kind=None, grep=None, limit=None))
            read.assert_called_once_with(cluster, "")
        self.assertEqual(supervisor._groups("|named", ["", "named"]), [[""], ["named"]])
        with self.assertRaises(supervisor.SupervisorError):
            supervisor._groups("|named", ["named"])

    def test_partition_blanks_are_ambiguous_only_with_an_empty_pile(self):
        piles = ["", "named", "other"]
        self.assertEqual(supervisor._groups("named|other|", piles), [["named"], ["other"], [""]])
        for spec in ("named, |other", "named,|other", " |named", "named,,other|"):
            with self.subTest(spec=spec):
                with self.assertRaisesRegex(supervisor.SupervisorError, "ambiguous blank pile name"):
                    supervisor._groups(spec, piles)
        self.assertEqual(supervisor._groups("named, |other", ["named", "other"]), [["named"], ["other"]])
        self.assertEqual(supervisor._groups("named||other", ["named", "other"]), [["named"], ["other"]])

    def test_process_identity_retains_an_explicit_empty_pile(self):
        cluster = supervisor.Cluster("/tmp/mock-empty")
        with mock.patch.object(cluster, "pid", return_value=42), mock.patch.object(
                supervisor, "pid_alive", return_value=True), mock.patch.object(
                supervisor, "command_line", return_value="mock run --topology /tmp/mock-empty/topology.yaml --pile= --state-dir /tmp/mock-empty/state"):
            self.assertTrue(cluster.alive(""))
            self.assertFalse(cluster.alive("named"))

    def test_standalone_binary_argv_does_not_use_python_module_switch(self):
        with mock.patch.dict(os.environ, {}, clear=True), mock.patch.object(
                supervisor.sys, "is_standalone_binary", True, create=True), mock.patch.object(
                supervisor.sys, "executable", "/tmp/ydbd_mock"):
            self.assertEqual(supervisor.argv_prefix(), ["/tmp/ydbd_mock"])

    def test_replacing_topology_names_refuses_before_writing_metadata(self):
        with tempfile.TemporaryDirectory() as root:
            run = os.path.join(root, "run")
            os.makedirs(os.path.join(run, "pids"))
            old_topology = Topology(["pile1", "pile2"], 3)
            old_topology.save(os.path.join(run, "topology.yaml"))
            with open(os.path.join(run, "cluster.json"), "w") as f:
                f.write('{"sentinel": true}')
            cluster = supervisor.Cluster(run)
            # Alive is intentionally keyed to the old topology; both existing processes must be managed.
            cluster.alive = lambda name: name in ("pile1", "pile2")
            incoming = Topology(["alpha", "beta"], 3)
            incoming_path = os.path.join(root, "incoming.yaml")
            incoming.save(incoming_path)
            args = argparse.Namespace(topology=incoming_path, piles="", nodes_per_pile=3,
                                      cluster_name=None, control_base_port=None, grpc_base_port=None,
                                      set=[], fresh=False, log_level="INFO")

            def unexpected_spawn(pile, truncate_logs=False):
                raise supervisor.SupervisorError("unexpected child launch")

            cluster.spawn = unexpected_spawn
            with self.assertRaises(supervisor.SupervisorError):
                supervisor.cmd_up(cluster, args)
            with open(os.path.join(run, "topology.yaml")) as f:
                self.assertEqual(Topology.load(f.name).pile_names, ["pile1", "pile2"])
            with open(os.path.join(run, "cluster.json")) as f:
                self.assertEqual(f.read(), '{"sentinel": true}')

    def test_revived_keeper_split_reapplies_fault_to_every_node(self):
        class FakeCluster:
            topology = Topology(["pile1", "pile2"], 3)

            def request(self, pile, method, path, body):
                calls.append((pile, body))

        calls = []
        macros = [{"kind": "keeper_split", "pile": "pile1", "already": ["mock-pile1-2"]}]
        supervisor._reapply_macros(FakeCluster(), "pile1", macros)
        if calls and calls[0][1].get("all"):
            self.assertEqual(calls[0][1], {"all": True, "op": "unavailable", "on": True})
        else:
            self.assertEqual([body["label"] for _, body in calls],
                             ["mock-pile1-1", "mock-pile1-2", "mock-pile1-3"])

    def test_heal_during_revive_retries_after_replay(self):
        with tempfile.TemporaryDirectory() as run, mock.patch.object(supervisor, "_scenario"):
            Topology(["pile1", "pile2"], 3).save(os.path.join(run, "topology.yaml"))
            reviver = supervisor.Cluster(run)
            healer = supervisor.Cluster(run)
            split = [{"kind": "keeper_split", "pile": "pile1", "already": []}]
            reviver._save_macros(split)
            reviver.alive = lambda pile: False
            reviver.spawn = mock.Mock()
            healer.alive = lambda pile: pile == "pile1"
            unavailable = set()

            def request(pile, method, path, body):
                if path == "/control":
                    if body.get("all"):
                        unavailable.update(node.label for node in healer.topology.pile(pile).nodes)
                    elif not body["on"]:
                        unavailable.remove(body["label"])
                return {}

            def wait(piles, procs):
                with self.assertRaisesRegex(supervisor.SupervisorError, "retry later"):
                    supervisor.cmd_heal(healer, argparse.Namespace())
                self.assertEqual(healer._macros(), split)

            reviver.request = healer.request = request
            reviver.wait_responsive = wait
            supervisor.revive_pile(reviver, "pile1")
            self.assertEqual(len(unavailable), 3)
            self.assertEqual(supervisor.cmd_heal(healer, argparse.Namespace()), 0)
            self.assertFalse(unavailable)
            self.assertEqual(healer._macros(), [])

    def test_revive_validates_macros_before_spawn_and_retries_after_repair(self):
        with tempfile.TemporaryDirectory() as run:
            Topology(["pile1", "pile2"], 3).save(os.path.join(run, "topology.yaml"))
            cluster = supervisor.Cluster(run)
            cluster.spawn = mock.Mock()
            cluster.alive = lambda pile: cluster.spawn.called
            cluster.wait_responsive = mock.Mock()
            cluster.request = mock.Mock()
            split = {"kind": "keeper_split", "pile": "pile1", "already": "bad"}
            with open(cluster.path("macros.json"), "w") as f:
                json.dump([split], f)

            with self.assertRaisesRegex(supervisor.SupervisorError, "macros.json"):
                supervisor.revive_pile(cluster, "pile1")
            cluster.spawn.assert_not_called()
            cluster.request.assert_not_called()

            split["already"] = []
            cluster._save_macros([split])
            supervisor.revive_pile(cluster, "pile1")
            cluster.spawn.assert_called_once_with("pile1")
            cluster.request.assert_called_once_with(
                "pile1", "POST", "/control", {"all": True, "op": "unavailable", "on": True})

    def test_interrupted_macro_write_preserves_keeper_split_for_heal(self):
        with tempfile.TemporaryDirectory() as run:
            topology = Topology(["pile1", "pile2"], 3)
            topology.save(os.path.join(run, "topology.yaml"))
            labels = [node.label for node in topology.pile("pile1").nodes]
            cluster = supervisor.Cluster(run)
            saved = [{"kind": "keeper_split", "pile": "pile1", "already": labels[:1]}]
            cluster._save_macros(saved)
            files = set(os.listdir(run))

            def interrupt(data, stream):
                stream.write("[")
                raise OSError("interrupted write")

            with mock.patch.object(supervisor.json, "dump", side_effect=interrupt):
                with self.assertRaisesRegex(OSError, "interrupted write"):
                    cluster.record_macro({"kind": "partition", "spec": "pile1|pile2"})

            self.assertEqual(set(os.listdir(run)), files)
            recovered = supervisor.Cluster(run)
            self.assertEqual(recovered._macros(), saved)
            recovered.live_piles = lambda: ["pile1"]
            recovered.alive = lambda pile: True
            unavailable = dict.fromkeys(labels, True)

            def request(pile, method, path, body):
                if path == "/control":
                    unavailable[body["label"]] = body["on"]
                return {}

            recovered.request = request
            with mock.patch.object(supervisor, "_scenario"):
                with mock.patch.object(supervisor.os, "replace", side_effect=OSError("replace failed")):
                    with self.assertRaisesRegex(supervisor.PartialMutationError, "replace failed"):
                        supervisor.cmd_heal(recovered, argparse.Namespace())
                self.assertEqual(recovered._macros(), saved)
                self.assertEqual(set(os.listdir(run)), files)
                self.assertEqual(supervisor.cmd_heal(recovered, argparse.Namespace()), 0)
            self.assertEqual(unavailable, {label: label == labels[0] for label in labels})
            self.assertEqual(recovered._macros(), [])

    def test_heal_rejects_corrupt_macro_log_before_changing_faults(self):
        with tempfile.TemporaryDirectory() as run:
            Topology(["pile1", "pile2"], 3).save(os.path.join(run, "topology.yaml"))
            cluster = supervisor.Cluster(run)
            self.assertEqual(cluster._macros(), [])
            cluster.live_piles = lambda: ["pile1"]
            cluster.request = mock.Mock(return_value={})
            path = cluster.path("macros.json")
            with mock.patch("builtins.open", side_effect=PermissionError("read denied")):
                with self.assertRaisesRegex(supervisor.SupervisorError, "read denied"):
                    cluster._macros()
            for damaged in (
                "[", "{}", "[null]", '[{"kind":"keeper_split"}]',
                '[{"kind":"keeper_split","pile":"pile1","already":"bad"}]',
                '[{"kind":"partition","spec":"pile1|pile2"},{"kind":"unknown"}]',
                '[{"kind":"partition","spec":"pile1"}]',
            ):
                with self.subTest(damaged=damaged):
                    with open(path, "w") as f:
                        f.write(damaged)
                    with mock.patch.object(supervisor, "_scenario"):
                        with self.assertRaisesRegex(supervisor.SupervisorError, "macros.json"):
                            supervisor.cmd_heal(cluster, argparse.Namespace())
                    cluster.request.assert_not_called()
                    with open(path) as f:
                        self.assertEqual(f.read(), damaged)

    def test_failed_heal_preserves_macro_record_for_retry(self):
        with tempfile.TemporaryDirectory() as root:
            run = os.path.join(root, "run")
            os.makedirs(run)
            Topology(["pile1", "pile2"], 3).save(os.path.join(run, "topology.yaml"))
            cluster = supervisor.Cluster(run)
            cluster._save_macros([{"kind": "keeper_split", "pile": "pile1", "already": []}])
            cluster.live_piles = lambda: ["pile1"]
            cluster.alive = lambda pile: True
            attempts = []

            def request(pile, method, path, body):
                if path == "/control":
                    attempts.append(body)
                    if len(attempts) == 1:
                        raise supervisor.SupervisorError("temporarily unavailable")
                return {}

            cluster.request = request
            with mock.patch.object(supervisor, "_scenario"):
                try:
                    supervisor.cmd_heal(cluster, argparse.Namespace())
                except supervisor.SupervisorError:
                    pass
                self.assertTrue(cluster._macros(), "failed undo must stay recorded for a later heal")
                attempts.clear()
                cluster.request = lambda *args, **kwargs: {}
                supervisor.cmd_heal(cluster, argparse.Namespace())
            self.assertEqual(cluster._macros(), [])

    def test_lost_keeper_split_reply_can_be_healed_after_reloading_supervisor(self):
        with tempfile.TemporaryDirectory() as run:
            topology = Topology(["pile1", "pile2"], 3)
            topology.save(os.path.join(run, "topology.yaml"))
            labels = [node.label for node in topology.pile("pile1").nodes]
            unavailable = {label: label == labels[0] for label in labels}
            cluster = supervisor.Cluster(run)

            def request(pile, method, path, body=None):
                if path == "/state":
                    return {"nodes": [{"label": label, "faults": {"unavailable": on}}
                                      for label, on in unavailable.items()]}
                if path == "/control":
                    unavailable.update({label: True for label in labels})
                    raise supervisor.SupervisorError("reply lost after applying keeper split")
                return {}

            cluster.request = request
            with mock.patch.object(supervisor, "_scenario"):
                with self.assertRaisesRegex(supervisor.SupervisorError, "reply lost"):
                    supervisor.cmd_keeper_split(cluster, argparse.Namespace(pile="pile1"))
            self.assertTrue(all(unavailable.values()))
            retried = supervisor.Cluster(run)
            retried.request = request
            with mock.patch.object(supervisor, "_scenario"):
                with self.assertRaisesRegex(supervisor.SupervisorError, "reply lost"):
                    supervisor.cmd_keeper_split(retried, argparse.Namespace(pile="pile1"))
            self.assertEqual(retried._macros(), [
                {"kind": "keeper_split", "pile": "pile1", "already": [labels[0]]}])
            recovered = supervisor.Cluster(run)
            recovered.live_piles = lambda: ["pile1"]
            recovered.alive = lambda pile: True

            def heal(pile, method, path, body):
                if path == "/control":
                    unavailable[body["label"]] = body["on"]
                return {}

            recovered.request = heal
            with mock.patch.object(supervisor, "_scenario"):
                supervisor.cmd_heal(recovered, argparse.Namespace())
            self.assertEqual(unavailable, {label: label == labels[0] for label in labels})
            self.assertEqual(recovered._macros(), [])

    def test_undelivered_keeper_split_reports_intent_and_can_be_revived_or_healed(self):
        for heal_first in (False, True):
            with self.subTest(heal_first=heal_first), tempfile.TemporaryDirectory() as run:
                topology = Topology(["pile1", "pile2"], 3)
                topology.save(os.path.join(run, "topology.yaml"))
                unavailable = {node.label: False for node in topology.pile("pile1").nodes}
                cluster = supervisor.Cluster(run)

                def request(pile, method, path, body=None):
                    if path == "/state":
                        return {"nodes": [{"label": label, "faults": {"unavailable": on}}
                                          for label, on in unavailable.items()]}
                    raise supervisor.SupervisorError("instance died before receiving the fault")

                cluster.request = request
                with self.assertRaises(supervisor.PartialMutationError) as failed:
                    supervisor.cmd_keeper_split(cluster, argparse.Namespace(pile="pile1"))
                self.assertFalse(any(unavailable.values()))
                self.assertTrue(failed.exception.report["uncertain"])
                self.assertTrue(failed.exception.report["recorded_intent"])
                for hint in ("revive", "heal"):
                    self.assertIn(hint, failed.exception.report["recovery"])
                    self.assertIn(hint, str(failed.exception))

                recovered = supervisor.Cluster(run)
                running = False
                recovered.alive = lambda pile: running
                recovered.live_piles = lambda: ["pile1"] if running else []

                def restored_request(pile, method, path, body):
                    if path == "/control":
                        labels = unavailable if body.get("all") else [body["label"]]
                        unavailable.update({label: body["on"] for label in labels})
                    return {}

                def spawn(pile):
                    nonlocal running
                    running = True
                    return mock.Mock()

                recovered.request = restored_request
                with mock.patch.object(supervisor, "_scenario"), mock.patch.object(
                        recovered, "spawn", side_effect=spawn), mock.patch.object(recovered, "wait_responsive"):
                    if heal_first:
                        supervisor.cmd_heal(recovered, argparse.Namespace())
                    supervisor.cmd_revive(recovered, argparse.Namespace(pile="pile1"))
                    self.assertEqual(list(unavailable.values()), [not heal_first] * len(unavailable))
                    supervisor.cmd_heal(recovered, argparse.Namespace())
                self.assertFalse(any(unavailable.values()))
                self.assertEqual(recovered._macros(), [])

    def test_keeper_split_record_failure_does_not_apply_fault(self):
        with tempfile.TemporaryDirectory() as run:
            Topology(["pile1", "pile2"], 3).save(os.path.join(run, "topology.yaml"))
            cluster = supervisor.Cluster(run)
            with mock.patch.object(cluster, "request", return_value={"nodes": []}) as request, mock.patch.object(
                    cluster, "_save_macros", side_effect=OSError("could not save macro")):
                with self.assertRaisesRegex(supervisor.SupervisorError, "could not save macro"):
                    supervisor.cmd_keeper_split(cluster, argparse.Namespace(pile="pile1"))
            request.assert_called_once_with("pile1", "GET", "/state")

    def test_manual_cancel_cannot_release_a_running_reset(self):
        with tempfile.TemporaryDirectory() as run:
            cluster = supervisor.Cluster(run)
            args = argparse.Namespace(pile="pile1", reset_id="active")

            @supervisor._serialize_macros
            def while_locked(cluster):
                with self.assertRaisesRegex(supervisor.SupervisorError, "operation is in progress"):
                    supervisor.cmd_reset_cancel(cluster, args)

            with mock.patch.object(cluster, "request") as request:
                while_locked(cluster)
                request.assert_not_called()

    def test_reset_interrupted_during_first_resume_keeps_recovery_record(self):
        with tempfile.TemporaryDirectory() as run:
            piles = ["pile1", "pile2"]
            Topology(piles, 1).save(os.path.join(run, "topology.yaml"))
            cluster = supervisor.Cluster(run)
            pending = {}
            records = []

            def request(pile, method, path, body=None):
                if path == "/reset-prepare":
                    with open(cluster.path("reset-%s.json" % body["reset_id"])) as f:
                        records.append(json.load(f))
                    pending[pile] = body["reset_id"]
                if path == "/reset-cancel":
                    if pending.get(pile) == body["reset_id"]:
                        del pending[pile]
                    if pile == "pile1":
                        raise KeyboardInterrupt
                return {"generation": 1}

            with mock.patch.object(cluster, "alive", return_value=True), mock.patch.object(
                    cluster, "pid", return_value=123), mock.patch.object(supervisor, "_signal"), mock.patch.object(
                    cluster, "request", side_effect=request), mock.patch.object(supervisor, "Cluster", return_value=cluster):
                with self.assertRaises(KeyboardInterrupt):
                    supervisor.main(["reset"])
                self.assertEqual(list(pending), ["pile2"])
                with open(cluster.path("reset-%s.json" % pending["pile2"])) as f:
                    record = json.load(f)
                self.assertEqual(record, {"reset_id": pending["pile2"], "piles": piles})
                self.assertEqual(records, [record, record])
                with mock.patch.object(supervisor, "_print"):
                    self.assertEqual(supervisor.main(["reset-cancel", "pile2", record["reset_id"]]), 0)
                self.assertFalse(pending)

    def test_reset_cancels_every_attempted_barrier_and_preserves_prepare_error(self):
        class FakeCluster:
            def piles(self):
                return ["pile1", "pile2"]

            def alive(self, pile):
                return True

            def pid(self, pile):
                return 123

            def request(self, pile, method, path, body=None, timeout=5.0):
                calls.append((pile, path))
                if path == "/reset-prepare" and pile == "pile2":
                    raise supervisor.SupervisorError("lost prepare reply")
                if path == "/reset-cancel" and pile == "pile1":
                    raise supervisor.SupervisorError("cancel also failed")
                return {}

        calls = []
        cluster = FakeCluster()
        run = tempfile.TemporaryDirectory()
        self.addCleanup(run.cleanup)
        cluster.run = run.name
        cluster.path = supervisor.Cluster(cluster.run).path
        with mock.patch.object(supervisor, "_signal"), mock.patch.object(supervisor, "_scenario"):
            with self.assertRaisesRegex(supervisor.SupervisorError, "lost prepare reply"):
                supervisor.cmd_reset(cluster, argparse.Namespace())
        self.assertEqual([pile for pile, path in calls if path == "/reset-cancel"], ["pile1", "pile2"])

    def test_cli_can_retry_cleanup_after_lost_cancel(self):
        cluster = mock.Mock()
        cluster.run = self.enterContext(tempfile.TemporaryDirectory())
        cluster.path = supervisor.Cluster(cluster.run).path
        cluster.piles.return_value = ["pile1"]
        cluster.pile.return_value = "pile1"
        cluster.request.side_effect = [{}, {"generation": 1}, {}, supervisor.SupervisorError("timeout")]
        stderr = io.StringIO()
        with mock.patch.object(supervisor, "Cluster", return_value=cluster), mock.patch.object(
                supervisor, "_signal"), mock.patch.object(sys, "stderr", stderr), mock.patch.object(supervisor, "_print"):
            self.assertEqual(supervisor.main(["reset"]), 1)
            owner = cluster.request.call_args.args[3]
            self.assertIn("reset_id=" + owner["reset_id"], stderr.getvalue())
            self.assertIn("pile1", stderr.getvalue())
            cluster.request.side_effect = None
            cluster.request.return_value = {"reset_pending": False}
            self.assertEqual(supervisor.main(["reset-cancel", "pile1", owner["reset_id"]]), 0)
            cluster.request.assert_called_with("pile1", "POST", "/reset-cancel", owner)

    def test_reset_surfaces_resume_failure_after_successful_local_resets(self):
        class FakeCluster:
            def piles(self):
                return ["pile1", "pile2"]

            def alive(self, pile):
                return True

            def pid(self, pile):
                return 123

            def request(self, pile, method, path, body=None, timeout=5.0):
                calls.append((pile, path, body))
                if path == "/state":
                    return {"generation": 4, "max_generation": 9}
                if path == "/reset-cancel" and pile == "pile2":
                    raise supervisor.SupervisorError("cancel unavailable")
                return {}

            def _save_macros(self, macros):
                pass

        calls = []
        cluster = FakeCluster()
        run = tempfile.TemporaryDirectory()
        self.addCleanup(run.cleanup)
        cluster.run = run.name
        cluster.path = supervisor.Cluster(cluster.run).path
        with mock.patch.object(supervisor, "_signal"), mock.patch.object(supervisor, "_scenario"), mock.patch.object(
                supervisor, "_print"):
            with self.assertRaisesRegex(supervisor.SupervisorError, "could not resume piles"):
                supervisor.cmd_reset(cluster, argparse.Namespace())
        resets = [(pile, body) for pile, path, body in calls if path == "/reset-local"]
        owner = next(body for _, path, body in calls if path == "/reset-prepare")
        self.assertTrue(owner["reset_id"])
        self.assertEqual([body for _, path, body in calls if path in ("/reset-prepare", "/reset-cancel")],
                         [owner] * 4)
        expected = dict(owner, generation=10)
        self.assertCountEqual(resets, [("pile1", expected), ("pile2", expected)])
        self.assertEqual([pile for pile, path, _ in calls if path == "/reset-cancel"], ["pile1", "pile2"])


if __name__ == "__main__":
    unittest.main()
