"""Standalone C++ skipper configuration and process launch."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from ydb.apps.bridge_skipper.ydbd_mock.lib import supervisor
from ydb.apps.bridge_skipper.ydbd_mock.lib.topology import Topology


class SkipperLauncherTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.cluster = supervisor.Cluster(temp.name)
        Topology(["a", "", "c"], 2).save(self.cluster.path("topology.yaml"))
        Path(self.cluster.path("cluster.json")).write_text(json.dumps({"cluster_id": "mock-session"}))

    def args(self, *extra):
        return supervisor.build_parser().parse_args([
            "--run-dir", self.cluster.run, "skipper", "--binary", "/mock/bridge_skipper", *extra])

    def test_launch_uses_direct_endpoints_and_cluster_specific_state(self):
        with mock.patch.object(supervisor.os, "execv") as execute:
            supervisor.cmd_skipper(self.cluster, self.args())
        binary, argv = execute.call_args.args
        self.assertEqual(binary, "/mock/bridge_skipper")
        config = json.loads(Path(argv[argv.index("--config") + 1]).read_text())
        self.assertEqual(config["cluster_id"], "mock-session")
        self.assertNotIn("mode", config)
        self.assertEqual(config["endpoints"], {
            pile.name: ["grpc://" + node.endpoint for node in pile.nodes]
            for pile in self.cluster.topology.piles})
        self.assertEqual(argv[argv.index("--state-dir") + 1], self.cluster.path("bridge_skipper", "mock-session"))

        Path(self.cluster.path("cluster.json")).write_text(json.dumps({"cluster_id": "second-session"}))
        with mock.patch.object(supervisor.os, "execv") as execute:
            supervisor.cmd_skipper(self.cluster, self.args())
        argv = execute.call_args.args[1]
        self.assertEqual(argv[argv.index("--state-dir") + 1], self.cluster.path("bridge_skipper", "second-session"))

    def test_ipv6_endpoints_are_written_to_the_map_and_skipper_config(self):
        source = self.cluster.path("ipv6.yaml")
        Topology(["a"], 1, host="::1").save(source)
        args = supervisor.build_parser().parse_args(["up", "--topology", source])
        with mock.patch.object(self.cluster, "alive", return_value=False), mock.patch.object(
                self.cluster, "spawn", return_value=mock.Mock(pid=123)), mock.patch.object(
                self.cluster, "wait_responsive"), mock.patch.object(supervisor, "_print"):
            supervisor.cmd_up(self.cluster, args)
        endpoint_map = json.loads(Path(self.cluster.path("endpoint_map.json")).read_text())
        self.assertEqual(endpoint_map, {"mock-a-1": "[::1]:22100"})
        with mock.patch.object(supervisor.os, "execv") as execute:
            supervisor.cmd_skipper(self.cluster, self.args())
        argv = execute.call_args.args[1]
        config = json.loads(Path(argv[argv.index("--config") + 1]).read_text())
        self.assertEqual(config["endpoints"], {"a": ["grpc://[::1]:22100"]})

    def test_listener_is_explicit_and_mode_has_no_config_override(self):
        with mock.patch.object(supervisor.os, "execv") as execute:
            supervisor.cmd_skipper(self.cluster, self.args("--listen", "127.0.0.1:18080"))
        argv = execute.call_args.args[1]
        config = json.loads(Path(argv[argv.index("--config") + 1]).read_text())
        self.assertNotIn("mode", config)
        self.assertEqual(config["http"]["listen"], "127.0.0.1:18080")

    def test_mode_flag_is_rejected_instead_of_overriding_persisted_mode(self):
        with self.assertRaises(SystemExit):
            self.args("--mode", "auto")
