import json
from subprocess import DEVNULL
from urllib.request import urlopen

import grpc
import pytest
import yaml

import yatest.common
from ydb.public.api.grpc.ydb_config_v1_pb2_grpc import ConfigServiceStub
from ydb.public.api.protos.ydb_config_pb2 import ReplaceConfigRequest
from ydb.tests.library.common.types import Erasure
from ydb.tests.library.common.wait_for import wait_for
from ydb.tests.library.compatibility.fixtures import RestartToAnotherVersionFixture, inter_stable_binary_path
from ydb.tests.library.harness.param_constants import kikimr_driver_path, ydb_cli_path


def distconf_state(node):
    try:
        with urlopen(f"http://{node.host}:{node.mon_port}/actors/nodewarden?page=distconf&json", timeout=2) as response:
            return json.load(response)
    except (OSError, ValueError):
        return {}


@pytest.mark.parametrize("base_setup", [[inter_stable_binary_path]], ids=["stable"], indirect=True)
class TestConfigValidation(RestartToAnotherVersionFixture):
    @pytest.fixture(autouse=True)
    def setup(self):
        yield from self.setup_cluster(
            erasure=Erasure.MIRROR_3_DC,
            nodes=3,
            use_self_management=True,
            extra_grpc_services=["config"],
            simple_config=True,
            use_config_store=True,
            separate_node_configs=True,
        )

    def test_main_config_dry_run_fails_closed(self, tmp_path):
        nodes = self.cluster.nodes
        # The stable test binary advances as new versions are released.
        with grpc.insecure_channel(nodes[1].endpoint) as channel:
            try:
                ConfigServiceStub(channel).ValidateConfig(ReplaceConfigRequest(), timeout=10)
            except grpc.RpcError as error:
                assert error.code() == grpc.StatusCode.UNIMPLEMENTED
            else:
                pytest.skip("Stable server already supports ValidateConfig")

        def run_config(node, *args, **kwargs):
            return yatest.common.execute(
                [ydb_cli_path(), "--no-discovery", "-e", f"grpc://{node.endpoint}", "-d", self.database_path,
                 "admin", "cluster", "config", *args],
                stdin=DEVNULL,
                timeout=30,
                text=True,
                **kwargs,
            )

        root = None

        def find_root():
            nonlocal root
            root = next((node for node in nodes.values() if distconf_state(node).get("scepter")), None)
            return root is not None

        assert wait_for(find_root, timeout_seconds=30), "No Distconf root on the stable cluster"
        active = run_config(root, "fetch").stdout
        persisted = root.read_node_config()
        changed = yaml.safe_load(active)
        changed["metadata"]["version"] += 1
        log = changed["config"].setdefault("log_config", {})
        log["default_level"] = 6 if log.get("default_level") != 6 else 4
        candidate = tmp_path / "config.yaml"
        candidate.write_text(yaml.safe_dump(changed, sort_keys=False), encoding="utf-8")

        def assert_validation_failure(node, expected):
            result = run_config(node, "replace", "--dry-run", "--force", "-f", str(candidate), check_exit_code=False)
            assert result.exit_code == 1
            assert expected in result.stderr, result.stderr
            assert "Fallback to DynamicConfig API" not in result.stderr

        assert_validation_failure(root, "CLIENT_CALL_UNIMPLEMENTED")
        assert run_config(root, "fetch").stdout == active
        assert root.read_node_config() == persisted

        # Keep a stable quorum online while replacing only a follower.
        ingress = next(node for node in nodes.values() if node != root)
        ingress.stop()
        ingress.binary_path = kikimr_driver_path()
        ingress.start()
        stable_node_ids = set(nodes) - {ingress.node_id}
        bound_root_id = None

        def check_stable_root_binding():
            nonlocal bound_root_id
            binding = distconf_state(ingress).get("binding") or {}
            bound_root_id = binding.get("root_node_id")
            return bound_root_id in stable_node_ids

        assert wait_for(check_stable_root_binding, timeout_seconds=30), "Current node did not bind to a stable root"
        executor = nodes[bound_root_id]
        persisted = executor.read_node_config()
        assert run_config(executor, "fetch").stdout == active

        # The stable root decodes the unknown validation operation as an unset oneof.
        assert_validation_failure(ingress, "Request field not set")
        assert run_config(executor, "fetch").stdout == active
        assert executor.read_node_config() == persisted
