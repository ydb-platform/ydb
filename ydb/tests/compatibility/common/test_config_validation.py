import json
from urllib.request import urlopen

import grpc
import pytest
import yaml

from ydb.public.api.grpc.ydb_config_v1_pb2_grpc import ConfigServiceStub
from ydb.public.api.protos.ydb_config_pb2 import FetchConfigRequest, FetchConfigResult, ReplaceConfigRequest
from ydb.public.api.protos.ydb_status_codes_pb2 import StatusIds
from ydb.tests.library.common.types import Erasure
from ydb.tests.library.common.wait_for import retry_assertions
from ydb.tests.library.compatibility.fixtures import RestartToAnotherVersionFixture, inter_stable_binary_path
from ydb.tests.library.harness.param_constants import kikimr_driver_path


def distconf_state(node):
    url = f"http://{node.host}:{node.mon_port}/actors/nodewarden?page=distconf&json=1"
    try:
        with urlopen(url, timeout=2) as response:
            state = json.load(response)
    except (OSError, ValueError) as error:
        raise AssertionError(f"Cannot read Distconf JSON from {url}: {error}") from error
    assert state.get("self_node_id") == node.node_id, (url, state)
    return state


@pytest.mark.parametrize("base_setup", [[inter_stable_binary_path]], ids=["stable"], indirect=True)
class TestConfigValidation(RestartToAnotherVersionFixture):
    @pytest.fixture(autouse=True)
    def setup(self):
        yield from self.setup_cluster(
            erasure=Erasure.MIRROR_3_DC,
            nodes=3,
            use_self_management=True,
            use_config_store=True,
            separate_node_configs=True,
        )

    def test_main_config_dry_run_fails_closed(self):
        nodes = self.cluster.nodes
        metadata = (("x-ydb-database", self.database_path),)

        def find_root():
            states = {node_id: distconf_state(node) for node_id, node in nodes.items()}
            roots = [node_id for node_id, state in states.items() if state.get("scepter")]
            assert len(roots) == 1, {node_id: state.get("root_state") for node_id, state in states.items()}
            return nodes[roots[0]]

        stable_root = retry_assertions(find_root, timeout_seconds=30)

        # Keep a stable quorum online while replacing only a follower.
        ingress = next(node for node in nodes.values() if node != stable_root)
        self.stop_driver()
        ingress.stop()
        ingress.binary_path = kikimr_driver_path()
        ingress.start()

        def find_stable_executor():
            binding = distconf_state(ingress).get("binding") or {}
            executor = nodes.get(binding.get("root_node_id"))
            assert executor is not None and executor != ingress, binding
            assert executor.binary_path == inter_stable_binary_path
            assert distconf_state(executor).get("scepter"), "The stable executor lost its Distconf scepter"
            return executor

        def fetch_config(node):
            request = FetchConfigRequest()
            request.all.SetInParent()
            with grpc.insecure_channel(node.endpoint) as channel:
                operation = ConfigServiceStub(channel).FetchConfig(request, timeout=30).operation
            assert operation.status == StatusIds.SUCCESS, operation
            result = FetchConfigResult()
            assert operation.result.Unpack(result), operation
            return result

        executor = retry_assertions(find_stable_executor, timeout_seconds=30)
        active = fetch_config(executor)
        persisted = executor.read_node_config()
        configs = [item.config for item in active.config if item.identity.WhichOneof("type") == "main"]
        assert len(configs) == 1, active
        candidate = yaml.safe_load(configs[0])
        candidate["metadata"]["version"] += 1
        log = candidate["config"].setdefault("log_config", {})
        log["default_level"] = 6 if log.get("default_level") != 6 else 4
        request = ReplaceConfigRequest(replace=yaml.safe_dump(candidate, sort_keys=False), dry_run=True)

        assert find_stable_executor() is executor
        with grpc.insecure_channel(ingress.endpoint) as channel:
            operation = ConfigServiceStub(channel).ReplaceConfig(request, metadata=metadata, timeout=30).operation
        assert find_stable_executor() is executor

        # Stable versions that precede the validation operation decode it as an unset oneof.
        if operation.status != StatusIds.SUCCESS:
            assert operation.status == StatusIds.INTERNAL_ERROR, operation
            assert any("Request field not set" in issue.message for issue in operation.issues), operation
        assert fetch_config(executor) == active
        assert executor.read_node_config() == persisted
