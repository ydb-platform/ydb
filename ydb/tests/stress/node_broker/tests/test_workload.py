# -*- coding: utf-8 -*-
import os
import threading
from unittest.mock import Mock
import yatest
import pytest

from ydb.tests.library.common.types import Erasure
from ydb.tests.library.harness.util import LogLevels


from ydb.tests.library.stress.fixtures import StressFixture
from ydb.tests.stress.node_broker.workload import WorkloadRegisterNode


@pytest.mark.parametrize("bridge_pile_name", [None, "pile-a"])
def test_registration_location(bridge_pile_name):
    client = Mock(database="/Root")
    options = {} if bridge_pile_name is None else {"bridge_pile_name": bridge_pile_name}
    workload = WorkloadRegisterNode(client, threading.Event(), **options)

    workload._register_node(2135)

    client.driver.assert_called_once()
    request = client.driver.call_args.args[0]
    assert request.resolve_host == "localhost"
    assert request.address == "594f:10c7:ad54:eada:99eb:7b5b:eec2:4490"
    location = request.location
    assert location.HasField("bridge_pile_name") == (bridge_pile_name is not None)
    if bridge_pile_name is not None:
        assert location.bridge_pile_name == bridge_pile_name
    else:
        assert request.host == "localhost"


def test_registration_host_is_stable_per_pile():
    client = Mock(database="/Root")

    for pile_name in ("pile-a", "pile-b", "pile-a"):
        workload = WorkloadRegisterNode(client, threading.Event(), bridge_pile_name=pile_name)
        workload._register_node(2135)

    first, other, repeated = [call.args[0] for call in client.driver.call_args_list]
    assert first.port == other.port == repeated.port == 2135
    assert first.host == repeated.host
    assert len({first.host, other.host, "localhost"}) == 3


class TestYdbWorkload(StressFixture):
    @pytest.fixture(autouse=True, scope="function")
    def setup(self):
        yield from self.setup_cluster(
            erasure=Erasure.MIRROR_3_DC,
            additional_log_configs={
                "NODE_BROKER": LogLevels.TRACE,
                "NAMESERVICE": LogLevels.TRACE,
            },
        )

    def test(self):
        cmd = [
            yatest.common.binary_path(os.getenv("YDB_TEST_PATH")),
            "--endpoint", self.endpoint,
            "--mon-endpoint", self.mon_endpoint,
            "--database", self.database,
            "--duration", self.base_duration,
        ]
        yatest.common.execute(cmd, wait=True)


class TestDeltaProtocol(StressFixture):
    @pytest.fixture(autouse=True, scope="function")
    def setup(self):
        yield from self.setup_cluster(
            erasure=Erasure.MIRROR_3_DC,
            additional_log_configs={
                "NODE_BROKER": LogLevels.TRACE,
                "NAMESERVICE": LogLevels.TRACE,
            },
            extra_feature_flags={
                "enable_node_broker_delta_protocol": True
            }
        )

    def test(self):
        cmd = [
            yatest.common.binary_path(os.getenv("YDB_TEST_PATH")),
            "--endpoint", f"grpc://localhost:{self.cluster.nodes[1].grpc_port}",
            "--mon-endpoint", f"http://localhost:{self.cluster.nodes[1].mon_port}",
            "--database", "/Root",
            "--duration", self.base_duration,
        ]
        yatest.common.execute(cmd, wait=True)
