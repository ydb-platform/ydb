# -*- coding: utf-8 -*-
import os
import re
import socket

import pytest
import yatest
import library.python.port_manager
from ydb.tests.library.common.types import Erasure

from ydb.tests.library.stress.fixtures import StressFixture


def test_tsserver_rejects_shared_port():
    with socket.socket(socket.AF_INET6, socket.SOCK_STREAM) as listener:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
        listener.bind(('::', 0))
        listener.listen()
        result = yatest.common.execute([
            yatest.common.binary_path("ydb/tools/tsserver/tsserver"),
            str(listener.getsockname()[1]),
        ], check_exit_code=False, timeout=10, text=True)
        assert result.exit_code == 1
        assert "failed to bind server socket" in result.stderr


class TestYdbTestShardWorkload(StressFixture):
    @pytest.fixture(autouse=True, scope="function")
    def setup(self):
        yield from self.setup_cluster(
            erasure=Erasure.MIRROR_3_DC,
            extra_grpc_services=['test_shard'],
            default_users={},
            enforce_user_token_requirement=False,
        )

    @pytest.mark.parametrize("auto_port", [False, True])
    def test(self, auto_port):
        port_manager = library.python.port_manager.PortManager()
        tsserver_port = "0" if auto_port else str(port_manager.get_port())
        mon_port = str(self.cluster.nodes[1].mon_port)

        result = yatest.common.execute([
            yatest.common.binary_path(os.environ["YDB_WORKLOAD_PATH"]),
            "--endpoint", self.endpoint,
            "--database", self.database,
            "--path", "testshard_workload",
            "--duration", self.base_duration,
            "--monitoring-port", mon_port,
            "--tsserver-port", tsserver_port,
        ], text=True)
        match = re.search(r"with tsserver port: (\d+)", result.stderr)
        assert match, result.stderr
        port = match.group(1)
        assert int(port) > 0
        if not auto_port:
            assert port == tsserver_port
        assert f"Started tsserver for {self.database}/testshard_workload on localhost:{port} " in result.stderr
