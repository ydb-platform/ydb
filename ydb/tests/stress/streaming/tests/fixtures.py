import os

import yatest.common

from ydb.tests.library.stress.fixtures import StressFixture


class StreamingStressFixture(StressFixture):
    def run_workload(self, mode, path, partitions, token=None):
        cmd = [
            yatest.common.binary_path(os.environ["YDB_TEST_PATH"]),
            mode,
            "--endpoint",
            f"localhost:{self.cluster.nodes[1].port}",
            "--database",
            self.database,
            "--path",
            path,
            "--duration",
            self.base_duration,
            "--partitions-count",
            str(partitions),
        ]
        nodes = self.cluster.slots or self.cluster.nodes
        for node in nodes.values():
            cmd.extend(["--mon-endpoint", f"http://localhost:{node.mon_port}"])
        env = {**os.environ, "YDB_ACCESS_TOKEN_CREDENTIALS": token} if token else None
        yatest.common.execute(cmd, env=env)
