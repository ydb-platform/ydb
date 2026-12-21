from unittest.mock import patch

import pytest

from ydb.tests.stability.tests import all_workloads


@pytest.mark.parametrize(
    "param, bridge, expected",
    [
        ("cluster_path", True, True),
        ("yaml-config", True, True),
        ("cluster_path", False, False),
        ("yaml-config", False, False),
        (None, False, False),
    ],
)
def test_bridge_workload_args(tmp_path, param, bridge, expected):
    config = tmp_path / "cluster.yaml"
    config.write_text("config: {bridge_config: {piles: [{name: a}, {name: b}]}}" if bridge else "config: {}")
    params = {param: str(config)} if param else {}
    with patch.object(all_workloads, "_all_stress_utils", None), patch.object(
        all_workloads.yatest.common, "get_param", params.get
    ):
        all_workloads._init_stress_utils()
        args = all_workloads.get_stress_util("Streaming", [])["args"]
        broker_args = all_workloads.get_stress_util("NodeBroker", [])["args"]
    assert ("{bridge_pile_arg}" in broker_args) == expected
    assert ("--row-only-joins" in args) == expected
    assert "--cleanup-prefix" in args
    assert args[args.index("--runner-grace-seconds") + 1] == "{workload_timeout_grace}"
