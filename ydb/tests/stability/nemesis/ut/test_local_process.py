import os
import shutil
import subprocess

import pytest

from ydb.tests.stability.nemesis.internal.agent.nemesis.local_process import ProcessController, ProcessSpec
from ydb.tests.stability.nemesis.internal.orchestrator.nemesis.chaos_target import ChaosTarget


@pytest.fixture
def processes(tmp_path):
    python = shutil.which("python3")
    if not python or not hasattr(os, "pidfd_open"):
        pytest.skip("Linux pidfd and a standalone python3 are required")
    # Give this test its own executable identity, including during parallel runs.
    python = shutil.copy(python, tmp_path / "test-process")
    children = []

    def spawn(port):
        argv = [python, "-c", "import time; time.sleep(3600)", "server", "--ic-port", str(port), "--mon-port", str(port + 1000)]
        child = subprocess.Popen(argv, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        children.append(child)
        spec = ProcessSpec("localhost", "node", port, None, port, str(python),
                           "r1", "dc1", 0, os.getuid(), {"argv": argv, "cwd": str(tmp_path)})
        controller = ProcessController([spec], timeout=3)
        controller._wait(lambda: controller._read(child.pid, spec) is not None, "test child did not start")
        return child, spec

    yield spawn
    for child in children:
        if child.poll() is None:
            child.kill()
        child.wait(timeout=5)


def target(spec):
    return ChaosTarget.for_node(spec.host, node_id=spec.node_id, ic_port=spec.ic_port)


def test_suspend_exact_process_and_idempotent_restore(processes):
    child, spec = processes(19001)
    other, other_spec = processes(19002)
    controller = ProcessController([spec, other_spec], timeout=3)
    controller.inject(target(spec), "suspend")
    assert controller.discover(spec).state == "T"
    assert controller.discover(other_spec).state != "T"
    controller.restore(target(spec))
    controller.restore(target(spec))
    assert controller.discover(spec).state != "T"
    assert child.poll() is None and other.poll() is None


def test_viewer_identity_rejects_neighbor_and_restart(processes):
    child, _ = processes(19001)
    neighbor, _ = processes(19002)
    placement = dict(kind="node", node_id=1, slot_idx=None, rack="1", datacenter="dc", bridge_pile_id=None)
    with pytest.raises(ValueError, match="does not match"):
        ProcessSpec.from_viewer(neighbor.pid, 19001, 20001, **placement)
    spec = ProcessSpec.from_viewer(child.pid, 19001, 20001, **placement)
    with pytest.raises(ValueError, match="restart recipe"):
        ProcessController([spec]).inject(target(spec), "kill")
