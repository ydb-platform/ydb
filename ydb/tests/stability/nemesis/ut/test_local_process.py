import os
import shutil
import subprocess

import pytest

from ydb.tests.stability.nemesis.internal.agent.nemesis.local_process import ProcessController, ProcessSpec
from ydb.tests.stability.nemesis.internal.orchestrator.nemesis.chaos_target import ChaosTarget


@pytest.fixture
def spawn():
    python = shutil.which("python3")
    if not python or not hasattr(os, "pidfd_open"):
        pytest.skip("Linux pidfd and a standalone python3 are required")
    children = []

    def start(port):
        child = subprocess.Popen([python, "-c", "import time; time.sleep(3600)", "server",
                                  "--ic-port", str(port), "--mon-port", str(port + 1000)])
        children.append(child)
        return child, ProcessSpec.from_viewer(child.pid, port, port + 1000, kind="node", node_id=1)

    yield start
    for child in children:
        if child.poll() is None:
            child.kill()
        child.wait(timeout=5)


def test_suspend_and_restore_same_process(spawn):
    _, spec = spawn(19001)
    neighbor, other = spawn(19002)
    with pytest.raises(ValueError, match="does not match"):
        ProcessSpec.from_viewer(neighbor.pid, 19001, 20001, kind="node", node_id=1)
    target = ChaosTarget.for_node("localhost", node_id=1, ic_port=19001)
    controller = ProcessController([spec])
    controller.suspend(target)
    assert spec.state() == "T" and other.state() not in (None, "T")
    controller.restore(target)
    controller.restore(target)
    assert spec.state() not in (None, "T")


def test_restore_after_exit_leaves_replacement_paused(spawn):
    child, spec = spawn(19001)
    target = ChaosTarget.for_node("localhost", node_id=1, ic_port=19001)
    controller = ProcessController([spec])
    controller.suspend(target)
    child.kill()
    child.wait(timeout=5)

    _, successor = spawn(19001)
    owner = ProcessController([successor])
    owner.suspend(target)
    controller.restore(target)
    assert successor.state() == "T"
    owner.restore(target)
