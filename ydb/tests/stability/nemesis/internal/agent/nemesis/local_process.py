"""Suspend and resume a viewer-identified local YDB process using a Linux pidfd."""
from __future__ import annotations

import os
from pathlib import Path
import signal
import threading
import time
from dataclasses import dataclass


def command_port(argv, option):
    ports = []
    for i, arg in enumerate(argv):
        if arg == option and i + 1 < len(argv):
            ports.append(int(argv[i + 1]))
        elif arg.startswith(option + "="):
            ports.append(int(arg.split("=", 1)[1]))
    return ports[0] if len(ports) == 1 else None


@dataclass(frozen=True)
class ProcessSpec:
    kind: str
    node_id: int
    ic_port: int
    executable: str
    process_identity: tuple[int, int]

    @classmethod
    def from_viewer(cls, pid, port, viewer_port, *, kind, node_id):
        path = Path("/proc") / str(pid)
        try:
            starttime = int((path / "stat").read_text().rsplit(")", 1)[1].split()[19])
            uid = path.stat().st_uid
            argv = [os.fsdecode(a) for a in (path / "cmdline").read_bytes().split(b"\0") if a]
            executable = str((path / "exe").resolve(strict=True))
        except OSError as error:
            raise ValueError(f"Viewer PID {pid} is unavailable locally") from error
        if (uid != os.geteuid() or "server" not in argv[1:] or command_port(argv, "--ic-port") != port
                or command_port(argv, "--mon-port") != viewer_port):
            raise ValueError(f"Viewer PID {pid} does not match the local YDB process on IC port {port}")
        return cls(kind, node_id, port, executable, (pid, starttime))

    def state(self):
        pid, starttime = self.process_identity
        try:
            stat = (Path("/proc") / str(pid) / "stat").read_text().rsplit(")", 1)[1].split()
        except (FileNotFoundError, ProcessLookupError):
            return None
        return stat[0] if int(stat[19]) == starttime and stat[0] != "Z" else None


class ProcessController:
    def __init__(self, specs, *, timeout=15):
        self.specs = tuple(specs)
        self._timeout = timeout
        self._lock = threading.Lock()
        self._suspended = {}

    def replace_specs(self, specs):
        with self._lock:
            if self._suspended:
                return False
            self.specs = tuple(specs)
            return True

    def spec_for(self, target):
        found = [s for s in self.specs if target.host == "localhost" and s.kind == target.kind.value == "node"
                 and (target.ic_port is None or target.ic_port == s.ic_port)
                 and (target.node_id is None or target.node_id == s.node_id)]
        if len(found) != 1:
            raise ValueError("Target does not resolve to exactly one local node")
        return found[0]

    def _wait(self, predicate, message):
        deadline = time.monotonic() + self._timeout
        while not predicate():
            if time.monotonic() >= deadline:
                raise TimeoutError(message)
            time.sleep(0.05)

    def suspend(self, target):
        with self._lock:
            spec = self.spec_for(target)
            if spec in self._suspended:
                raise RuntimeError("Local process already suspended by Nemesis")
            pid, _ = spec.process_identity
            path = Path("/proc") / str(pid)
            fd = os.pidfd_open(pid)
            try:
                argv = [os.fsdecode(a) for a in (path / "cmdline").read_bytes().split(b"\0") if a]
                if (spec.state() in (None, "T", "t") or path.stat().st_uid != os.geteuid()
                        or not (path / "exe").samefile(spec.executable) or command_port(argv, "--ic-port") != spec.ic_port):
                    raise RuntimeError("Local process changed or is already stopped")
                signal.pidfd_send_signal(fd, signal.SIGSTOP)
            except BaseException:
                os.close(fd)
                raise
            # Keep the descriptor for restore even if confirmation times out.
            self._suspended[spec] = fd
            self._wait(lambda: spec.state() in ("T", "t"), "Process did not suspend")

    def restore(self, target):
        with self._lock:
            spec = self.spec_for(target)
            fd = self._suspended.get(spec)
            if fd is None:
                return
            try:
                signal.pidfd_send_signal(fd, signal.SIGCONT)
            except ProcessLookupError:
                pass  # The suspended process exited. Its successor must be left alone.
            self._wait(lambda: spec.state() not in ("T", "t"), "Process is still suspended")
            os.close(self._suspended.pop(spec))


class LocalProcessRunner:
    def __init__(self, controller):
        self.controller = controller

    def inject_fault(self, payload):
        from ydb.tests.stability.nemesis.internal.nemesis.runners.target_payload import target_from_payload
        self.controller.suspend(target_from_payload(payload))

    def extract_fault(self, payload):
        from ydb.tests.stability.nemesis.internal.nemesis.runners.target_payload import target_from_payload
        self.controller.restore(target_from_payload(payload))

    def on_failed_inject_fault(self):
        pass

    def on_failed_extract_fault(self):
        pass
