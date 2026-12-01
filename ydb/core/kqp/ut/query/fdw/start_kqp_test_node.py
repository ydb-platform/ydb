#!/usr/bin/env python3
"""Serve /Root from the pg-temp-plan-impl query test binary (macOS, LLDB and lsof)."""

import argparse
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import urllib.request


COUNTER = "table.query.compilation.fdw_temp_table_plan_hits"
TEST = "+KqpQuery::QueryCacheWithPoolTablePaths-NewRbo"


def endpoints(pid):
    listeners = subprocess.run(
        ["lsof", "-nP", "-a", "-p", str(pid), "-iTCP", "-sTCP:LISTEN", "-Fn"],
        text=True, capture_output=True, check=True,
    )
    names = {line[1:] for line in listeners.stdout.splitlines() if line.startswith("n")}
    # TServer::EnableGRpc(ui16) sets the host to localhost.
    grpc = {int(name.rsplit(":", 1)[1]) for name in names if name.startswith(("127.0.0.1:", "[::1]:"))}
    if len(grpc) != 1:
        raise RuntimeError(f"Expected one loopback gRPC port, found {sorted(grpc)}")
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    for port in sorted({int(name.rsplit(":", 1)[1]) for name in names if name.startswith("*:")}):
        monitor = f"http://127.0.0.1:{port}"
        try:
            with opener.open(monitor + "/counters/counters=ydb/json", timeout=1) as response:
                counters = {sensor["labels"].get("name") for sensor in json.load(response)["sensors"]}
        except (OSError, ValueError, KeyError):
            continue
        return grpc.pop(), port, counters
    raise RuntimeError("The test process has no listening YDB monitoring endpoint")


def serve(args):
    binary = args.binary.resolve(strict=True)
    if not os.access(binary, os.X_OK):
        raise ValueError(f"{binary} is not executable")
    if not shutil.which("lldb") or not shutil.which("lsof"):
        raise RuntimeError("This runner needs LLDB and lsof on PATH")
    with tempfile.TemporaryDirectory(prefix="fdw-kqp-") as workdir:
        log_path = Path(workdir) / "lldb.log"
        # Stop only the test thread after root scheme initialization. Actor-system,
        # gRPC and monitoring threads keep serving the same fresh in-memory node.
        lldb = [
            "lldb", "--batch",
            "-o", "breakpoint set --name NKikimr::NKqp::TKikimrRunner::Initialize",
            "-o", "run",
            "-o", "thread step-out",
            "-o", 'script assert lldb.thread.Suspend(); print("YDB_SERVER_PID", lldb.process.GetProcessID(), flush=True)',
            "-o", "continue", "--", str(binary), TEST,
        ]
        with log_path.open("w") as log:
            process = subprocess.Popen(lldb, cwd=workdir, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        pid = None
        try:
            deadline = time.monotonic() + 150
            while time.monotonic() < deadline:
                contents = log_path.read_text(errors="replace")
                if process.poll() is not None:
                    raise RuntimeError("LLDB exited during startup:\n" + contents[-3000:])
                found = re.search(r"^YDB_SERVER_PID (\d+)$", contents, re.MULTILINE)
                if found:
                    pid = int(found[1])
                    break
                time.sleep(0.25)
            if pid is None:
                raise RuntimeError("Timed out waiting for the test node:\n" + contents[-3000:])
            grpc, monitor_port, counters = endpoints(pid)
            monitor = f"http://127.0.0.1:{monitor_port}"
            if not args.baseline and COUNTER not in counters:
                raise RuntimeError(f"Missing {COUNTER} on {monitor}. Rebuild the branch test binary.")
            if args.ready_file:
                # Publish both ports together for a concurrently waiting FDW client.
                with tempfile.NamedTemporaryFile("w", dir=args.ready_file.parent, delete=False) as ready:
                    json.dump({"grpc_port": grpc, "monitor_port": monitor_port}, ready)
                os.replace(ready.name, args.ready_file)
            if args.baseline:
                mode = "--baseline"
            else:
                mode = f"--monitor {monitor}"
            print(f"YDB gRPC: grpc://127.0.0.1:{grpc}   database: /Root   monitoring: {monitor}", flush=True)
            print(f"PostgreSQL container arguments: --connection grpc://host.containers.internal:{grpc}/Root "
                  f"--forward-loopback {grpc} {mode}", flush=True)
            print("Press Ctrl-C after the test to stop this node.", flush=True)
            return process.wait()
        finally:
            if process.poll() is None:
                # The inferior can be in a separate process group controlled by debugserver.
                if pid:
                    try:
                        # The test installs a SIGTERM handler on the suspended thread.
                        os.kill(pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                try:
                    os.killpg(process.pid, signal.SIGTERM)
                    process.wait(timeout=5)
                except ProcessLookupError:
                    pass
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="Path to ydb/core/kqp/ut/query/ydb-core-kqp-ut-query")
    parser.add_argument("--baseline", action="store_true", help="Allow a build lacking the FDW plan counter")
    parser.add_argument("--ready-file", type=Path, help="Write gRPC and monitoring ports as JSON once the node is ready")
    args = parser.parse_args()
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        return serve(args)
    except KeyboardInterrupt:
        return 0
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        print(error, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
