#!/usr/bin/env python3
from __future__ import annotations

import argparse
import os
import re
import signal
import subprocess
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path

START_TIMEOUT = 45
SAMPLE_SECONDS = 15
STALL_SECONDS = 5
MIN_DIRECT_BPS = 1_000_000
REPO_URL = "https://github.com/ydb-platform/ydb.git"


@dataclass(frozen=True)
class Result:
    size: int
    bps: float | None
    reason: str
    failed: bool = False


def pack_size(directory):
    pack_dir = directory / ".git/objects/pack"
    sizes = [0]
    for pattern in ("tmp_pack_*", "pack-*.pack"):
        for path in pack_dir.glob(pattern):
            try:
                sizes.append(path.stat().st_size)
            except FileNotFoundError:
                pass  # Git may rename or remove the temporary pack while we sample.
    return max(sizes)


def receive_finished(progress):
    # "Receiving objects: 100%" can precede the pack checksum. Git starts
    # resolving deltas only after reading and verifying it.
    # Read a tail without moving the child's write offset or logging Git output.
    size = os.fstat(progress.fileno()).st_size
    offset = max(0, size - 65536)
    tail = os.pread(progress.fileno(), size - offset, offset)
    return bool(re.search(rb"(?:^|[\r\n])Resolving deltas:", tail))


def probe(config):
    with tempfile.TemporaryDirectory(prefix="gh-probe-") as temp_dir, tempfile.TemporaryFile() as progress:
        directory = Path(temp_dir)
        started = time.monotonic()
        clone = subprocess.Popen(
            ["git", *config, "clone", "--depth", "1", "--no-tags", "--no-checkout",
             "--progress", REPO_URL, temp_dir],
            stdout=subprocess.DEVNULL, stderr=progress, start_new_session=True,
            env={**os.environ, "LC_ALL": "C"},
        )
        peak = baseline = 0
        sample_start = last_growth = None

        def receive_speed():
            if sample_start is not None and last_growth > sample_start:
                return (peak - baseline) / (last_growth - sample_start)
            return None

        try:
            while True:
                status = clone.poll()
                size = pack_size(directory)
                now = time.monotonic()
                if size > peak:
                    peak, last_growth = size, now
                    if sample_start is None:
                        sample_start, baseline = now, peak
                if status is not None and status != 0:
                    return Result(peak, receive_speed() or 0, f"git error ({status})", failed=True)
                if status == 0:
                    return Result(peak, receive_speed(), "clone completed")
                if sample_start is None:
                    if now - started >= START_TIMEOUT:
                        return Result(0, 0, "timeout waiting for pack", failed=True)
                elif now - sample_start >= SAMPLE_SECONDS:
                    if receive_finished(progress):
                        return Result(peak, receive_speed(), "pack received")
                    bps = (peak - baseline) / (now - sample_start)
                    if now - last_growth >= STALL_SECONDS:
                        return Result(peak, bps, "pack stalled", failed=True)
                    return Result(peak, bps, "sample completed")
                time.sleep(0.25)
        finally:
            if clone.returncode is None:
                # Stop the sample and any Git helpers, without treating it as a Git error.
                try:
                    os.killpg(clone.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                clone.wait()


def report(route, result):
    speed = "speed not measured" if result.bps is None else f"{result.bps / 1e6:.2f} MB/s"
    print(f"git pack {route}: {result.size} bytes, {speed} ({result.reason})")


def main(export_fetch_url):
    proxy_url = os.environ.get("GH_PROXY_URL", "").rstrip("/")
    if not proxy_url:
        return

    rewrite = f"url.{proxy_url}/https://github.com/.insteadOf"
    direct = probe([])
    report("GitHub", direct)
    proxy_probed = direct.failed or (direct.bps is not None and direct.bps < MIN_DIRECT_BPS)
    proxy = probe(["-c", f"{rewrite}=https://github.com/"]) if proxy_probed else Result(0, None, "skipped")
    report("proxy", proxy)
    # A completed but unmeasured proxy is evidence of availability, not of better speed.
    use_proxy = proxy_probed and not proxy.failed and (
        direct.failed or (proxy.bps is not None and proxy.bps > direct.bps)
    )
    print(f"use_proxy={str(use_proxy).lower()}")
    with open(os.environ["GITHUB_ENV"], "a") as env:
        print("GH_PROXY_MEASURED=1", file=env)
        print(f"GH_PROXY_USED={str(use_proxy).lower()}", file=env)
        print(f"GH_PROXY_DIRECT_MBPS={(direct.bps or 0) / 1e6:.2f}", file=env)
        print(f"GH_PROXY_PROXY_MBPS={(proxy.bps or 0) / 1e6:.2f}", file=env)
        if use_proxy:
            print("GIT_CONFIG_COUNT=1", file=env)
            print(f"GIT_CONFIG_KEY_0={rewrite}", file=env)
            print("GIT_CONFIG_VALUE_0=https://github.com/", file=env)
            if export_fetch_url:
                print(f"GH_FETCH_PROXY_URL={proxy_url}", file=env)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Choose a route for GitHub checkout")
    parser.add_argument("--export-fetch-url", action="store_true",
                        help="Also enable the proxy for subsequent explicit fetches")
    main(parser.parse_args().export_fetch_url)
