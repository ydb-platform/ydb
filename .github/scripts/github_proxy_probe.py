#!/usr/bin/env python3
import argparse
import os
import signal
import subprocess
import tempfile
import time
from pathlib import Path

START_TIMEOUT = 45
SAMPLE_SECONDS = 15
MIN_DIRECT_BPS = 1_000_000
REPO_URL = "https://github.com/ydb-platform/ydb.git"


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


def probe(config):
    with tempfile.TemporaryDirectory(prefix="gh-probe-") as temp_dir:
        directory = Path(temp_dir)
        started = time.monotonic()
        clone = subprocess.Popen(
            ["git", *config, "clone", "--depth", "1", "--no-tags", "--no-checkout",
             REPO_URL, temp_dir],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True,
        )
        peak = baseline = 0
        sample_start = None
        try:
            while True:
                status = clone.poll()
                peak = max(peak, pack_size(directory))
                now = time.monotonic()
                if status is not None and status != 0:
                    return peak, 0, f"git error ({status})"
                if status == 0:
                    if sample_start is None or peak == baseline:
                        return peak, None, "clone completed"
                    return peak, (peak - baseline) / (now - sample_start), "clone completed"
                if sample_start is None:
                    if peak:
                        sample_start, baseline = now, peak
                    elif now - started >= START_TIMEOUT:
                        return 0, 0, "timeout waiting for pack"
                elif now - sample_start >= SAMPLE_SECONDS:
                    return peak, (peak - baseline) / (now - sample_start), "sample completed"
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
    size, bps, reason = result
    speed = "speed not measured" if bps is None else f"{bps / 1e6:.2f} MB/s"
    print(f"git pack {route}: {size} bytes, {speed} ({reason})")


def main(export_fetch_url):
    proxy_url = os.environ.get("GH_PROXY_URL", "").rstrip("/")
    if not proxy_url:
        return

    rewrite = f"url.{proxy_url}/https://github.com/.insteadOf"
    direct = probe([])
    report("GitHub", direct)
    direct_bps = direct[1]
    proxy_probed = direct_bps is not None and direct_bps < MIN_DIRECT_BPS
    proxy = probe(["-c", f"{rewrite}=https://github.com/"]) if proxy_probed else (0, None, "skipped")
    report("proxy", proxy)
    proxy_bps = proxy[1]
    # A completed but unmeasured proxy is evidence of availability, not of better speed.
    use_proxy = proxy_probed and (direct_bps == 0 if proxy_bps is None else proxy_bps > direct_bps)
    print(f"use_proxy={str(use_proxy).lower()}")
    with open(os.environ["GITHUB_ENV"], "a") as env:
        print("GH_PROXY_MEASURED=1", file=env)
        print(f"GH_PROXY_USED={str(use_proxy).lower()}", file=env)
        print(f"GH_PROXY_DIRECT_MBPS={(direct_bps or 0) / 1e6:.2f}", file=env)
        print(f"GH_PROXY_PROXY_MBPS={(proxy_bps or 0) / 1e6:.2f}", file=env)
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
