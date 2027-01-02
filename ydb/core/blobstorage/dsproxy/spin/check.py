#!/usr/bin/env python3
"""Exhaustive SPIN checks and replay of expected recovery epoch counterexamples."""

import argparse
from pathlib import Path
import re
import shutil
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "nodewarden/spin"))
from spin_runner import classify_search, execute


# Each control must trip its own assertion, never just produce an error.
CASES = {
    "put": ([], None),
    "put-status-error": (["STATUS_ERROR"], None),
    "block": (["BLOCK"], None),
    "block42": (["BLOCK42"], None),
    "reach-rewrite": (["WITNESS"], "retried"),
    "no-fence": (["NO_FENCE"], "known"),
    "block-no-fence": (["BLOCK", "NO_FENCE"], "known"),
    "block42-no-fence": (["BLOCK42", "NO_FENCE"], "known"),
    "late-sample": (["RESAMPLE"], "known"),
    "early-stamp": (["EARLY_STAMP"], "known"),
    "ignore-unknown": (["IGNORE_UNKNOWN"], "known"),
    "ignore-guid": (["IGNORE_GUID"], "known"),
    "receipt-time": (["RECEIPT_TIME"], "known"),
    "legacy": (["LEGACY"], "known"),
}


def check(directory, defines, expected, timeout):
    directory.mkdir()
    model = Path(__file__).with_name("recovery_epoch.pml")
    shutil.copy2(model, directory)
    flags = ["-D" + key for key in defines]
    for stage, command in [
        ("generate", ["spin", "-a", *flags, model.name]),
        ("compile", ["cc", "-O2", "-DSAFETY", "-DMEMLIM=2048", "-o", "pan", "pan.c"]),
    ]:
        run, _ = execute(command, directory, stage + ".txt", timeout)
        if run["returncode"] or run["timed_out"]:
            return False, stage + " failed"

    run, output = execute(["./pan", "-m10000", "-w22"], directory, "search.txt", timeout)
    status, reason, stats = classify_search(run, output)
    if status == "PASS":
        if expected:
            return False, "expected assertion was unreachable"
        return True, f'{stats["states_stored"]} states'
    if status != "FAIL":
        return False, reason

    replay, trace = execute(["spin", "-t", *flags, model.name], directory, "trail.txt", timeout)
    if not expected or replay["timed_out"] or replay["returncode"]:
        return False, "unexpected violation or failed replay"
    if not re.search(r"assertion violated.*\b" + expected, output) or not re.search(r"assert\(.*\b" + expected, trace):
        return False, "wrong assertion or missing trail"
    return True, "replayed " + expected + " assertion"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=CASES, action="append")
    parser.add_argument("--timeout", type=int, default=180, help="seconds per stage")
    args = parser.parse_args()
    root = Path(tempfile.mkdtemp(prefix="recovery-epoch-"))
    print(f"Results in {root}", flush=True)
    passed = True
    for name in dict.fromkeys(args.case or CASES):
        success, detail = check(root / name, *CASES[name], args.timeout)
        print("PASS" if success else "FAIL", name, detail, flush=True)
        passed &= success
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
