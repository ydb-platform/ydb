#!/usr/bin/env python3
"""Interleave parser modes and report medians; build the executable in release first."""

import argparse
import json
import os
from pathlib import Path
import random
import statistics
import subprocess


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path(__file__).with_name("json-projection-bench"))
    parser.add_argument("--iterations", type=int, default=1000)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--cpu", type=int, help="Pin this runner and its children to one CPU on Linux")
    parser.add_argument("--output", type=Path, default=Path("projection-benchmark.json"))
    args = parser.parse_args()
    if args.iterations <= 0 or args.repeats <= 0:
        parser.error("iterations and repeats must be positive")
    if args.cpu is not None:
        os.sched_setaffinity(0, {args.cpu})
    binary = str(args.binary.resolve())
    # name, shape, projection count, shared string fields, JSON width, depth, list length
    cases = [
        ("unique", "unique", 1, 2, 64, 2, 4),
        ("json-wide", "json", 1, 2, 128, 1, 4),
        ("json-deep", "json", 1, 2, 32, 5, 2),
        ("json-lists", "json", 1, 2, 32, 2, 8),
        ("json-large", "json", 1, 2, 256, 3, 4),
        ("tuple-list", "mixed", 2, 0, 8, 0, 1),
        ("struct-dict", "dict", 2, 0, 64, 0, 1),
    ]
    for count in (2, 8, 32):
        for overlap in (0, 2, 8):
            cases.append((f"narrow-{count}-{overlap}", "narrow", count, overlap, 64, 2, 4))
    modes = ("legacy", "common", "shared")
    jobs = [(case, mode, repeat) for case in cases for mode in modes for repeat in range(args.repeats)]
    random.Random(5957).shuffle(jobs)
    results = []
    for case, mode, repeat in jobs:
        name, scenario, count, overlap, width, depth, length = case
        command = [binary, mode, scenario, str(count), str(overlap), str(args.iterations), str(width), str(depth), str(length)]
        completed = subprocess.run(command, text=True, capture_output=True, check=True)
        fields = dict(field.split("=", 1) for field in completed.stdout.strip().split())
        results.append({
            "case": name,
            "mode": mode,
            "repeat": repeat,
            **{key: int(value) for key, value in fields.items() if key in ("ns_per_row", "compile_us", "quota", "bytes")},
        })
        args.output.write_text(json.dumps({"iterations": args.iterations, "results": results}, indent=2) + "\n")
    print("case | legacy ns | shared ns | speedup | shared/common")
    for case in cases:
        name = case[0]
        medians = {
            mode: statistics.median(row["ns_per_row"] for row in results if row["case"] == name and row["mode"] == mode)
            for mode in modes
        }
        print(f"{name} | {medians['legacy']:.0f} | {medians['shared']:.0f} | "
              f"{medians['legacy'] / medians['shared']:.3f} | {medians['shared'] / medians['common']:.3f}")


if __name__ == "__main__":
    main()
