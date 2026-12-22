"""Bounded KV mixed load for parallel stability experiments."""

import argparse

from ydb.tests.stress.kv.workload import YdbKvWorkload


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--database", required=True)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--phase", choices=["prepare", "run", "clean"], required=True)
    parser.add_argument("--duration", type=int)
    args = parser.parse_args()
    workload = YdbKvWorkload(args.endpoint, args.database, args.duration, "row", args.prefix)
    if args.phase == "prepare":
        command = ["init", "--min-partitions", "4", "--max-partitions", "4", "--auto-partition", "0"]
    elif args.phase == "clean":
        command = ["clean"]
    else:
        if not args.duration:
            parser.error("--duration is required for the run phase")
        command = ["run", "mixed", "--seconds", str(args.duration), "--threads", "4", "--rate", "500", "--print-timestamp"]
    workload.cmd_run(workload.get_command_prefix(command))


if __name__ == "__main__":
    main()
