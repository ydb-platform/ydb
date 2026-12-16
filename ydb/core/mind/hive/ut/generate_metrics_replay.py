"""Generate Hive replay rows: offset_us<TAB>source_node<TAB>TEvTabletMetrics textproto.

Use from-jsonl for a chronological capture with timestamp_us, node_id and the
single-line protobuf text in record. Equal timestamps retain capture order.
Synthetic mode is a sensitivity workload and does not infer a production mix.
"""
import argparse
import json
import sys


def positive(value):
    n = int(value)
    if n < 1:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return n


def from_jsonl(lines):
    first = previous = None
    for line in lines:
        row = json.loads(line)
        timestamp, node, record = row["timestamp_us"], row["node_id"], row["record"]
        if type(timestamp) is not int or type(node) is not int or not 0 <= node <= 0xffffffff:
            raise ValueError("invalid timestamp or node_id")
        if not isinstance(record, str) or any(c in record for c in "\t\r\n"):
            raise ValueError("expected single-line protobuf text")
        if previous is not None and timestamp < previous:
            raise ValueError("capture must be chronological")
        if first is None:
            first = timestamp
        previous = timestamp
        yield timestamp - first, node, record


def synthetic(args):
    for i in range(args.events):
        node = i % args.nodes
        cycle = i // args.nodes
        entries = []
        for j in range(args.batch):
            tablet = node * args.tablets_per_node + (cycle * args.batch + j) % args.tablets_per_node + 1
            phase = (cycle + j) % 8
            if phase == 1:
                fields = "Storage: 0 CPU: 0"
            elif phase == 2:
                fields = "Memory: 32768"
            else:
                groups = " ".join(
                    f"GroupReadThroughput {{ GroupID: {g+1} Channel: 0 Throughput: 4096 }}"
                    for g in range(args.groups)
                )
                fields = f'Storage: 4096 CPU: 100 {groups} NamedResources {{ Name: "io" Value: 1 }}'
            entries.append(f"TabletMetrics {{ TabletID: {tablet} ResourceUsage {{ {fields} }} }}")
        # A burst is offered on the same timeline regardless of acknowledgements.
        offset = (i // args.burst) * args.burst * args.interval_us
        yield offset, node, "ResourceMaximum { CPU: 1000000 } " + " ".join(entries)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    capture = modes.add_parser("from-jsonl")
    capture.add_argument("input", type=argparse.FileType("r"))
    synth = modes.add_parser("synthetic")
    for option, default in [("events", 512), ("nodes", 2), ("tablets-per-node", 8),
                            ("batch", 4), ("groups", 4), ("interval-us", 500), ("burst", 1)]:
        synth.add_argument("--" + option, type=positive, default=default)
    args = parser.parse_args()
    frames = from_jsonl(args.input) if args.mode == "from-jsonl" else synthetic(args)
    count = 0
    for offset, node, record in frames:
        print(offset, node, record, sep="\t")
        count += 1
    if not count:
        sys.exit("empty replay")


if __name__ == "__main__":
    main()
