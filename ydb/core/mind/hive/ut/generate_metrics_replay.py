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


def model(args):
    """Offer reproducible Local packets from a fixed, striped leader population.

    The batch, payload and inter-arrival distributions below are assumptions.
    Source n owns aliases n+1, n+1+sources, ... . The runtime uses two Local
    transport nodes, so source parity and tablet parity agree across A/B.
    """
    if args.sources % 2 or not 2 <= args.sources <= args.population:
        raise ValueError("use an even source count between two and the population")
    if args.events < args.sources:
        raise ValueError("at least one report per logical source is required")
    offsets = [0] * args.sources
    # Size includes scalar-only, grouped and named reports in every cycle.
    sizes = (1, 4, 8, 16, 8, 4, 32, 8)
    for i in range(args.events):
        source = i % args.sources
        turn = i // args.sources
        count = (args.population - source - 1) // args.sources + 1
        size = min(count, sizes[(source + turn) % len(sizes)])
        entries = []
        for j in range(size):
            slot = (offsets[source] + j) % count
            tablet = 1 + source + slot * args.sources
            phase = (source + slot + turn) % 12
            if phase == 0:
                fields = "Storage: 0 CPU: 0"
            elif phase <= 2:
                fields = "CPU: 800 Memory: 65536"
            elif phase == 3:
                fields = 'NamedResources { Name: "io" Value: 1 }'
            else:
                fields = f"Storage: {4096 * (1 + tablet % 13)} CPU: 100"
                if phase % 2:
                    fields += "".join(
                        f" GroupReadThroughput {{ GroupID: {g+1} Channel: 0 Throughput: 4096 }}"
                        for g in range(1 + tablet % 4)
                    )
            entries.append(f"TabletMetrics {{ TabletID: {tablet} ResourceUsage {{ {fields} }} }}")
        offsets[source] = (offsets[source] + size) % count
        # Co-offer sixteen packets in every group of 64; all other offsets are
        # regularly spaced. Neither sender timing nor payload depends on ACKs.
        tick = i - i % 64 if i % 64 < 16 else i
        yield tick * 1_000_000 // args.packets_per_second, source % 2, (
            "ResourceMaximum { CPU: 1000000 Memory: 1099511627776 } " + " ".join(entries)
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    capture = modes.add_parser("from-jsonl")
    capture.add_argument("input", type=argparse.FileType("r"))
    synth = modes.add_parser("synthetic")
    for option, default in [("events", 512), ("nodes", 2), ("tablets-per-node", 8),
                            ("batch", 4), ("groups", 4), ("interval-us", 500), ("burst", 1)]:
        synth.add_argument("--" + option, type=positive, default=default)
    modeled = modes.add_parser("model", help="fixed timeline for the resident Hive population model")
    for option, default in [("population", 1_000_000), ("sources", 7594), ("events", 15188),
                            ("packets-per-second", 24750)]:
        modeled.add_argument("--" + option, type=positive, default=default)
    args = parser.parse_args()
    if args.mode == "from-jsonl":
        frames = from_jsonl(args.input)
    elif args.mode == "model":
        frames = model(args)
    else:
        frames = synthetic(args)
    count = 0
    for offset, node, record in frames:
        print(offset, node, record, sep="\t")
        count += 1
    if not count:
        sys.exit("empty replay")


if __name__ == "__main__":
    main()
