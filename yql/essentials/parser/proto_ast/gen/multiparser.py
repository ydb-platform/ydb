"""Split an ANTLR parser using boundaries emitted by our C++ templates.

The common prefix contains includes and internal-linkage helper definitions.
Each marked block owns a complete rule and its context definitions. Unmarked
code belongs to the core translation unit, including all shared parser state.
"""

import argparse
from pathlib import Path


COMMON_END = "// MULTIPARSER_COMMON_END"
RULE_BEGIN = "// MULTIPARSER_RULE_BEGIN "
RULE_END = "// MULTIPARSER_RULE_END "
MARKER_PREFIX = "// MULTIPARSER_"


def split_parser(source, count):
    if count <= 0:
        raise ValueError("the number of rule shards must be positive")

    common = []
    core = []
    rules = []
    names = set()
    rule = None
    name = None
    in_common = True

    for line in source.splitlines(keepends=True):
        marker = line.strip()
        if marker == COMMON_END:
            if not in_common:
                raise ValueError("duplicate common boundary")
            in_common = False
            continue

        if marker.startswith(RULE_BEGIN):
            if in_common or rule is not None:
                raise ValueError("unexpected rule start")
            name = marker[len(RULE_BEGIN) :]
            if not name or name in names:
                raise ValueError("empty or duplicate rule name: " + name)
            names.add(name)
            rule = []
            continue

        if marker.startswith(RULE_END):
            if rule is None or marker[len(RULE_END) :] != name:
                raise ValueError("unmatched rule end")
            rules.append("".join(rule))
            rule = None
            continue

        if marker.startswith(MARKER_PREFIX):
            raise ValueError("unknown split marker: " + marker)

        if in_common:
            common.append(line)
        elif rule is not None:
            rule.append(line)
        else:
            core.append(line)

    if in_common:
        raise ValueError("missing common boundary")
    if rule is not None:
        raise ValueError("unterminated rule: " + name)
    if not rules:
        raise ValueError("no parser rules found")

    # Large rules dominate compilation. Balance their source sizes, using the
    # original order to resolve ties and to order definitions within each shard.
    shards = [[] for _ in range(count)]
    sizes = [0] * count
    weighted = [(index, rule, len(rule.encode("utf-8"))) for index, rule in enumerate(rules)]
    for index, rule, size in sorted(weighted, key=lambda item: (-item[2], item[0])):
        shard = min(range(count), key=lambda index: (sizes[index], index))
        shards[shard].append((index, rule))
        sizes[shard] += size

    prefix = "".join(common)
    outputs = [prefix + "".join(core)]
    outputs.extend(prefix + "".join(rule for _, rule in sorted(shard)) for shard in shards)
    return outputs


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    parser.add_argument("output_dir", type=Path)
    parser.add_argument("count", type=int, nargs="?", default=10)
    args = parser.parse_args()

    try:
        outputs = split_parser(args.input.read_text(encoding="utf-8"), args.count)
    except ValueError as error:
        parser.error(str(error))

    args.output_dir.mkdir(parents=True, exist_ok=True)
    names = [args.input.stem + ".core.cpp"]
    names.extend(args.input.stem + ".rules" + str(index) + ".cpp" for index in range(args.count))
    for name, output in zip(names, outputs):
        (args.output_dir / name).write_text(output, encoding="utf-8")


if __name__ == "__main__":
    main()
