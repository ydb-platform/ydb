#!/usr/bin/env python3
"""Check or refresh the files that YDB imports from a new-rbo-log build."""

import argparse
import hashlib
import json
from pathlib import Path
import re
import sys


HERE = Path(__file__).resolve().parents[1]
CLI = 'tools/optimizer-trace.cjs'
WRITER = {'cpp/optimizer_trace.cpp', 'cpp/optimizer_trace.h', 'cpp/optimizer_trace_assets.h'}


def changes(build, destination=HERE):
    """Validate the entire input before returning any writes."""
    manifest = json.loads((build / 'embedded/manifest.json').read_bytes())
    digest = manifest['source']['sha256']
    if manifest['format'] != 1 or not re.fullmatch('[a-f0-9]{64}', digest):
        raise ValueError('Unsupported embedded viewer manifest')

    # An asset layout change needs a matching review of RESOURCE paths.
    # Never glob the source into cpp/, where the host owns its own adapter.
    browser = {p.relative_to(destination).as_posix() for p in (destination / 'js').rglob('*') if p.is_file()}
    expected = WRITER | browser | {CLI}
    mismatch = expected.symmetric_difference(manifest['assets'])
    if mismatch:
        raise ValueError('Review the imported file set and ya.make for ' + ', '.join(sorted(mismatch)))

    for name in expected | {'ya.make'}:
        target = destination / name
        if target.resolve() != target.absolute():
            raise ValueError(f'Refusing to overwrite a link at {target}')

    updates = {}
    for name in sorted(expected):
        source = build / 'embedded/optimizer-trace.cjs' if name == CLI else build / 'release' / name
        data = source.read_bytes()
        if manifest['assets'][name] != {'bytes': len(data), 'sha256': hashlib.sha256(data).hexdigest()}:
            raise ValueError(f'Inconsistent input {source}. Build and check the viewer again.')
        target = destination / name
        if not target.is_file() or target.read_bytes() != data:
            updates[name] = data

    rules = (destination / 'ya.make').read_bytes()
    updated, count = re.subn(rb'(?m)^# Viewer sources SHA-256 [a-f0-9]{64}',
                             b'# Viewer sources SHA-256 ' + digest.encode(), rules)
    if count != 1:
        raise ValueError('Expected exactly one viewer source digest in ya.make')
    if updated != rules:
        updates['ya.make'] = updated
    return updates


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('build', type=Path, help='new-rbo-log/build directory')
    parser.add_argument('--write', action='store_true', help='update the listed files after verification')
    args = parser.parse_args()
    try:
        updates = changes(args.build)
        if not updates:
            print('Viewer, writer and CLI match the build.')
            return 0
        for name, data in updates.items():
            print(name)
            if args.write:
                (HERE / name).write_bytes(data)
        return 0 if args.write else 1
    except (OSError, KeyError, TypeError, ValueError) as error:
        print(error, file=sys.stderr)
        return 2


if __name__ == '__main__':
    sys.exit(main())
