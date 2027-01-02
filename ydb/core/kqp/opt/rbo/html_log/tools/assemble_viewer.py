#!/usr/bin/env python3
"""Build a self-contained browser script using only the Python standard library.

The sources use one small subset of ES modules. A group of named imports at
the start and one named export list at the end delimit an opaque JS body.
Each module becomes a private closure. Dependencies are bound once in order.
The Node CLI uses the same format for offline exports (trace/assemble.js).
"""

import base64
import hashlib
import json
from pathlib import Path
import re
import sys


JS = Path(__file__).parent.parent / 'js'
IMPORT = re.compile(r"\s*import \{([^}]*)\} from '\./(\d\d_\w+\.js|vendor/tombolo/index\.mjs)';[ \t]*\n", re.ASCII)
EXPORT = re.compile(r'^[ \t]*export \{([^}]*)\};\s*\Z', re.MULTILINE)


def names(text, path):
    text = text.strip()
    if text.endswith(','):
        text = text[:-1]
    result = [] if not text else [name.strip() for name in text.split(',')]
    if len(set(result)) != len(result) or not all(re.fullmatch(r'[A-Za-z_$][\w$]*', name, re.ASCII) for name in result):
        raise ValueError(f'{path} expects a list of unique names')
    return result


def modules(read, entry):
    linked = {}
    pending = set()
    chunks = []

    def visit(path):
        if path in linked:
            return linked[path]
        if path in pending:
            raise ValueError(f'Circular dependency at {path}')
        pending.add(path)
        source = read(path).decode('utf-8').replace('\r\n', '\n')
        bindings = []
        while match := IMPORT.match(source):
            need = names(match[1], path)
            key, available = visit(match[2])
            for name in need:
                if name not in available:
                    raise ValueError(f'{path} imports missing {name} from {match[2]}')
            bindings.append('const { ' + ', '.join(need) + ' } = ' + key + ';\n')
            source = source[match.end():]
        end = EXPORT.search(source)
        if not end or re.search(r'^[ \t]*(?:import|export)\b', source[:end.start()], re.MULTILINE):
            raise ValueError(f'{path} needs named imports at the start and a final export list')
        exported = names(end[1], path)
        key = '$' + Path(path).stem
        chunks.append(f'// {path}\nconst {key} = (() => {{\n')
        chunks.extend(bindings)
        chunks.append(source[:end.start()].strip() + '\n')
        if exported:
            chunks.append('return { ' + ', '.join(exported) + ' };\n')
        chunks.append('})();\n')
        pending.remove(path)
        linked[path] = key, exported
        return linked[path]

    visit(entry)
    return ''.join(chunks)


def assemble(root):
    hashes = json.loads((root / 'vendor' / 'sha256.json').read_bytes())

    def read(name):
        data = (root / name).read_bytes()
        if name.startswith('vendor/') and hashlib.sha256(data).hexdigest() != hashes.get(name):
            raise ValueError(f'Unexpected vendor file {name}')
        return data

    fonts = [[family, base64.b64encode(read('vendor/geist/' + file)).decode('ascii')]
             for family, file in [('Geist Sans', 'geist-sans.woff2'), ('Geist Mono', 'geist-mono.woff2')]]
    result = ("(function() {\n'use strict';\n"
              + read('vendor/dagre/dagre.min.js').decode('utf-8')
              + 'var embeddedTraceFonts = ' + json.dumps(fonts, separators=(',', ':')) + ';\n'
              + read('vendor/brotli_dec_wasm/portable.min.js').decode('utf-8')
              + modules(read, '28_bootstrap.js')
              + '})();\n')
    # HTML's script-data parser can also enter a double-escaped state.
    for source in (result, read('vendor/brotli_dec_wasm/brotli_decoder.js').decode('utf-8'),
                   read('vendor/brotli_dec_wasm/LICENSE-MIT').decode('utf-8')):
        if re.search(r'</?script|<!--', source, re.IGNORECASE):
            raise ValueError('Unsafe markup in embedded script')
    if b'</style' in read('trace_view.css').lower():
        raise ValueError('Unsafe markup in embedded style')
    read('vendor/brotli_dec_wasm/brotli_dec_wasm_bg.wasm')  # Also shipped as a separate resource.
    return result


if __name__ == '__main__':
    sys.stdout.buffer.write(assemble(JS).encode('utf-8'))
