'use strict';

// Source checkout counterpart of assemble_viewer.py. Read only the installed
// files beside this CLI. No script from a capture participates in assembly.
const fs = require('node:fs');
const path = require('node:path');
const { createHash } = require('node:crypto');

const root = path.resolve(__dirname, '../../js');
const hashes = JSON.parse(fs.readFileSync(path.join(root, 'vendor/sha256.json'), 'utf8'));

function read(file, encoding = 'utf8') {
    const data = fs.readFileSync(path.join(root, file));
    if (file.startsWith('vendor/') && createHash('sha256').update(data).digest('hex') !== hashes[file]) {
        throw Error('Unexpected vendor file ' + file);
    }
    return data.toString(encoding);
}

function names(text, file) {
    text = text.trim().replace(/,$/, '');
    const list = text ? text.split(',').map(name => name.trim()) : [];
    if (new Set(list).size !== list.length || list.some(name => !/^[a-zA-Z_$][\w$]*$/.test(name))) {
        throw Error(file + ' expects a list of unique names');
    }
    return list;
}

function modules(entry) {
    const linked = new Map(), pending = new Set(), chunks = [];
    function visit(file) {
        if (linked.has(file)) return linked.get(file);
        if (pending.has(file)) throw Error('Circular dependency at ' + file);
        pending.add(file);
        let source = read(file).replaceAll('\r\n', '\n');
        const bindings = [];
        for (;;) {
            const match = /^\s*import \{([^}]*)\} from '\.\/(\d\d_\w+\.js|vendor\/tombolo\/index\.mjs)';[ \t]*\n/.exec(source);
            if (!match) break;
            const need = names(match[1], file);
            const dependency = visit(match[2]);
            for (const name of need) {
                if (!dependency.exports.includes(name)) throw Error(file + ' imports missing ' + name + ' from ' + match[2]);
            }
            bindings.push('const { ' + need.join(', ') + ' } = ' + dependency.key + ';\n');
            source = source.slice(match[0].length);
        }
        const end = /(?:^|\n)[ \t]*export \{([^}]*)\};\s*$/.exec(source);
        if (!end || /^[ \t]*(?:import|export)\b/m.test(source.slice(0, end.index))) {
            throw Error(file + ' needs named imports at the start and a final export list');
        }
        const exported = names(end[1], file);
        const key = '$' + path.parse(file).name;
        chunks.push('// ' + file + '\nconst ' + key + ' = (() => {\n', ...bindings,
            source.slice(0, end.index).trim() + '\n');
        if (exported.length) chunks.push('return { ' + exported.join(', ') + ' };\n');
        chunks.push('})();\n');
        pending.delete(file);
        const result = { key, exports: exported };
        linked.set(file, result);
        return result;
    }
    const { key } = visit(entry);
    return { key, source: chunks.join(''), files: [...linked.keys()] };
}

function viewerAssets() {
    const fonts = [['Geist Sans', 'geist-sans.woff2'], ['Geist Mono', 'geist-mono.woff2']]
        .map(([family, file]) => [family, read('vendor/geist/' + file, 'base64')]);
    const viewer = "(function() {\n'use strict';\n" + read('vendor/dagre/dagre.min.js') +
        'var embeddedTraceFonts = ' + JSON.stringify(fonts) + ';\n' +
        read('vendor/brotli_dec_wasm/portable.min.js') + modules('28_bootstrap.js').source + '})();\n';
    const css = read('trace_view.css'), brotli = 'vendor/brotli_dec_wasm/';
    const decoder = read(brotli + 'brotli_decoder.js'), license = read(brotli + 'LICENSE-MIT');
    if ([viewer, decoder, license].some(text => /<\/?script|<!--/i.test(text)) || /<\/style/i.test(css)) {
        throw Error('Unsafe markup in embedded viewer');
    }
    const start = viewer.indexOf(fonts[0][1]);
    return { viewer, css, decoder, license, favicon: read('favicon.svg', 'base64'),
        wasm: read(brotli + 'brotli_dec_wasm_bg.wasm', 'base64url'),
        sansRange: [start, start + fonts[0][1].length] };
}

module.exports = { modules, viewerAssets };
