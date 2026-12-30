'use strict';

const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');
const { PlanDiff, TRACE_LIMITS, compareTiles, decode, indexBlocks, infoGraphPaths, modes, payload, readFile, resolveNode, verify } = require('./reader');

function keys(value, allowed, label) {
    if (!value || typeof value !== 'object' || Array.isArray(value)) throw Error('Expected ' + label + ' object');
    for (const key of Object.keys(value)) if (!allowed.includes(key)) throw Error('Unknown ' + label + ' property ' + key);
}
function list(value, label) {
    if (!Array.isArray(value) || !value.length) throw Error('Expected a non-empty array for ' + label);
    return value;
}
function string(value, label) {
    if (typeof value !== 'string' || !value.length) throw Error('Expected non-empty ' + label);
    return value;
}
function pack(body) {
    const bytes = Buffer.from(JSON.stringify(body));
    if (bytes.length > TRACE_LIMITS.decodedBlockBytes) throw Error('Tile exceeds decoded size limit');
    const compressed = zlib.brotliCompressSync(bytes, { params: { [zlib.constants.BROTLI_PARAM_QUALITY]: 4 } });
    return { compression: 'brotli', encoding: 'base64url', rawBytes: bytes.length, body: compressed.toString('base64url') };
}

// Preserve anonymous nodes as anonymous so the reader cannot mistake a local
// address for an identity shared between two snapshots.
function authored(spec, trace) {
    const features = { fields: false, pinned: false, info: false };
    if ('text' in spec) {
        return { tile: { type: 'text', features }, data: { payload: pack({ text: spec.text, language: spec.language }) } };
    }
    const fieldKeys = new Set(trace.fieldDefinitions.map(f => f.key));
    const pinned = new Set(trace.pinnedFields);
    let nodeCount = 0;
    function build(raw, depth) {
        if (typeof raw === 'string') raw = { op: raw };
        if (raw && Object.hasOwn(raw, 'ref')) return raw;
        if (depth > TRACE_LIMITS.treeDepth || ++nodeCount > TRACE_LIMITS.treeNodes) throw Error('Tree exceeds size limit');
        keys(raw, ['id', 'op', 'label', 'fields', 'color', 'overviewLabel', 'inputLabels', 'children'], 'node');
        const { op, label = op, fields = {}, children = [] } = raw;
        if (!Array.isArray(children) || !fields || typeof fields !== 'object') throw Error('Invalid children or fields');
        const rows = Array.isArray(fields) ? fields : Object.entries(fields).map(([key, value]) => {
            if (!['string', 'number', 'boolean'].includes(typeof value)) throw Error('Expected scalar field ' + key);
            return { key, value: String(value) };
        });
        if (rows.length) features.fields = true;
        if (rows.some(row => pinned.has(row.key) && row.value)) features.pinned = true;
        for (const { key } of rows) if (!fieldKeys.has(key)) {
            fieldKeys.add(key);
            trace.fieldDefinitions.push({ key, label: key });
        }
        return { ...raw, label, fields: rows, children: children.map(child => build(child, depth + 1)) };
    }
    const tree = build(spec.tree, 1);
    if ('sourceText' in spec) features.text = true;
    return { tile: { type: 'tree', features, nodeCount }, data: { payload: pack({ tree, text: spec.sourceText }) } };
}

function annotate(spec, source, tile, data) {
    const tabs = [];
    if ('notes' in spec || spec.provenance) {
        const notes = 'notes' in spec ? list(spec.notes, 'notes') : [];
        const widgets = notes.map(note => {
            if (typeof note === 'string') note = { text: note };
            keys(note, ['text', 'node', 'nodes', 'evidence'], 'note');
            string(note.text, 'note text');
            if ('evidence' in note) string(note.evidence, 'note evidence');
            const widget = { type: 'text', title: note.evidence ? note.text : note.node ?? '',
                text: note.evidence ?? note.text };
            if ('node' in note) widget.primaryTarget = { type: 'node', nodeId: string(note.node, 'note node') };
            if ('nodes' in note) {
                if ('node' in note) throw Error('Use either node or nodes on a note');
                const ids = list(note.nodes, 'note nodes');
                if (new Set(ids).size !== ids.length) throw Error('Expected distinct note nodes');
                widget.targets = ids.map(id => ({ type: 'node', nodeId: string(id, 'note node') }));
                widget.primaryTarget = widget.targets[0];
            }
            return widget;
        });
        if (spec.provenance) widgets.push({ type: 'table', title: 'Source', rows: [
            ['Tile', spec.from], ['Trace', source.trace.title], ['Stage', source.stage.name], ['Step', source.rule.title]
        ] });
        tabs.push({ title: 'Notes', widgets, primaryTarget: widgets.find(w => w.primaryTarget)?.primaryTarget });
    }
    if ('tabs' in spec) tabs.push(...list(spec.tabs, 'tabs'));
    if (!tabs.length) return;
    if (source) verify(source);
    function prepend(envelope) {
        const body = decode(envelope);
        body.infoPanel = { tabs: tabs.concat(body.infoPanel?.tabs ?? []) };
        return pack(body);
    }
    data.payload = prepend(data.payload);
    const names = data.columnNames;
    if (typeof names === 'number') data.columnNames += Buffer.byteLength(JSON.stringify(tabs));
    else if (names) data.columnNames = { ids: prepend(names.ids), explain: prepend(names.explain) };
    tile.features = { ...tile.features, info: true };
    delete tile.features.infoCollapsed;
}

// Resolve a review's initial selection against the finished payload. Notes can
// prepend a tab, and diagram identifiers are only unique within one diagram.
function resolveHighlight(spec, tile) {
    keys(spec, ['graphNode', 'graphEdge', 'section', 'tab'], 'highlight');
    if ('tab' in spec && Object.keys(spec).length === 1) {
        const name = string(spec.tab, 'tab title').toLowerCase();
        const tabs = payload(tile, 'ids').info;
        const index = tabs.findIndex(tab => tab.title.toLowerCase() === name);
        if (index < 0) throw Error('Unknown tab ' + name);
        return { tab: index, section: 0, tabOnly: true };
    }
    const count = Object.keys(spec).length - Number('tab' in spec);
    if (tile.rule.type !== 'plan' || count !== 1) {
        throw Error('A highlight needs one graphNode, graphEdge or section on a plan');
    }
    const tabs = payload(tile, 'ids').info ?? [];
    const selected = 'tab' in spec ? string(spec.tab, 'tab title').toLowerCase() : undefined;
    const tabIndex = selected === undefined ? 0 : tabs.findIndex(tab => tab.title.toLowerCase() === selected);
    if (tabIndex < 0) throw Error('Unknown tab ' + selected);
    if ('section' in spec) {
        if (!Number.isSafeInteger(spec.section) || spec.section < 1) throw Error('Expected a positive section number');
        const index = spec.section - 1;
        const item = tabs[tabIndex]?.sections[index];
        if (!item || !['text', 'list', 'table'].includes(item.type) ||
            !(item.primaryTarget || item.targets?.length)) throw Error('Expected a linked section in the selected tab');
        return { tab: tabIndex, section: index };
    }
    const kind = 'graphNode' in spec ? 'graphNode' : 'graphEdge';
    const id = string(spec[kind], 'diagram item ID');
    const matches = [];
    tabs.forEach((tab, i) => tab.sections.forEach((item, j) => {
        if (selected !== undefined && tabIndex !== i) return;
        infoGraphPaths(item, kind, id).forEach(() => matches.push({ tab: i, section: j, [kind]: id }));
    }));
    if (matches.length !== 1) throw Error('Expected one selectable diagram item for ' + id);
    return matches[0];
}

function initial(entry, tiles, whole, hints) {
    const positions = 'open' in entry ? entry.open : (whole ? [] : tiles.map((_, i) => i + 1));
    if (!Array.isArray(positions) || new Set(positions).size !== positions.length) throw Error('Expected distinct open positions');
    const selected = positions.map(i => {
        if (!Number.isSafeInteger(i) || i < 1 || i > tiles.length) throw Error('Invalid open position ' + i);
        return tiles[i - 1];
    });
    const { mode, info, infoHeight, columns, names } = entry;
    if (names !== undefined && !modes.includes(names)) throw Error('Expected ids, explain or debug for names');
    let { compare } = entry;
    if (mode !== undefined && !['tree', 'graph', 'text'].includes(mode)) throw Error('Expected tree, graph or text mode');
    if (columns !== undefined && (!Number.isSafeInteger(columns) || columns < 1 || columns > selected.length)) {
        throw Error('Expected columns between one and the number of open tiles');
    }
    if (info !== undefined && typeof info !== 'boolean') throw Error('Expected boolean for info');
    if (infoHeight !== undefined) {
        if (!Number.isSafeInteger(infoHeight) || infoHeight < 60 || infoHeight > 4096) {
            throw Error('Expected infoHeight in pixels from 60 to 4096');
        }
        if (info === false || !selected.some(t => t.features.info)) throw Error('infoHeight requires an open info panel');
    }
    let pair = selected;
    if (Array.isArray(compare)) {
        if (compare.length !== 2 || compare[0] === compare[1] || !compare.every(i => positions.includes(i))) {
            throw Error('Expected two distinct open positions for compare');
        }
        pair = compare.map(i => tiles[i - 1]);
        compare = pair.map(t => t.id);
    } else if (compare !== undefined && typeof compare !== 'boolean') throw Error('Expected a boolean or pair for compare');
    if (compare && (pair.length !== 2 || !PlanDiff.withinNodeCountLimits(pair[0].nodeCount, pair[1].nodeCount))) {
        throw Error('Comparison needs exactly two eligible tree tiles');
    }
    for (const tile of selected) {
        const hint = hints.get(tile.id);
        if ((hint?.mode ?? mode) !== 'text' || tile.type !== 'tree') continue;
        if (!tile.features.text) throw Error('This tile has no source text');
        if (compare || hint?.focus || hint?.highlight) throw Error('Text mode requires separate panes without plan targets');
    }
    if (hints.size && selected.filter(t => hints.has(t.id)).length !== hints.size) {
        throw Error('Tile modes and highlights require open tiles');
    }
    if (info === false && [...hints.values()].some(hint => hint.highlight)) {
        throw Error('Highlights require visible info panels');
    }
    if (!selected.length) {
        if (mode !== undefined || info !== undefined) throw Error('Select open tiles to apply mode or info');
        return { names };
    }
    return { tiles: selected.map(({ id }) => hints.get(id) ?? id), compare, change: entry.change, mode, info, infoHeight, columns, names };
}

// A tile's pinned flag describes the values present in that particular
// snapshot. Recompute just the flag when a review supplies new defaults.
function hasPinnedValues(source, fields) {
    if (!fields.size || source.rule.type !== 'plan') return false;
    const stack = [payload(source, 'ids').tree];
    while (stack.length) {
        const node = stack.pop();
        if (node.a.some(row => row.value && fields.has(row.key))) return true;
        for (const child of node.c) if (!child.ref) stack.push(child);
    }
    return false;
}

function assemble(entry, number, input) {
    keys(entry, ['title', 'tiles', 'open', 'compare', 'change', 'mode', 'info', 'infoHeight', 'pin', 'columns', 'comparisonFields', 'names'], 'entry');
    if ('title' in entry) string(entry.title, 'entry title');
    if ('pin' in entry && !Array.isArray(entry.pin)) throw Error('Expected pin to be an array of field keys');
    const pins = entry.pin?.map(key => string(key, 'pinned field'));
    const selected = new Set(pins);
    const blocks = [], tiles = [], ids = new Set(), hints = new Map();
    let rawBytes = 0;
    function add(record, extra) {
        if (blocks.length >= TRACE_LIMITS.records) throw Error('Too many trace records');
        if (extra) {
            // A repeated source selection can expand a short spec many times.
            const names = extra.columnNames;
            const projected = typeof names === 'number' ? names : Math.max(names?.ids.rawBytes ?? 0, names?.explain.rawBytes ?? 0);
            rawBytes += Math.max(extra.payload.rawBytes, projected);
            if (rawBytes > TRACE_LIMITS.documentRawPayloadBytes) throw Error('Trace document raw payload byte limit exceeded');
        }
        blocks.push({ schemaVersion: 3, sequence: blocks.length + 1, record, ...extra });
    }

    // Give each source trace a separate identity domain, even if its producer
    // reuses every trace, stage, group, tile and operator ID in another file.
    const traces = new Map(), stages = new Map(), groups = new Map();
    let example, partial = false;
    function include(spec, source) {
        if (source && !source.complete) partial = true;
        const scope = source?.origin ?? JSON.stringify(spec.scope ?? '');
        if (!traces.has(scope)) {
            const comparisonFields = source ? source.trace.comparisonFields : entry.comparisonFields;
            const trace = {
                id: 'trace-' + (traces.size + 1),
                name: source ? (source.alias ? source.alias + ' · ' : '') + source.trace.title
                    : spec.scope ?? entry.title ?? 'Plans',
                fieldDefinitions: source?.trace.nodeFields ?? [],
                pinnedFields: pins ?? source?.trace.pinnedFields ?? [],
                ...(comparisonFields !== undefined && { comparisonFields }),
                pinnedFieldPresets: source?.trace.pinnedFieldPresets ?? [],
                diffFieldPresets: source?.trace.diffFieldPresets ?? []
            };
            traces.set(scope, trace);
            add({ type: 'trace', trace });
        }
        const trace = traces.get(scope);
        // Adjacent variants of one example share a heading. A new run or
        // source starts a fresh stage even if it reuses an earlier title.
        if (!spec.stage) example = undefined;
        else if (example?.trace !== trace || example.name !== spec.stage) example = { trace, name: spec.stage };
        const stageKey = example ?? (source ? JSON.stringify([scope, source.stage.id]) : scope);
        const groupKey = example ?? (source ? JSON.stringify([scope, source.group.id]) : scope);
        if (!stages.has(stageKey)) {
            const stage = { id: 'stage-' + (stages.size + 1), name: spec.stage ?? source?.stage.name ?? (spec.scope || 'Review') };
            stages.set(stageKey, stage);
            add({ type: 'stage', stage, traceId: trace.id });
        }
        if (!groups.has(groupKey)) {
            const group = { id: 'group-' + (groups.size + 1), name: source?.group.name ?? 'Steps' };
            groups.set(groupKey, group);
            add({ type: 'group', group, stageId: stages.get(stageKey).id });
        }

        const { tile, data } = source ? {
            tile: { ...source.block.record.tile },
            data: { payload: source.block.payload, ...('columnNames' in source.block ? { columnNames: source.block.columnNames } : {}) }
        } : authored(spec, trace);
        if (source && pins) tile.features = { ...tile.features, pinned: hasPinnedValues(source, selected) };
        if ('series' in spec) {
            if (!('tree' in spec)) throw Error('Only authored plans accept a series');
            tile.series = string(spec.series, 'plan series');
        }
        if ('id' in spec) tile.id = string(spec.id, 'tile id');
        else if (!tile.id || ids.has(tile.id)) {
            let i = tiles.length + 1;
            do { tile.id = 'step-' + i++; } while (ids.has(tile.id));
        }
        if (ids.has(tile.id)) throw Error('Duplicate tile ID ' + tile.id);
        ids.add(tile.id);
        if ('mode' in spec && (tile.type !== 'tree' || !['tree', 'graph', 'text'].includes(spec.mode))) {
            throw Error('Expected tree, graph or text mode on a plan tile');
        }
        if ('highlight' in spec || 'mode' in spec || 'focus' in spec) {
            hints.set(tile.id, { id: tile.id, mode: spec.mode, highlight: spec.highlight, focus: spec.focus });
        }
        tile.title = spec.title ?? tile.title ?? ('tree' in spec ? 'Plan' : 'Text') + ' ' + (tiles.length + 1);
        annotate(spec, source, tile, data);
        tiles.push(tile);
        add({ type: 'tile', tile, groupId: groups.get(groupKey).id }, data);
    }
    let whole = false;
    for (let spec of list(entry.tiles, 'tiles')) {
        if (typeof spec === 'string') spec = { from: spec };
        keys(spec, ['from', 'tree', 'text', 'sourceText', 'scope', 'series', 'language', 'id', 'title', 'stage', 'mode', 'highlight', 'focus', 'notes', 'tabs', 'provenance'], 'tile');
        if (['from', 'tree', 'text'].filter(key => key in spec).length !== 1) throw Error('Choose exactly one of from, tree and text');
        if ('sourceText' in spec && (!('tree' in spec) || typeof spec.sourceText !== 'string')) {
            throw Error('Only authored plans accept sourceText');
        }
        if ('language' in spec && !('text' in spec)) throw Error('Only text accepts language');
        if ('title' in spec) string(spec.title, 'tile title');
        if ('stage' in spec) string(spec.stage, 'stage title');
        if ('provenance' in spec && (!('from' in spec) || typeof spec.provenance !== 'boolean')) {
            throw Error('Use provenance true or false on a captured tile');
        }
        if ('scope' in spec) string(spec.scope, 'scope');
        if ('from' in spec) {
            if ('scope' in spec) throw Error('Captured traces keep their original identity scope');
            const matches = input.select(string(spec.from, 'source reference'));
            if (spec.from.endsWith('/*')) {
                if (Object.keys(spec).length !== 1) throw Error('Use an exact tile to add notes or change its title');
                whole = true;
            }
            if (!matches.length) throw Error('Empty source ' + spec.from);
            for (const source of matches) include(spec, source);
        } else include(spec);
    }
    if (!partial) add({ type: 'complete' });
    const indexed = indexBlocks({ blocks }, number, partial).tiles;
    for (const tile of indexed) {
        try {
            verify(tile);
            const hint = hints.get(tile.rule.handle);
            if (hint?.highlight !== undefined) hint.highlight = resolveHighlight(hint.highlight, tile);
            if (hint?.focus !== undefined) {
                if (hint.highlight && !hint.highlight.tabOnly) throw Error('Choose a linked highlight or a plan node to focus');
                const body = payload(tile, 'ids');
                const id = resolveNode(body, string(hint.focus, 'plan node ID'));
                if (id !== hint.focus) {
                    // Keep the binding available to a cropped card, including a
                    // graph-only image where the symbol table is hidden.
                    if (entry.info === false || hint.highlight) hint.symbol = hint.focus;
                    else hint.highlight = { tab: body.info.length - 1, section: 0, tabOnly: true, symbol: hint.focus };
                }
                hint.focus = id;
                const pending = [body.tree];
                let found = false;
                while (pending.length) {
                    const node = pending.pop();
                    if (!node || node.ref) continue;
                    if (node.id === id) { found = true; break; }
                    for (const child of node.c) pending.push(child);
                }
                if (!found) throw Error('Unknown plan node ' + id);
            }
        } catch (error) { throw Error('Tile ' + tile.rule.handle + ': ' + error.message); }
    }
    const view = initial(entry, tiles, whole, hints);
    if ('change' in entry) {
        if (!view.compare || !Number.isSafeInteger(view.change) || view.change < 1) {
            throw Error('A change needs a comparison and a positive change number');
        }
        const ids = view.compare === true ? view.tiles.map(t => t.id ?? t) : view.compare;
        const pair = ids.map(id => indexed.find(t => t.rule.handle === id));
        if (ids.some(id => hints.get(id)?.focus || hints.get(id)?.highlight)) {
            throw Error('Choose a change or an individual target');
        }
        const { stops } = compareTiles(pair[0], pair[1], view.names ?? 'ids');
        if (view.change > stops.length) throw Error('Unknown change ' + view.change + ', found ' + stops.length + ' in this comparison');
    }
    return { blocks, view, count: tiles.length, partial };
}

function safeJson(value) {
    return JSON.stringify(value).replaceAll('<', '\\u003c');
}

function escapeHtml(text) {
    return text.replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;').replaceAll('"', '&quot;');
}

function shell(title, header = '<!doctype html>\n<!-- optimizer-trace-report -->\n') {
    const { decoder, wasm, css, license, viewer, favicon } = require('./viewer-assets');
    const escaped = escapeHtml(string(title, 'report title'));
    return `${header}<html lang="en"><head>
<meta charset="utf-8">
<link rel="icon" type="image/svg+xml" sizes="any" href="data:image/svg+xml;base64,${favicon}">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>${escaped}</title>
<style>${css}</style>
<script>
${decoder}
OptimizerTraceBrotliDecoder.workerSource=${safeJson(decoder)};
OptimizerTraceBrotliDecoder.wasmBase64=${safeJson(wasm)};
OptimizerTraceBrotliDecoder.setWasmBase64(OptimizerTraceBrotliDecoder.wasmBase64);
</script>
<script id="optimizer-trace-third-party-notices" type="text/plain" hidden>
brotli-dec-wasm

${license}
</script>
<script>
${viewer}
</script>
</head><body class="theme-stone-dark">
<div id="optimizer-trace-app"></div>
`;
}

function readSpec(file) {
    if (file !== '-') return JSON.parse(readFile(file));
    const decoder = new TextDecoder('utf-8', { fatal: true });
    const buffer = Buffer.alloc(65536);
    let text = '', size = 0, length;
    while ((length = fs.readSync(0, buffer, 0, buffer.length, null)) > 0) {
        size += length;
        if (size > TRACE_LIMITS.documentRawPayloadBytes * 2) throw Error('Spec exceeds 256 MiB');
        text += decoder.decode(buffer.subarray(0, length), { stream: true });
    }
    return JSON.parse(text + decoder.decode());
}

function emit(file, output, input) {
    return report(readSpec(file), output, input, { file });
}

function ensureOutput(output, input, file) {
    const destination = fs.existsSync(output) ? fs.realpathSync(output) : path.resolve(output);
    if (input.files.has(destination) || (file && file !== '-' && destination === fs.realpathSync(file))) {
        throw Error('Refusing to overwrite an input');
    }
}

function report(spec, output, input, { file, compact, copy = false, lazy = false, markers } = {}) {
    ensureOutput(output, input, file);
    keys(spec, ['title', 'entries'], 'report');
    if ('title' in spec) string(spec.title, 'report title');
    const entries = copy === true ? Array.from({ length: input.file.count }, (_, i) => i + 1)
        : copy || list(spec.entries, 'entries');
    const temp = fs.mkdtempSync(path.join(path.dirname(output), '.trace-'));
    const pending = path.join(temp, 'report.html');
    let tiles = 0, incomplete = 0;
    try {
        const fd = fs.openSync(pending, 'wx');
        const write = data => fs.writeFileSync(fd, data);
        try {
            write(shell(spec.title ?? 'Optimizer trace', markers?.header));
            const views = entries.map((entry, i) => {
                let result;
                try {
                    if (copy) {
                        const doc = input.file.entry(entry);
                        if (!lazy || compact) for (const tile of doc.tiles) verify(tile);
                        result = { blocks: doc.blocks, view: doc.view ?? {}, count: doc.tiles.length, partial: !doc.complete };
                        entry = { title: doc.title };
                    } else {
                        result = assemble(entry, i + 1, input);
                    }
                }
                catch (error) { throw Error('Entry ' + (i + 1) + ': ' + error.message); }
                const { blocks, view, count, partial } = result;
                tiles += count;
                if (partial) incomplete++;
                const title = entry.title ? ' title="' + escapeHtml(entry.title) + '"' : '';
                write('<template class="rbo-query"' + title + (partial ? ' data-incomplete' : '') + '>\n');
                if (markers) write(markers.checkpoint);
                for (const block of blocks) {
                    if (compact && block.payload) {
                        // Recompress the verified original bytes. Reserializing
                        // JSON would invalidate the column binding byte counts.
                        const repack = envelope => {
                            const bytes = zlib.brotliDecompressSync(Buffer.from(envelope.body, 'base64url'),
                                { maxOutputLength: TRACE_LIMITS.decodedBlockBytes });
                            const body = zlib.brotliCompressSync(bytes, {
                                params: { [zlib.constants.BROTLI_PARAM_QUALITY]: 6 }
                            }).toString('base64url');
                            return body.length < envelope.body.length ? { ...envelope, body } : envelope;
                        };
                        block.payload = repack(block.payload);
                        const names = block.columnNames;
                        if (typeof names === 'object') block.columnNames = { ids: repack(names.ids), explain: repack(names.explain) };
                    }
                    const record = safeJson(block);
                    if (record.length + 2 > TRACE_LIMITS.blockSourceChars) throw Error('Trace block exceeds size limit');
                    write('<script type="application/json" class="ot-l">\n' + record + '\n</script>\n');
                    if (markers && block.record.type === 'tile') write(markers.checkpoint);
                }
                write(markers?.trailer ?? '</template>\n');
                return view;
            });
            // Native writers replace only the closing HTML when appending.
            // Keep the last archive trailer immediately before it.
            if (!markers) {
                const initialViews = safeJson({ entries: views });
                if (initialViews.length > 1024 * 1024) throw Error('Initial views exceed 1 MiB');
                write('<script id="optimizer-trace-initial-views" type="application/json">' + initialViews + '</script>\n');
            }
            write('</body></html>\n');
            fs.fsyncSync(fd);
        } finally { fs.closeSync(fd); }
        fs.renameSync(pending, output);
    } finally { fs.rmSync(temp, { recursive: true, force: true }); }
    return { entries: entries.length, tiles, incomplete };
}

module.exports = { emit, report, ensureOutput };
