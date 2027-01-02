'use strict';

const fs = require('node:fs');
const vm = require('node:vm');
const zlib = require('node:zlib');

// Load the local reader in isolation. An input report supplies JSON data.
function runtime() {
    const source = require('./reader-source');
    const context = {
        module: { exports: {} }, TextDecoder,
        OptimizerTraceBrotliDecoder: {
            decodeWithLimit(bytes, maxOutputLength) {
                const { buffer, engine } = zlib.brotliDecompressSync(bytes, { maxOutputLength, info: true });
                if (engine.bytesWritten !== bytes.length) throw Error('Trailing bytes after Brotli stream');
                return buffer;
            }
        }
    };
    vm.runInNewContext(source, context);
    return context.module.exports;
}
const { TRACE_LIMITS, TraceModel, TraceDocuments, TracePayloads,
    PlanDiff, diffChangeStops, comparableGraphs, compareInfoGraphs, compactFigure, decodeTracePayloadEnvelope, validateTracePayload } = runtime();

const modes = ['debug', 'ids', 'explain'];
function decode(envelope) {
    return decodeTracePayloadEnvelope(envelope, TRACE_LIMITS.decodedBlockBytes, TRACE_LIMITS.compressedBytes).value;
}
function validate(tile, mode, raw) {
    const { block, expected } = tile;
    const bindingMode = typeof block.columnNames === 'number' ? modes.indexOf(mode) : undefined;
    return validateTracePayload(raw, { ...expected, bindingMode }, true);
}
function payload(tile, mode) {
    const { block } = tile;
    const data = mode !== 'debug' && typeof block.columnNames === 'object' ? block.columnNames[mode] : block.payload;
    return TraceModel.projectDecodedPayload(validate(tile, mode, decode(data)));
}

// An exported tile must be valid in every display mode, including the older
// schema-v3 form with a separate envelope for each alternate spelling.
function verify(tile) {
    const raw = decode(tile.block.payload);
    validate(tile, 'debug', raw);
    const names = tile.block.columnNames;
    if (names) {
        for (const mode of ['ids', 'explain']) validate(tile, mode, typeof names === 'number' ? raw : decode(names[mode]));
    }
}

function indexBlocks(data, number, streaming = false) {
    const { root, payloads } = streaming ? TraceDocuments.prepareCapture(data) : TraceDocuments.prepare(data);
    const tiles = [];
    for (const trace of root.traces) for (const stage of trace.stages) {
        for (const group of stage.groups) for (const rule of group.rules) {
            tiles.push({
                trace, stage, group, rule, complete: root.complete,
                ref: number + '/' + encodeURIComponent(rule.handle).replaceAll('*', '%2A'),
                block: data.blocks[Number(rule.payload.id) - 1],
                expected: TracePayloads.expectation(payloads, rule.payload)
            });
        }
    }
    return { number, traces: root.traces, tiles, complete: root.complete };
}

function readFile(file) {
    const stat = fs.statSync(file);
    if (!stat.isFile() || stat.size > TRACE_LIMITS.documentRawPayloadBytes * 2) {
        throw Error('Expected a regular file up to 256 MiB: ' + file);
    }
    return new TextDecoder('utf-8', { fatal: true }).decode(fs.readFileSync(file));
}

// Parse the native shell's two wrappers. Skip comments, style and all other
// script bodies as opaque text, even if they contain tag-shaped strings.
function entries(html) {
    const tags = /<!--|<\/?template\b[^>]*>|<(script|style)\b[^>]*>/ig;
    const closing = { script: /<\/script\s*>/ig, style: /<\/style\s*>/ig };
    const documents = [], standalone = [];
    let entry = null, match;
    while ((match = tags.exec(html))) {
        const [tag, raw] = match;
        if (tag === '<!--') {
            const end = html.indexOf('-->', tags.lastIndex);
            if (end < 0) throw Error('Unclosed HTML comment');
            tags.lastIndex = end + 3;
        } else if (raw) {
            const end = closing[raw.toLowerCase()];
            const start = end.lastIndex = tags.lastIndex;
            const close = end.exec(html);
            if (!close) throw Error('Unclosed HTML ' + raw);
            tags.lastIndex = end.lastIndex;
            if (end !== closing.script || !/\sclass\s*=\s*["']ot-l["']/i.test(tag)) continue;
            if (!/\stype\s*=\s*["']application\/json["']/i.test(tag)) throw Error('Expected JSON trace block');
            if (close.index - start > TRACE_LIMITS.blockSourceChars) throw Error('Trace block exceeds size limit');
            const records = entry?.blocks ?? standalone;
            if (records.length >= TRACE_LIMITS.records) throw Error('Too many trace records');
            records.push(html.slice(start, close.index));
        } else if (tag.startsWith('</')) {
            if (!entry?.blocks.length) throw Error('Unexpected or empty trace template');
            documents.push(entry);
            entry = null;
        } else {
            if (entry || !/\sclass\s*=\s*["']rbo-query["']/i.test(tag)) throw Error('Unexpected template');
            const title = /\stitle="([^"]*)"/i.exec(tag)?.[1];
            entry = { blocks: [], partial: /\sdata-incomplete\b/.test(tag), title: title?.replaceAll('&quot;', '"').replaceAll('&gt;', '>')
                .replaceAll('&lt;', '<').replaceAll('&amp;', '&') };
        }
    }
    if (entry) throw Error('Unclosed trace template');
    if (documents.length && standalone.length) throw Error('Mixed archive and standalone trace blocks');
    if (!documents.length && !standalone.length) throw Error('No schema-v3 trace blocks found');
    return documents.length ? documents : [{ blocks: standalone }];
}

function archive(file) {
    const capture = require('./archive').capture(file);
    const source = capture ? '' : readFile(file);
    const json = /^\s*\{/.test(source);
    const parts = capture ? null : json ? [source] : entries(source);
    const count = capture?.count ?? parts.length;
    const loaded = new Map();
    function entry(number) {
        if (!Number.isSafeInteger(number) || number < 1 || number > count) throw Error('Unknown entry ' + number);
        if (!loaded.has(number)) {
            const part = capture ? entries(capture.read(number - 1))[0] : parts[number - 1];
            const data = json ? JSON.parse(part) : { blocks: part.blocks.map(text => JSON.parse(text)) };
            const doc = indexBlocks(data, number, !!capture?.markers || part.partial);
            if (capture && loaded.size >= 2) loaded.delete(loaded.keys().next().value);
            // Selection can revisit a trace after LRU eviction.
            for (const tile of doc.tiles) {
                tile.origin = JSON.stringify([file, number, tile.trace.id]);
            }
            loaded.set(number, { ...doc, title: part.title, blocks: data.blocks, view: capture?.views[number - 1] });
        }
        return loaded.get(number);
    }
    // Native archives can contain thousands of captures. To filter the
    // catalogue, read just their trace headers. If the record format differs
    // or a value could match, fall back to the full schema reader.
    function* catalogue(match) {
        const filter = capture && match && !/^\d+$/.test(match) ? match.toLowerCase() : null;
        for (let i = 1; i <= count; i++) {
            if (filter) {
                const part = entries(capture.read(i - 1))[0];
                const matches = text => typeof text !== 'string' || text.toLowerCase().includes(filter);
                const candidate = block => {
                    const prefix = /^\s*\{"schemaVersion":3,"sequence":\d+,"record":\{"type":"(trace|stage|group|tile|complete)"/.exec(block);
                    return !prefix || prefix[1] === 'trace' && matches(JSON.parse(block).record.trace?.name);
                };
                if (!matches(part.title ?? '') && !part.blocks.some(candidate)) continue;
            }
            yield entry(i);
        }
    }
    // Keep numbers, never payloads, when reusing names across selectors.
    // Scan to the end even after a hit so repeated captures never silently
    // select the first attempt.
    const titles = new Map();
    function number(selector) {
        if (typeof selector !== 'string' || !selector.startsWith('@')) return Number(selector);
        const title = selector.slice(1);
        if (!title) throw Error('Expected a title after @');
        if (!titles.has(title)) {
            let found;
            for (const doc of catalogue(title.includes(' + ') ? undefined : title)) {
                if ((doc.title || doc.traces.map(trace => trace.title).join(' + ')) !== title) continue;
                if (found) throw Error('Ambiguous entry ' + selector + '. Choose a number from overview.');
                found = doc.number;
            }
            if (!found) throw Error('Unknown entry ' + selector + '. Choose a number from overview.');
            titles.set(title, found);
        }
        return titles.get(title);
    }
    return { count, entry, number, catalogue, markers: capture?.markers };
}

function sources(specs = [], defaultFile) {
    const files = new Map(), named = new Map();
    function add(name, file) {
        if (named.has(name)) throw Error('Duplicate source ' + (name || '(default)'));
        const key = fs.realpathSync(file);
        if (!files.has(key)) files.set(key, archive(key));
        named.set(name, files.get(key));
    }
    if (defaultFile) add('', defaultFile);
    for (const spec of specs) {
        const alias = /^([a-zA-Z][\w-]*)=/.exec(spec);
        add(alias?.[1] ?? '', spec.slice(alias?.[0].length ?? 0));
    }
    function select(ref) {
        const match = /^(?:([a-zA-Z][\w-]*):)?([1-9]\d*|@[^/]+)\/(.+)$/.exec(ref);
        if (!match) throw Error('Expected ENTRY/TILE, got ' + ref);
        const alias = match[1];
        const source = named.get(alias ?? '');
        if (!source) throw Error('Unknown source for ' + ref);
        const { tiles } = source.entry(source.number(match[2]));
        const namedTile = tile => alias ? { ...tile, alias } : tile;
        if (match[3] === '*') return tiles.map(namedTile);
        // The literal ':' distinguishes a selector from a URL-encoded tile
        // handle. Resolve only in this entry and never guess between traces.
        const by = /^(first|last|title):(.+)$/.exec(match[3]);
        if (by) {
            const [, kind, value] = by;
            const found = tiles.filter(({ rule }) => kind === 'title' ? rule.title === value : rule.series === value);
            if (!found.length) throw Error('No matching tile for ' + ref);
            if (kind === 'title' ? found.length > 1 : found[0].trace !== found.at(-1).trace) {
                throw Error('Ambiguous selector ' + ref + '. Choose a tile ID from overview.');
            }
            return [namedTile(kind === 'last' ? found.at(-1) : found[0])];
        }
        const id = decodeURIComponent(match[3]);
        const tile = tiles.find(t => t.rule.handle === id);
        if (!tile) throw Error('Unknown tile ' + ref);
        return [namedTile(tile)];
    }
    return { file: named.get(''), files, select, source: name => named.get(name) };
}

// Compare the same projected spellings, decision fields and identity
// scopes as the interactive viewer, including a newly authored selection.
function compareTiles(a, b, names, fields, read = payload) {
    if (!PlanDiff.withinNodeCountLimits(a.rule.nodeCount, b.rule.nodeCount)) throw Error('Diff needs two eligible plans');
    const sharedIdentity = (a.origin ?? a.trace) === (b.origin ?? b.trace) && a.rule.series === b.rule.series;
    if (fields && (a.trace.comparisonFields || b.trace.comparisonFields)) {
        throw Error('Comparison fields are declared by the producer. Use plan --fields to inspect other values.');
    }
    const compareFields = [...new Set(fields ?? [...(a.trace.comparisonFields ?? a.trace.pinnedFields),
        ...(b.trace.comparisonFields ?? b.trace.pinnedFields)])].sort();
    const before = read(a, names), after = read(b, names);
    const result = PlanDiff.diff(before.tree, after.tree, { sharedIdentity, compareFields });
    return { result, sharedIdentity, stops: diffChangeStops(result), before, after };
}

// All plan targeting (including report/image focus) accepts an exact
// producer-defined symbol ID. An actual node ID always has priority.
function resolveNode(body, id) {
    if (!id || body.type !== 'plan') return id;
    const index = body.info.at(-1)?.sections[0];
    const symbol = index?.type === 'symbols' && index.rows.find(row => row.id === id);
    if (!symbol) return id;
    const pending = [body.tree];
    while (pending.length) {
        const node = pending.pop();
        if (node.ref) continue;
        if (node.id === id) return id;
        for (const child of node.c) pending.push(child);
    }
    if (!symbol.definition) throw Error('No unique definition for ' + id);
    return symbol.definition;
}

module.exports = { comparableGraphs, compareInfoGraphs, compactFigure, resolveNode, PlanDiff, compareTiles, TRACE_LIMITS, modes, infoGraphPaths: TraceModel.infoGraphPaths, readFile, sources, indexBlocks, decode, payload, verify };
