'use strict';

const { createHash } = require('node:crypto');
const { PlanDiff, comparableGraphs, compareInfoGraphs, compareTiles, payload, resolveNode } = require('./reader');

function short(text, width = 128) {
    return text.length > width ? text.slice(0, width - 1) + '…' : text;
}

function changedLabels(before, after) {
    let common = 0;
    while (common < before.length && before[common] === after[common]) common++;
    const start = common > 36 ? common - 18 : 0;
    const part = label => (start ? '…' : '') + short(label.slice(start), 62);
    return part(before) + ' → ' + part(after);
}

function* documents(file, entry) {
    if (entry !== undefined) yield file.entry(file.number(entry));
    else for (let i = 1; i <= file.count; i++) yield file.entry(i);
}

function inSeries(tiles, series) {
    return series === undefined ? tiles : tiles.filter(tile => tile.rule.series === series);
}

function overview({ file }, { series, match, incomplete }, entry) {
    if (entry === undefined) {
        function* rows() {
            for (const { number, title, traces, tiles, complete } of file.catalogue(match)) {
                if (incomplete && complete) continue;
                const count = inSeries(tiles, series).length;
                if (series === undefined || count) yield { entry: number, title, complete, traces: traces.map(t => t.title), tiles: count };
            }
        }
        return { summary: file.count === 1 ? '1 entry' : file.count + ' entries', rows: rows(),
            format: r => `${r.entry}  ${r.tiles} ${r.tiles === 1 ? 'tile' : 'tiles'}  ${short(r.title || r.traces.join(' + '))}${r.complete ? '' : ' · incomplete'}` };
    }
    if (incomplete) throw Error('Use overview FILE --incomplete without an entry number');
    return steps(file.entry(file.number(entry)), series);
}

// Read the envelope index only. No plan, SQL or information tab is decoded.
function summary({ file }, { series }, entry) {
    let entries = 0, incomplete = 0, tiles = 0, title;
    const grouped = new Map();
    for (const doc of documents(file, entry)) {
        entries++;
        if (!doc.complete) incomplete++;
        if (entry !== undefined) title = doc.title || doc.traces.map(t => t.title).join(' + ');
        for (const { trace, rule, ref } of inSeries(doc.tiles, series)) {
            const key = JSON.stringify([entry !== undefined && trace.id, rule.series, rule.type]);
            if (!grouped.has(key)) grouped.set(key, {
                series: rule.series, type: rule.type, tiles: 0,
                ...(entry !== undefined && { trace: trace.title, first: ref })
            });
            const row = grouped.get(key);
            row.tiles++;
            tiles++;
            if (rule.type === 'plan') row.peakNodes = Math.max(row.peakNodes ?? 0, rule.nodeCount);
            if (entry !== undefined) {
                row.last = ref;
                row.lastTitle = rule.title;
            }
        }
    }
    const name = title || (entries === 1 ? '1 entry' : entries + ' entries');
    return { summary: short(name) + ' · ' + tiles + (tiles === 1 ? ' tile' : ' tiles') +
        (incomplete ? ' · ' + incomplete + ' incomplete' : ''), entries, incomplete, tiles,
        rows: grouped.values(),
        format: row => [row.trace && row.trace !== title && short(row.trace, 50),
            short(row.series || row.type, 50), row.tiles, row.peakNodes && 'max ' + row.peakNodes + ' nodes',
            row.first && (row.first === row.last ? row.last : row.first + ' → ' + row.last),
            row.lastTitle && short(row.lastTitle, 72)].filter(Boolean).join('  ') };
}

function tail({ file }, { series }, entry = file.count) {
    const doc = file.entry(file.number(entry));
    const page = steps(doc, series);
    const title = doc.title || doc.traces.map(trace => trace.title).join(' + ');
    return { ...page, entry: doc.number, title, rows: page.rows.reverse(), summary: short(title) + ' · ' + page.summary };
}

function steps(doc, series) {
    const { complete } = doc;
    const tiles = inSeries(doc.tiles, series);
    return {
        summary: (tiles.length === 1 ? '1 tile' : tiles.length + ' tiles') + (complete ? '' : ' · incomplete'),
        complete,
        rows: tiles.map(({ ref, trace, stage, group, rule }) => ({
            ref, trace: trace.title, stage: stage.name, group: group.name, title: rule.title, series: rule.series, nodes: rule.nodeCount ?? null
        })),
        format: r => `${r.ref}  ${r.nodes ?? 'text'}  ${short(r.title)} · ${short(r.stage)}`
    };
}

function one(input, ref) {
    const matches = input.select(ref);
    if (matches.length !== 1) throw Error('Expected one tile for ' + ref);
    return matches[0];
}

function* treeRows(root) {
    const stack = [{ node: root, depth: 0 }];
    while (stack.length) {
        const { node, depth } = stack.pop();
        yield { node, depth };
        if (node.c) for (let i = node.c.length - 1; i >= 0; i--) {
            stack.push({ node: node.c[i], depth: depth + 1 });
        }
    }
}

function* lines(text) {
    let line = 1, start = 0;
    while (start < text.length) {
        const end = text.indexOf('\n', start);
        yield { line: line++, text: text.slice(start, end < 0 ? text.length : end) };
        if (end < 0) return;
        start = end + 1;
    }
}

function plan(input, { names, fields, node, mode }, ref) {
    const tile = one(input, ref), body = payload(tile, names);
    const only = resolveNode(body, node);
    const selected = new Set(fields ?? (only ? ['*'] : tile.trace.pinnedFields));
    if (only && body.type === 'text') throw Error('A text tile has no plan nodes');
    const summary = ref + '  ' + tile.trace.title + ' · ' + tile.rule.title + (tile.complete ? '' : ' · incomplete');
    const notes = body.info.find(tab => tab.title === 'Notes')?.sections;
    if (mode && mode !== 'text' && mode !== 'tree') throw Error('Expected --mode text or tree');
    if (mode === 'text' && (only || fields)) throw Error('Source text has no node or field selection');
    if (mode === 'text' && body.text === undefined) throw Error('This tile has no source text');
    if (body.type === 'text' || mode === 'text') return { summary, notes, rows: lines(body.text), format: r => r.line + '  ' + short(r.text) };
    function* rows() {
        for (const { node, depth } of treeRows(body.tree)) {
            if (only && node.id !== only) continue;
            if (node.ref) { yield { depth, ref: node.ref }; continue; }
            const values = node.a.filter(f => selected.has('*') || selected.has(f.key)).map(f => [f.key, f.value]);
            yield { depth, id: node.id, op: node.op, label: node.l, fields: Object.fromEntries(values),
                ...(only && { inputs: (node.c ?? []).map(child => child.id ?? child.ref) }) };
            if (only) return;
        }
        if (only) throw Error('Unknown node ' + only);
    }
    function format(r) {
        const indent = only ? '' : '  '.repeat(Math.min(r.depth, 12));
        if (r.ref) return indent + '↩ ' + short(r.ref);
        const pairs = Object.entries(r.fields);
        if (only && tile.trace.comparisonFields) {
            // Decisions first. A long schema or expression should not displace
            // every other field from a one-line answer.
            const decisions = new Set(tile.trace.comparisonFields);
            pairs.sort(([a], [b]) => Number(decisions.has(b)) - Number(decisions.has(a)));
        }
        const fields = pairs.map(([k, v]) => k + '=' + short(v, pairs.length === 1 ? 300 : 80)).join(' ');
        const inputs = r.inputs?.length ? ' ← ' + short(r.inputs.join(', '), 96) : '';
        return indent + short(r.id, 48) + '  ' + short(r.label || r.op) + inputs +
            (fields ? '  ' + short(fields, only ? 300 : 128) : '');
    }
    return { summary, notes, nodes: tile.rule.nodeCount, rows: rows(), format };
}

function find({ file }, { names, series }, term, entry) {
    if (!term) throw Error('Specify a search term');
    const needle = term.toLowerCase();
    const matches = text => text.toLowerCase().includes(needle);
    function* rows() {
        for (const { tiles } of documents(file, entry)) for (const tile of inSeries(tiles, series)) {
            const { ref, rule } = tile;
            if (matches(rule.title)) yield { ref, text: rule.title };
            const body = payload(tile, names);
            for (const tab of body.info) {
                if (matches(tab.title)) yield { ref, tab: tab.title, text: tab.title };
                for (const row of sections(tab.sections, '', true)) {
                    if (matches(row.edge ?? row.node) || matches(row.text)) yield { ref, tab: tab.title, ...row };
                }
            }
            if (body.text !== undefined) {
                for (const row of lines(body.text)) if (matches(row.text)) yield { ref, ...row };
                if (body.type === 'text') continue;
            }
            for (const { node } of treeRows(body.tree)) {
                if (node.ref) continue;
                if (matches(node.l) || matches(node.op)) yield { ref, node: node.id, text: node.l || node.op };
                for (const { key, value, note } of node.a) {
                    if (matches(key) || matches(value)) yield { ref, node: node.id, field: key, text: value };
                    else if (note && matches(note)) yield { ref, node: node.id, field: key, text: note };
                }
            }
        }
    }
    function format(r) {
        const start = Math.max(0, r.text.toLowerCase().indexOf(needle) - 36);
        const excerpt = (start ? '…' : '') + short(r.text.slice(start));
        return [r.ref, r.tab === r.text ? '' : r.tab, r.edge ?? r.node, r.line, r.field, excerpt].filter(Boolean).join('  ');
    }
    return { summary: 'Matches for ' + short(term), rows: rows(), format };
}

function diff(input, options, left, right) {
    const a = one(input, left), b = one(input, right);
    if (options.graph !== undefined && options.fields) throw Error('Choose a graph or plan fields');
    return diffTiles(a, b, options);
}

// Retain the changed suffix when most of the width is taken up by shared
// connection attributes. JSON always contains both complete values.
function graphValueChange(left = '', right = '') {
    const a = left.split(' · '), b = right.split(' · ');
    let i = 0;
    while (i < a.length && a[i] === b[i]) i++;
    const shared = i ? short(a.slice(0, i).join(' · '), 68) + ' · ' : '';
    const x = a.slice(i).join(' · ') || '∅', y = b.slice(i).join(' · ') || '∅';
    return shared + (x.length + y.length <= 130 ? x + ' → ' + y : changedLabels(x, y));
}

function graphDiff(key, lhs, rhs, changes, status) {
    function describe(graph) {
        const labels = new Map(graph?.nodes.map(n => [n.id, n.label]));
        return item => {
            if (!item) return;
            const label = item.from ? labels.get(item.from) + ' → ' + labels.get(item.to) : item.label;
            const attrs = [item.from && item.label, item.text].filter(Boolean).join(' ');
            // Ordered edge bindings can include the same operator twice.
            // A primary target controls the camera, never the input order.
            const targets = item.targets?.map(t => t.nodeId) ?? [];
            if (item.primaryTarget && (!item.from || !targets.length)) targets.push(item.primaryTarget.nodeId);
            return { id: item.id, label, ...(attrs && { value: attrs }),
                targets: item.from ? targets : [...new Set(targets)] };
        };
    }
    const l = describe(lhs), r = describe(rhs);
    const rows = ['edges', 'nodes'].flatMap(kind => changes[kind].map(change => ({
        kind: kind === 'edges' ? 'edge' : 'node', status: change.status, a: l(change.a), b: r(change.b),
        ...(change.membership && { membership: true })
    })));
    const format = row => {
        const x = row.a, y = row.b;
        const arrow = (u, v) => u && v && u !== v ? u + ' → ' + v : u || v;
        let attr = x?.value || y?.value;
        if (x && y && x.value !== y.value) attr = graphValueChange(x.value, y.value);
        else if (x && y && row.kind === 'edge') {
            const bindings = end => '[' + short(end.targets.join(', '), 80) + ']';
            attr = 'binding changed ' + arrow(bindings(x), bindings(y));
        }
        return [!x ? '+' : !y ? '−' : '~', arrow(x?.label, y?.label), attr, row.membership && 'members changed']
            .filter(Boolean).map(s => short(s, 210)).join('  ');
    };
    return { summary: graphSummary({ key, edges: changes.edges.length, nodes: changes.nodes.length }) + status.suffix,
        limited: status.limited, complete: status.complete, rows, format };
}

function graphSummary({ key, edges, nodes }) {
    const count = (n, kind) => n + ' ' + kind + (n === 1 ? '' : 's');
    return short(key, 48) + ' · ' + [edges && count(edges, 'edge'), nodes && count(nodes, 'node')].filter(Boolean).join(', ') +
        (edges || nodes ? ' changed' : '0 changes');
}

function diffTiles(a, b, { names, fields, graph, match }, read) {
    const { result, sharedIdentity, stops, before, after } = compareTiles(a, b, names, fields, read);
    const limited = result.statistics.limited, complete = a.complete && b.complete;
    const suffix = (limited ? ' · comparison budget reached' : '') + (complete ? '' : ' · incomplete');
    const ga = comparableGraphs(before.info), gb = comparableGraphs(after.info);
    const keys = new Set([...ga.keys(), ...gb.keys()]);
    const graphs = [];
    // A changed diagram is significant even when every operator is identical.
    // Keep only counts by default. Rows and targets belong to --graph.
    for (const key of keys) {
        if (graph !== undefined && key.toLowerCase() !== graph.toLowerCase()) continue;
        const lhs = ga.get(key), rhs = gb.get(key);
        const delta = compareInfoGraphs(lhs, rhs, result);
        if (graph !== undefined) return graphDiff(key, lhs, rhs, delta, { limited, complete, suffix });
        if (!delta.edges.length && !delta.nodes.length) continue;
        const item = { key, edges: delta.edges.length, nodes: delta.nodes.length };
        if (match) {
            const query = match.toLowerCase();
            const hits = function* () {
                for (const list of [delta.edges, delta.nodes]) {
                    for (const row of list) yield* [row.a?.label, row.a?.text, row.b?.label, row.b?.text];
                }
            };
            for (const value of hits()) {
                const index = value?.toLowerCase().indexOf(query) ?? -1;
                if (index < 0) continue;
                item.evidence = short(value.slice(Math.max(0, index - 24)), 64 + query.length);
                break;
            }
        }
        graphs.push(item);
    }
    if (graph !== undefined) throw Error(keys.size ? 'Choose a comparison graph: ' + [...keys].join(', ') : 'No comparison graphs');
    const groups = { a: new Map(), b: new Map() };
    stops.forEach((stop, i) => {
        for (const id of stop.a) groups.a.set(id, i + 1);
        for (const id of stop.b) groups.b.set(id, i + 1);
    });
    const changes = [];
    const peers = new Map();
    for (const { node } of treeRows(result.b.tree)) if (!node.ref) peers.set(node.id, node);
    function inputs(side, id) {
        return side.edges.get(id).flatMap((status, i) => status === 'same' ? [] : [i + 1]);
    }
    for (const { node } of treeRows(result.a.tree)) {
        if (node.ref) continue;
        const change = result.a.nodes.get(node.id);
        if (change.status === 'same' && !change.moved) continue;
        const match = change.match === null ? null : result.matches[change.match];
        changes.push({ change: groups.a.get(node.id), status: change.status, moved: change.moved, a: node.id, b: match?.b, reason: match?.reason,
            before: node.l, beforeOp: node.op, after: match ? change.otherLabel : undefined,
            afterOp: match ? peers.get(match.b).op : undefined,
            removedInputs: match ? inputs(result.a, node.id) : [], addedInputs: match ? inputs(result.b, match.b) : [],
            fields: Object.fromEntries(change.fieldChanges ?? []) });
    }
    for (const node of peers.values()) {
        if (result.b.nodes.get(node.id).status === 'added') {
            changes.push({ change: groups.b.get(node.id), status: 'added', b: node.id, after: node.l, afterOp: node.op });
        }
    }
    function format(row) {
        const marker = { added: '+', removed: '−', modified: '~', same: '↔' }[row.status];
        const ids = row.a && row.b && row.a !== row.b ? row.a + '→' + row.b : row.a ?? row.b;
        const before = row.before || row.beforeOp, after = row.after || row.afterOp;
        const label = row.a && row.b && before !== after
            ? changedLabels(before, after) : short(before ?? after);
        const operators = before === after && row.beforeOp !== row.afterOp ? row.beforeOp + '→' + row.afterOp : '';
        const changes = Object.entries(row.fields ?? {}).map(([key, c]) => {
            const a = c.presentA ? c.a : '∅', b = c.presentB ? c.b : '∅';
            return key + ' ' + (a.length + b.length > 130 ? changedLabels(a, b) : a + '→' + b);
        });
        const slots = [...new Set([...(row.removedInputs ?? []), ...(row.addedInputs ?? [])])];
        return [row.change && '#' + row.change, marker, short(ids, 48), short(operators, 48), label, row.moved && 'moved',
            slots.length && 'inputs ' + short(slots.join(',')), short(changes.join(' '))].filter(Boolean).join(' ');
    }
    const count = stops.length === 1 ? '1 change' : !stops.length && graphs.length ? '0 plan changes' : stops.length + ' changes';
    const operators = changes.length === stops.length ? '' : ' · ' + changes.length + ' operators';
    const summary = `${count}${operators} · ${result.matches.length} matched · ${sharedIdentity ? 'same trace' : 'different traces'}`;
    return { summary: [summary + suffix, ...graphs.map(graphSummary)].join(' · '),
        sharedIdentity, limited, complete, groups: stops.length, ...(graphs.length && { graphs }), rows: changes, format };
}

function* sections(items, prefix = '', diagramsOnly = false) {
    for (const item of items) {
        const title = [prefix, item.title].filter(Boolean).join(' · ');
        if (item.type === 'switcher') {
            for (const option of item.options) yield* sections(option.widgets, [title, option.title].filter(Boolean).join(' · '), diagramsOnly);
            continue;
        }
        if (item.type === 'hypergraph' || item.type === 'graphModel') {
            const labels = new Map(item.nodes.map(n => [n.id, n.label ?? n.title]));
            const side = ids => ids.map(id => labels.get(id)).join(', ');
            const targets = owner => [...new Set([...(owner.targets ?? []), owner.primaryTarget]
                .filter(Boolean).map(t => t.nodeId))];
            for (const edge of item.edges) {
                const left = edge.left ?? [edge.from], right = edge.right ?? [edge.to];
                yield { title, edge: edge.id, left, right, ...(edge.label && { label: edge.label }), targets: targets(edge), text: [
                    side(left), item.type === 'hypergraph' || item.directed === false ? '↔' : '→', side(right),
                    edge.label, edge.text
                ].filter(Boolean).join(' ') };
            }
            for (const n of item.nodes) {
                yield { title, node: n.id, targets: targets(n), text: [labels.get(n.id), n.text].filter(Boolean).join(' ') };
            }
        } else if (diagramsOnly) continue;
        else if (item.type === 'symbols') {
            for (const row of item.rows) yield { title, ...row,
                text: [row.id, row.name === row.id ? '' : row.name, row.detail,
                    row.definition && '→ ' + row.definition].filter(Boolean).join('  ') };
        } else if (item.type === 'table') {
            for (const [k, v] of item.rows) yield { title, key: k, value: v, text: k + '  ' + v };
        } else if (item.type === 'list') {
            for (const row of item.items) yield { title, text: [row.text, row.detail].filter(Boolean).join(' ') };
        } else {
            for (const row of lines(item.content ?? [item.message, item.details].join('\n'))) yield { title, text: row.text };
        }
    }
}

// Pick snapshots from the trace headers before decompressing any plans. A
// text tile, or a later snapshot without a matching operator, cannot turn
// an older decision into the last decision in a series.
function scan({ file }, { names, title, series, last, op, fields, groupBy, tab, where = [] }, entry) {
    if (tab !== undefined && (op !== undefined || fields)) throw Error('Use --tab without --op or --fields');
    if (title === '' || op === '' || tab === '' || fields?.length === 0) throw Error('Empty scan selector');
    const predicates = where.map(term => {
        const i = term.indexOf('=');
        const key = (i < 0 ? term : term.slice(0, i)).trim();
        if (!key) throw Error('Use --where KEY or --where KEY=VALUE');
        return { key, value: i < 0 ? undefined : term.slice(i + 1) };
    });
    const matches = row => predicates.every(({ key, value }) =>
        Object.hasOwn(row, key) && (value === undefined || row[key] === value));
    const filter = title?.toLowerCase(), operator = op?.toLowerCase(), panel = tab?.toLowerCase();
    const scan = { entries: 0, tiles: 0, incomplete: 0 };
    function* rows() {
        for (const doc of documents(file, entry)) {
            scan.entries++;
            if (!doc.complete) scan.incomplete++;
            const candidates = inSeries(doc.tiles, series).filter(({ rule }) =>
                (rule.type === 'plan' || tab && !last) && (!filter || rule.title.toLowerCase() === filter));
            const final = new Map();
            if (last) for (const t of candidates) final.set(JSON.stringify([t.trace.id, t.rule.series]), t);
            for (const tile of candidates) {
                const { ref, trace, rule } = tile;
                if (last && final.get(JSON.stringify([trace.id, rule.series])) !== tile) continue;
                if (tab && !rule.features.info) continue;
                scan.tiles++;
                const body = payload(tile, names);
                const source = { ref, entry: doc.number, query: doc.title || trace.title, complete: tile.complete,
                    step: rule.title, series: rule.series };
                if (tab) {
                    for (const item of body.info) if (item.title.toLowerCase() === panel) {
                        for (const row of sections(item.sections)) if (matches(row)) yield { ...source, tab: item.title, ...row };
                    }
                    continue;
                }
                const selected = fields ?? groupBy ?? (where.length ? predicates.map(p => p.key) : trace.pinnedFields);
                for (const { node } of treeRows(body.tree)) {
                    if (node.ref || operator && node.op.toLowerCase() !== operator) continue;
                    const values = Object.fromEntries(node.a.map(f => [f.key, f.value]));
                    if (!matches(values)) continue;
                    const result = selected.includes('*') ? values : Object.fromEntries(selected
                        .filter(k => Object.hasOwn(values, k)).map(k => [k, values[k]]));
                    yield { ...source, node: node.id, op: node.op, label: node.l, fields: result };
                }
            }
        }
    }
    function format(r) {
        const parts = [r.ref, short(r.query, 48), !series && r.series && short(r.series, 24), !r.complete && 'incomplete', r.edge ?? r.node];
        if (tab) parts.push(short(r.text, 164));
        else parts.push(short(r.label || r.op, 80), ...Object.entries(r.fields).map(([k, v]) => k + '=' + short(v, 84)));
        return parts.filter(Boolean).join('  ');
    }
    return { summary: [tab || op || 'Operators', series, title, last && 'last per series'].filter(Boolean).join(' · '),
        scan, rows: rows(), format };
}

// Scans emit each tile's rows together, in entry order. Keep counts and
// one small, reusable reference per combination, never the decoded plans.
function summarizeScan(rows, scan, groupBy) {
    let count = 0, tiles = 0, entries = 0, lastRef, lastEntry, chars = 0;
    const groups = new Map();
    for (const row of rows) {
        if (row.ref !== lastRef) { tiles++; lastRef = row.ref; }
        if (row.entry !== lastEntry) { entries++; lastEntry = row.entry; }
        count++;
        if (!groupBy) continue;
        const fields = row.fields ?? row;
        const tuple = groupBy.map(k => Object.hasOwn(fields, k) ? fields[k] : null);
        if (tuple.some(v => v !== null && typeof v === 'object')) throw Error('Use scalar values for --group-by');
        const id = JSON.stringify(tuple);
        const group = groups.get(id);
        if (group) {
            group.count++;
            continue;
        }
        const { ref, query, complete, tab, node, edge } = row;
        const values = Object.fromEntries(groupBy.map((k, i) => [k, tuple[i]]));
        const first = { count: 1, values, ref, query, complete, tab, node, edge };
        chars += id.length + JSON.stringify(first).length;
        if (groups.size >= 4096 || chars > 4 * 1024 * 1024) throw Error('Too many distinct values. Narrow the scan before grouping.');
        groups.set(id, first);
    }
    const partial = scan.incomplete;
    const summary = count + (count === 1 ? ' match' : ' matches') + ' · ' + tiles + (tiles === 1 ? ' tile' : ' tiles') +
        ' · ' + entries + (entries === 1 ? ' entry' : ' entries') +
        (groupBy ? ' · ' + groups.size + (groups.size === 1 ? ' group' : ' groups') : '') +
        (partial ? ' · ' + partial + ' incomplete ' + (partial === 1 ? 'entry' : 'entries') + ' scanned' : '');
    function format(r) {
        const values = Object.entries(r.values).map(([k, v]) => k + '=' + (v === null ? '∅' : short(JSON.stringify(v), 72)));
        return [r.count, ...values, r.ref, r.edge ?? r.node, short(r.query, 48), !r.complete && 'incomplete'].filter(Boolean).join('  ');
    }
    return { summary, scan, count, tiles, entries, ...(groupBy && { groups: groups.size }),
        rows: [...groups.values()].sort((a, b) => b.count - a.count), format };
}

function info(input, { names, node, tab: tabName }, ref, requested) {
    if (tabName !== undefined) {
        if (node || requested || !tabName) throw Error('Use info FILE TILE --tab TITLE without a field or --node');
        requested = tabName;
    }
    const tile = one(input, ref);
    const body = payload(tile, names);
    const only = resolveNode(body, node);
    const heading = [ref, tile.rule.title, !tile.complete && 'incomplete'].filter(Boolean).join(' · ');
    if (only) {
        if (body.type === 'text') throw Error('A text tile has no plan nodes');
        for (const { node } of treeRows(body.tree)) {
            if (node.ref || node.id !== only) continue;
            const decisions = tile.trace.comparisonFields;
            const fields = node.a.map(field => ({
                key: field.key, value: field.value, details: field.details?.length ?? 0,
                ...(field.note && { note: field.note }),
                ...(decisions && { decision: decisions.includes(field.key) })
            })).sort((a, b) => Number(!!b.decision) - Number(!!a.decision));
            const summary = [heading, only, short(node.l || node.op)].join(' · ');
            if (!requested) {
                return { summary, rows: fields, format: r => [r.decision && '*', r.key, short(r.value, 162),
                    r.note && '· ' + short(r.note, 96), r.details && '…'].filter(Boolean).join(' ') };
            }
            const field = node.a.find(f => f.key.toLowerCase() === requested.toLowerCase());
            if (!field) throw Error('Unknown field ' + requested + ' on ' + only);
            const rows = field.details?.length ? sections(field.details) : [{ text: field.value, ...(field.note && { note: field.note }) }];
            return { summary: summary + ' · ' + field.key, rows,
                format: field.details?.length > 1 ? format : r => short(r.text, 208) + (r.note ? ' · ' + short(r.note, 120) : '') };
        }
        throw Error('Unknown node ' + only);
    }
    const tabs = body.info;
    const label = tab => tab.title.toLowerCase();
    const tab = requested && tabs.find(x => label(x) === requested.toLowerCase());
    if (requested && !tab) throw Error('Choose a tab: ' + tabs.map(t => t.title).join(', '));
    const rows = tab ? sections(tab.sections) : tabs.map(t => ({
        title: t.title, text: t.sections.map(s => s.nodes ? s.nodes.length + ' nodes · ' + s.edges.length + ' edges' +
            (s.comparisonKey ? ' · --graph ' + s.comparisonKey : '') :
            s.type === 'symbols' ? s.rows.length + ' entries' :
                s.type === 'switcher' ? s.options.map(o => o.title).join(' / ') : s.title || s.type).join(', ')
    }));
    function format(r) {
        return [r.title === tab?.title ? null : r.title, r.edge ?? r.node, short(r.text, 208)].filter(Boolean).join('  ');
    }
    return { summary: heading + ' · ' + (tab?.title ?? tabs.length + ' tabs'), rows, format };
}

function changes(input, options, entry) {
    const { tiles, complete } = input.file.entry(input.file.number(entry));
    function* rows() {
        let trace;
        const previous = new Map();
        // Adjacent pairs normally share one already validated snapshot.
        // Retain just that projection even when many series are interleaved.
        let last;
        function read(tile, names) {
            if (last?.tile !== tile) last = { tile, body: payload(tile, names) };
            return last.body;
        }
        for (const next of inSeries(tiles, options.series)) {
            if (next.rule.type !== 'plan') continue;
            if (trace !== next.trace) {
                previous.clear();
                trace = next.trace;
            }
            const { series, title } = next.rule;
            const a = previous.get(series);
            previous.set(series, next);
            if (!a) continue;
            const transition = { from: a.ref, to: next.ref, title, series };
            if (!PlanDiff.withinNodeCountLimits(a.rule.nodeCount, next.rule.nodeCount)) {
                yield { ...transition, skipped: 'plan size' };
                continue;
            }
            const result = diffTiles(a, next, options, read);
            if (!result.rows.length && !result.graphs && !result.limited) continue;
            const fields = [...new Set(result.rows.flatMap(row => Object.keys(row.fields ?? {})))];
            const operators = [...new Set(result.rows.map(row => row.afterOp ?? row.beforeOp))];
            // Provide one concrete lead when a value (e.g. a chosen exchange)
            // matches. Keep the unfiltered catalogue independent of plan size.
            const match = options.match?.toLowerCase();
            let evidence;
            if (match) {
                for (const row of result.rows) {
                    const values = [row.beforeOp, row.afterOp, row.before, row.after];
                    for (const [key, c] of Object.entries(row.fields ?? {})) {
                        values.push(key, c.a, c.b);
                    }
                    const hit = values.find(v => v?.toLowerCase().includes(match));
                    if (!hit) continue;
                    const start = Math.max(0, hit.toLowerCase().indexOf(match) - 24);
                    evidence = { change: row.change, operator: row.b ?? row.a, text: short(hit.slice(start), 64 + match.length) };
                    break;
                }
            }
            yield { ...transition, graphs: result.graphs, count: result.groups, limited: result.limited, fields, operators, evidence };
        }
    }
    return { summary: 'Plan changes' + (complete ? '' : ' · incomplete'), rows: rows(), complete,
        format: r => [r.from + ' → ' + r.to, short(r.title, 64),
            r.skipped ? 'skipped · ' + r.skipped : !r.count && r.graphs && !r.limited ? graphSummary(r.graphs[0]) :
                r.count + (r.limited ? ' (limited)' : ''),
            r.evidence ? '#' + r.evidence.change + ' ' + r.evidence.operator + ' ' + r.evidence.text :
                r.graphs?.find(item => item.evidence)?.evidence ?? short((r.fields?.length ? r.fields : r.operators ?? []).slice(0, 4).join(', '), 96)].filter(Boolean).join('  ') };
}

// Keep only selectors and small keys across entries. Source mode handles
// timestamped captures without keeping or printing potentially large SQL.
function* lastPlans(file, after, options) {
    const filter = options.match?.toLowerCase(), byText = options.by === 'text';
    const selected = !after && options.entry !== undefined
        ? documents(file, options.entry) : file.catalogue(byText ? undefined : filter);
    for (const doc of selected) {
        const last = new Map(), texts = new Map();
        for (const tile of doc.tiles) {
            const { rule, trace, ref } = tile;
            if (rule.type === 'text') {
                if (byText && !texts.has(trace)) texts.set(trace, tile);
                continue;
            }
            if (options.series !== undefined && options.series !== rule.series) continue;
            last.set(JSON.stringify([trace.id, rule.series]), { trace, series: rule.series, nodeCount: rule.nodeCount,
                ref: after ? 'after:' + ref : ref, complete: doc.complete, entry: doc.number, traceId: trace.id });
        }
        const keys = new Map();
        for (const { trace, ...plan } of last.values()) {
            const title = doc.traces.length > 1 && doc.title ? doc.title + ' · ' + trace.title : doc.title || trace.title;
            if (!keys.has(trace)) {
                const text = byText ? (texts.has(trace) ? payload(texts.get(trace), 'ids').text : '') : title;
                const include = !filter || text.toLowerCase().includes(filter);
                const key = byText ? (text.trim() ? createHash('sha256').update(text).digest('hex') : null) : title;
                keys.set(trace, include ? key : undefined);
            }
            const key = keys.get(trace);
            if (key !== undefined) yield { ...plan, title, key };
        }
    }
}

// Keep at most one pair of histories live. Pair in recorded order. A gap
// or a renamed step makes later positions unsafe to pair, especially when
// the same rule fires several times. Report the boundary without guessing.
function comparePair(input, options, before, after) {
    function history(file, plan) {
        if (!options.first) return [one(input, plan.ref)];
        return file.entry(plan.entry).tiles.filter(({ rule, trace }) =>
            trace.id === plan.traceId && rule.series === plan.series && rule.type === 'plan');
    }
    const left = history(input.file, before), right = history(input.source('after'), after);
    for (let i = 0; i < Math.max(left.length, right.length); i++) {
        const a = left[i], b = right[i];
        const at = { from: a?.ref, to: b && 'after:' + b.ref };
        if (options.first) {
            at.index = i + 1;
            if (i) at.previous = { from: left[i - 1].ref, to: 'after:' + right[i - 1].ref };
            if (!a || !b || a.stage.name !== b.stage.name || a.group.name !== b.group.name || a.rule.title !== b.rule.title) {
                const step = tile => tile && [tile.stage.name, tile.group.name, tile.rule.title].filter(Boolean).join(' · ');
                return { ...at, status: 'step mismatch', beforeStep: step(a), afterStep: step(b) };
            }
            at.stage = a.stage.name;
            at.step = a.rule.title;
        }
        if (!PlanDiff.withinNodeCountLimits(a.rule.nodeCount, b.rule.nodeCount)) return { ...at, status: 'plan size' };
        const result = diffTiles(a, b, options);
        if (!result.rows.length && !result.graphs && !result.limited) continue;
        return { ...at, status: result.limited ? 'limited' : 'changed', count: result.groups,
            ...(result.graphs && { graphs: result.graphs }),
            fields: [...new Set(result.rows.flatMap(item => Object.keys(item.fields ?? {})))] };
    }
}

function compare(input, options) {
    const pairs = new Map(), rows = [];
    const selected = options.entry === undefined ? null : new Set();
    for (const side of ['before', 'after']) {
        const after = side === 'after';
        const file = after ? input.source('after') : input.file;
        for (const plan of lastPlans(file, after, options)) {
            // Missing source must never pair two unrelated compilations.
            const key = JSON.stringify([plan.key, plan.series, plan.key === null ? plan.ref : null]);
            // Restrict by query, not by series. A new series in the later
            // run must still be visible as an unpaired plan.
            if (selected) {
                if (after && !selected.has(plan.key)) continue;
                if (!after && plan.key !== null) selected.add(plan.key);
            }
            const pair = pairs.get(key) ?? { title: plan.title, series: plan.series };
            if (pair[side]) pair.ambiguous = true;
            else pair[side] = plan;
            pairs.set(key, pair);
        }
    }

    let unchanged = 0, changed = 0;
    for (const { title, series, before, after, ambiguous } of pairs.values()) {
        const row = { title, series };
        if (ambiguous) {
            rows.push({ ...row, status: 'ambiguous' });
            continue;
        }
        row.from = before?.ref;
        row.to = after?.ref;
        if (before?.key === null || after?.key === null) row.status = 'missing text';
        else if (!before || !after) row.status = before ? 'missing after' : 'missing before';
        else if (!before.complete || !after.complete) row.status = 'incomplete';
        else {
            const change = comparePair(input, options, before, after);
            if (!change) {
                ++unchanged;
                continue;
            }
            if (change.status === 'changed') ++changed;
            Object.assign(row, change);
        }
        rows.push(row);
    }
    const unverified = pairs.size - changed - unchanged;
    return { summary: pairs.size ? changed + ' changed · ' + unchanged + ' unchanged · ' + unverified + ' unverified' : 'No matching plans',
        changed, unchanged, unverified, rows,
        format: row => [short(row.title, 80), row.series && short(row.series, 38),
            row.index && '#' + row.index, row.step && short(row.step, 60),
            row.status === 'step mismatch' ? 'step mismatch (' + short(row.beforeStep ?? '∅', 58) + ' → ' + short(row.afterStep ?? '∅', 58) + ')' :
                row.status !== 'changed' ? row.status : !row.count && row.graphs ? graphSummary(row.graphs[0]) :
                row.count + (row.count === 1 ? ' change' : ' changes'),
            row.fields?.length && short(row.fields.slice(0, 4).join(', '), 96),
            row.from || row.to ? (row.from || '∅') + ' → ' + (row.to || '∅') : ''].filter(Boolean).join('  ') };
}

module.exports = { overview, summary, tail, plan, find, scan, summarizeScan, diff, info, changes, compare };
