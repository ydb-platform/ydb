#!/usr/bin/env node
'use strict';

const { parseArgs, stripVTControlCharacters } = require('node:util');

const portable = module.filename.endsWith('.cjs');
const tool = 'node ' + (portable ? printable(require('node:path').basename(module.filename)) : 'tools/trace.js');
const scanUsage = `${tool} scan FILE [ENTRY] [--series NAME] [--title STEP] [--last]
  --op OP --where KEY[=VALUE] --fields K,K    filter one operator at a time
  --tab TITLE --where edge|node               inspect diagram items
  --group-by KEY[,KEY]                        count values with one example for each
  --match TERM --limit N --offset N --json    inspect a page, or --count for totals
Repeat --where to require every condition on one row. Keys and values are exact.
--last selects the last saved plan per trace and series before filtering rows.
Pass a returned ref and --edge ID or --graph-node ID to show or image.`;
const usage = `${tool} <command>
  summary FILE [ENTRY]              count series, with first and last refs inside an entry
  overview FILE [ENTRY]             list entries or tiles, optionally --match TERM
  tail FILE [ENTRY]                 latest saved steps first, defaults to the last entry
  plan FILE ENTRY/TILE              plan or SQL, with --node ID, --fields K,K or --mode text for source
                                     --node also accepts a bound symbol ID to follow its definition
  info FILE ENTRY/TILE [TAB]        list info tabs or read their evidence
  info FILE ENTRY/TILE --node ID [FIELD]  inspect an operator or its field details
  changes FILE ENTRY                find transitions with execution changes
  find FILE TERM [ENTRY]            search operators, fields, diagrams, titles and text
  scan FILE [ENTRY]                 query operators or --tab TITLE across snapshots
                                     --last per series, --title STEP, --op OP, --fields K,K
                                     repeat --where KEY[=VALUE] on one row, --count or --group-by KEY[,KEY]
  compare BEFORE AFTER              compare final plans, or --first for the first divergence
                                     --entry ENTRY selects one query in BEFORE
  diff FILE ENTRY/TILE ENTRY/TILE   compare decisions, or --graph KEY for a linked diagram
  show FILE ENTRY... -o OUT.html    extract complete queries and their initial views
  show FILE TILE... -o OUT.html     open selected tiles side by side, auto-diff two plans
  image FILE ENTRY -o OUT.png       capture a saved review with its layout and highlights
  image FILE TILE... -o OUT.png     render the viewer, or --tab TITLE --diagram for a diagram alone
  image FILE TILE -o OUT.svg        export a hypergraph with Node alone, optionally --edge ID or --graph-node ID
  recover FILE -o OUT.html          rebuild complete tiles, optionally --compact
  serve FILE [TILE...] [--port N]   host a read-only snapshot on loopback
  emit SPEC.json -o OUT.html        author a report, use - for standard input

Use 9/tile-23, "9/title:Exact title", 9/first:SERIES or 9/last:SERIES.
Use "@Exact title" in place of a number for an unambiguous entry.
Add name: to a selector for --source name=FILE. Show/image accept
--mode graph|tree|text, --separate, --change N, --node ID, --edge ID, --graph-node ID, --tab TITLE,
--info-height PX, --names explain.
Image accepts --size WxH, --fit for the entire graph, or --mode graph --diagram for the plan alone.
Inspect with --limit N (default 12), --offset N, --json or --names ids|explain|debug.
Use --series NAME on summary, overview, tail, changes, compare, scan or find.
Use overview FILE --incomplete to locate interrupted entries.
Compare pairs titles by default. Use --by text to pair the first source text per trace.
--match filters the pairing key.
Use COMMAND --help for a short example.`;

const help = {
    scan: scanUsage,
    summary: `${tool} summary FILE [ENTRY] [--series NAME]
Read the index without decoding plans. An entry number or "@Exact title" also gives first and last refs.`,
    overview: `${tool} overview FILE [ENTRY] [--match TERM] [--series NAME]
List entries or list the steps inside one entry. Use --incomplete without ENTRY to find partial captures.`,
    tail: `${tool} tail FILE [ENTRY] [--series NAME]
Read the latest saved steps first. Defaults to the last entry.`,
    plan: `${tool} plan FILE ENTRY/TILE [--node ID] [--fields K,K] [--names ids|explain|debug]
Use --node with a node or symbol ID, --mode text for source, or --match TERM to narrow the output.
Use --source after=FILE for a ref prefixed with after:.`,
    info: `${tool} info FILE ENTRY/TILE [--tab TITLE]
List available tabs or read a tab. A positional title also works.
Use --node ID [FIELD] for operator details. An asterisk marks an execution decision.
Use --source after=FILE for a ref prefixed with after:.`,
    find: `${tool} find FILE TERM [ENTRY] [--series NAME]
Search titles, text, operators, fields and diagrams. Use scan for exact row filters.`,
    changes: `${tool} changes FILE ENTRY [--series NAME] [--match TERM]
Compare adjacent plans within each series. Pass a pair of returned refs to diff or show.`,
    compare: `${tool} compare BEFORE AFTER [--entry ENTRY] [--series NAME] [--by text] [--first]
Pair by exact title or by first source text. --match filters that key. --entry selects from BEFORE.
Defaults to final plans. --first stops at the first changed decision or unverified step in each series.
A step mismatch stops alignment. Use the returned refs with diff BEFORE FROM TO --source after=AFTER.`,
    diff: `${tool} diff FILE FROM TO [--source after=FILE] [--graph KEY]
Compare two plans or one named diagram.
diff before.html 1/last:plan after:1/last:plan --source after=after.html`,
    show: `${tool} show FILE ENTRY... -o OUT.html
${tool} show FILE TILE... -o OUT.html [--mode tree|graph|text] [--tab TITLE]
Pass two tile refs to open a diff or add --separate. Use --change N or --node ID to focus.
Across files use --source after=FILE and prefix the second ref with after:.`,
    image: `${tool} image FILE TILE... -o OUT.png [--mode graph --fit] [--size WxH]
Use an entry for its saved layout. PNG requires Playwright and Chromium.
For a hypergraph, use a single tile with --tab TITLE --diagram -o OUT.svg [--edge ID] using Node alone.`,
    serve: `${tool} serve FILE [TILE...] [--port N]
Host a read-only snapshot on loopback. Omitting the port picks an available one.`,
    recover: `${tool} recover FILE -o OUT.html [--compact]
Copy verified steps to a new report. Preserve the original and the incomplete flags.`,
    emit: `${tool} emit SPEC.json -o OUT.html [--source FILE]
Use - to read JSON on stdin. For example, with --source run.html
{"entries":[{"title":"Review","tiles":["1/a","1/b"],"compare":true}]}`
};

function printable(text) {
    return stripVTControlCharacters(String(text)).replace(/[\p{Cc}\u2028\u2029]/gu, ' ');
}

function* matchingRows(rows, match) {
    function matches(value) {
        if (value && typeof value === 'object') return Object.values(value).some(matches);
        return (typeof value === 'string' || typeof value === 'number') && String(value).toLowerCase().includes(match);
    }
    for (const row of rows) {
        // Field names are part of the displayed decision. Structural JSON
        // keys like "before" and "inputs" are not searchable content.
        if (!match || matches(row) || row.fields && !Array.isArray(row.fields) && Object.keys(row.fields).some(matches)) yield row;
    }
}

function main(args, write = console.log) {
    const command = args[0];
    const hint = Object.hasOwn(help, command) ? help[command] : usage;
    if (!args.length || args.includes('--help') || args.includes('-h')) return write(hint);
    const counts = { summary: [1, 2], overview: [1, 2], tail: [1, 2], plan: [2], info: [2, 3], changes: [2], find: [2, 3], scan: [1, 2], compare: [2], diff: [3], emit: [1], recover: [1] };
    const present = ['show', 'image', 'serve', 'recover'].includes(command);
    const string = { type: 'string' }, flag = { type: 'boolean' };
    const report = command === 'emit' || present;
    const { values, positionals } = parseArgs({
        args: args.slice(1), allowPositionals: true,
        options: {
            ...((report || ['diff', 'plan', 'info'].includes(command)) && command !== 'recover' ? { source: { type: 'string', multiple: true } } : {}),
            ...(['summary', 'overview', 'tail', 'changes', 'compare', 'find', 'scan'].includes(command) ? { series: string } : {}),
            ...(command === 'scan' ? { last: flag, title: string, op: string, tab: string, count: flag, 'group-by': string,
                where: { type: 'string', multiple: true } } : {}),
            ...(command === 'overview' ? { incomplete: flag } : {}),
            ...(command === 'compare' ? { by: string, entry: string, first: flag } : {}),
            ...(command === 'info' ? { tab: string } : {}),
            ...(command === 'plan' ? { mode: string } : {}),
            ...(command === 'diff' ? { graph: string } : {}),
            ...(['diff', 'plan', 'scan'].includes(command) ? { fields: string } : {}),
            ...(['plan', 'info'].includes(command) ? { node: string } : {}),
            ...(present && command !== 'recover' ? { mode: string, change: string, tab: string, edge: string,
                node: string, separate: flag, names: string, 'info-height': string, 'graph-node': string } : {}),
            ...(['show', 'image'].includes(command) ? { size: string, diagram: flag, fit: flag } : {}),
            ...(command === 'recover' ? { compact: flag } : {}),
            ...(command === 'serve' ? { port: string } : {}),
            ...(report ? (command === 'serve' ? {} : { output: { type: 'string', short: 'o' } })
                : { names: string, limit: string, offset: string, match: string, json: flag })
        }
    });
    if (Object.hasOwn(counts, command) ? !counts[command].includes(positionals.length)
        : !present || positionals.length < (command === 'serve' ? 1 : 2)) throw Error(hint);
    const [file, ...params] = positionals;
    const { modes, sources } = require('./trace/reader');
    if (command === 'emit') {
        if (!values.output) throw Error('Specify -o REPORT.html');
        const result = require('./trace/emit').emit(file, values.output, sources(values.source));
        return write(`${result.entries} ${result.entries === 1 ? 'entry' : 'entries'}, ` +
            `${result.tiles} ${result.tiles === 1 ? 'tile' : 'tiles'} → ${printable(values.output)}`);
    }

    if (present) {
        if (values.names && !modes.includes(values.names)) throw Error('--names expects ids, explain or debug');
        const input = sources(values.source, file);
        return require('./trace/present').present(command, input, params, {
            ...values, graphNode: values['graph-node'], infoHeight: values['info-height']
        }, text => write(printable(text)));
    }
    const names = values.names ?? 'ids';
    if (!modes.includes(names)) throw Error('--names expects ids, explain or debug');
    const limit = Number(values.limit ?? 12), offset = Number(values.offset ?? 0);
    if (!Number.isSafeInteger(limit) || limit < 1 || !Number.isSafeInteger(offset) || offset < 0) {
        throw Error('Use a positive --limit and nonnegative --offset');
    }
    if (values.by !== undefined && !['title', 'text'].includes(values.by)) throw Error('--by expects title or text');
    const input = sources(command === 'compare' ? ['after=' + params[0]] : values.source, file);
    if (values.series === '') throw Error('Specify a series name');
    if (values.count && (values.limit !== undefined || values.offset !== undefined)) throw Error('Use --count without pagination');
    const groupBy = values['group-by']?.split(',').map(key => key.trim());
    if (groupBy && (values.count || values.fields !== undefined || new Set(groupBy).size !== groupBy.length ||
        groupBy.some(key => !key || key === '*'))) throw Error('Use --group-by KEY[,KEY] without --fields or --count');
    const options = { ...values, names, groupBy, fields: values.fields?.split(',').map(key => key.trim()).filter(Boolean) };
    const inspect = require('./trace/inspect');
    const output = inspect[command](input, options, ...params);
    const match = command === 'compare' ? null : values.match?.toLowerCase();
    const selected = matchingRows(output.rows, match);
    const { summary, rows, format, ...meta } = values.count || groupBy
        ? inspect.summarizeScan(selected, output.scan, groupBy)
        : { ...output, rows: selected };
    const page = [];
    let seen = 0, more = false;
    for (const row of rows) {
        if (seen++ < offset) continue;
        if (page.length === limit) { more = true; break; }
        page.push(row);
    }
    const next = more ? offset + limit : null;
    if (values.json) return write(JSON.stringify({ summary, ...meta, rows: page, next }));
    write(printable(summary).slice(0, 320));
    if (!seen && !values.count && command !== 'compare' && (match || values.series || values.incomplete || command === 'find' || command === 'scan')) write('No matches');
    for (const row of page) write(printable(format(row)).slice(0, 480));
    if (more) write('… --offset ' + next);
}

if (require.main === module) {
    // Consumers such as head close the pipe as soon as they have enough rows.
    process.stdout.on('error', error => {
        if (error.code !== 'EPIPE') throw error;
    });
    Promise.resolve().then(() => main(process.argv.slice(2))).catch(error => {
        console.error(error.message === usage || Object.values(help).includes(error.message) ? error.message : 'trace: ' + printable(error.message).slice(0, 480));
        process.exitCode = 1;
    });
}

module.exports = { main };
