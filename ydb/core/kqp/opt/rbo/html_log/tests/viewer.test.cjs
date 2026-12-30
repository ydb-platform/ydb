'use strict';

// Run with Node and Python from any working directory, without installing packages.
const assert = require('node:assert/strict');
const { execFileSync, spawnSync } = require('node:child_process');
const { createHash } = require('node:crypto');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const test = require('node:test');
const vm = require('node:vm');
const { modules, viewerAssets } = require('../tools/trace/assemble');

const root = path.resolve(__dirname, '..');
const python = process.env.PYTHON || (process.platform === 'win32' ? 'python' : 'python3');
const build = dir => [python, ['-B', path.join(dir, 'tools/assemble_viewer.py')]];
const options = { encoding: 'utf8', maxBuffer: 8 * 1024 * 1024 };

function temporary(t) {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'optimizer-trace-'));
    t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
    return dir;
}

test('the native build and CLI embed the same standalone browser script', () => {
    const native = execFileSync(...build(root), options);
    const { viewer, sansRange } = viewerAssets();
    const sans = fs.readFileSync(path.join(root, 'js/vendor/geist/geist-sans.woff2'));
    assert.ok(viewer.slice(...sansRange) === sans.toString('base64'), 'wrong SVG font bytes');
    assert.ok(native === viewer, 'Python and Node produced different source');
    assert.doesNotMatch(viewer, /<\/?script|<!--/i);
    new vm.Script(viewer);
    const { files } = modules('28_bootstrap.js');
    const included = files.filter(name => /^\d\d_/.test(name)).sort();
    const local = fs.readdirSync(path.join(root, 'js')).filter(name => /^\d\d_.*\.js$/.test(name)).sort();
    assert.deepEqual(included, local, 'unreachable module');
    assert.ok(!files.includes('reader.js'));
    const rule = path.join(root, 'ya.make');
    if (fs.existsSync(rule)) {
        const inputs = new Set(fs.readFileSync(rule, 'utf8').trim().split(/\s+/));
        for (const name of files) assert.ok(inputs.has('js/' + name), 'missing build input ' + name);
    }
});

test('each pinned dependency matches the checked-in bytes', () => {
    const hashes = JSON.parse(fs.readFileSync(path.join(root, 'js/vendor/sha256.json'), 'utf8'));
    for (const [file, hash] of Object.entries(hashes)) {
        const bytes = fs.readFileSync(path.join(root, 'js', file));
        assert.equal(createHash('sha256').update(bytes).digest('hex'), hash, file);
    }
});

test('both assemblers stop on incomplete imports, cycles, or unsafe embedding', t => {
    const dir = temporary(t);
    for (const folder of ['js', 'tools']) fs.cpSync(path.join(root, folder), path.join(dir, folder), { recursive: true });
    const file = path.join(dir, 'js/28_bootstrap.js');
    const copy = require(path.join(dir, 'tools/trace/assemble'));
    for (const [body, expected] of [
        ["import { absent } from './01_trace_data.js';\nexport {};", /imports missing absent/],
        ["import { self } from './28_bootstrap.js';\nexport {};", /Circular dependency/],
        ["import value from './01_trace_data.js';\nexport {};", /named imports/],
        ["const html = '</ScRiPt>';\nexport {};", /Unsafe markup/],
        ["const html = '<!--';\nexport {};", /Unsafe markup/]
    ]) {
        fs.writeFileSync(file, body);
        assert.throws(copy.viewerAssets, expected);
        const child = spawnSync(...build(dir), options);
        assert.notEqual(child.status, 0);
        assert.equal(child.stdout, '');
        assert.match(child.stderr, expected);
    }
});

test('the CLI writes the local viewer and reads the comparison back offline', t => {
    const dir = temporary(t);
    const report = path.join(dir, 'example.html');
    const spec = path.join(dir, 'example.json');
    const cli = (...args) => execFileSync(process.execPath, [path.join(root, 'tools/optimizer-trace.cjs'), ...args],
        { ...options, cwd: dir });
    const tiles = [42, 17].map(rows => ({ tree: { op: 'Read', id: 'r', fields: { rows } } }));
    fs.writeFileSync(spec, JSON.stringify({ entries: [{ tiles, pin: ['rows'], compare: true }] }));
    cli('emit', spec, '-o', report);
    const html = fs.readFileSync(report, 'utf8');
    const assets = viewerAssets();
    const icon = fs.readFileSync(path.join(root, 'js/favicon.svg'), 'base64');
    assert.ok(html.includes('href="data:image/svg+xml;base64,' + icon + '"'), 'missing embedded favicon');
    for (const asset of ['viewer', 'css', 'decoder', 'wasm']) {
        assert.ok(html.includes(assets[asset]), 'missing ' + asset);
    }
    const refs = JSON.parse(cli('overview', report, '1', '--json')).rows.map(tile => tile.ref);
    const plan = JSON.parse(cli('plan', report, refs[0], '--json'));
    assert.equal(plan.rows[0].fields.rows, '42');
    const change = JSON.parse(cli('diff', report, ...refs, '--json')).rows[0];
    assert.equal(change.fields.rows.a, '42');
    assert.equal(change.fields.rows.b, '17');
});
