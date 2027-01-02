'use strict';

const fs = require('node:fs');
const http = require('node:http');
const os = require('node:os');
const path = require('node:path');
const { report, ensureOutput } = require('./emit');
const { PlanDiff } = require('./reader');

// Only host a freshly generated viewer. Never run the scripts in an input HTML
// file, serve its directory, or expose arbitrary paths to a browser.
const headers = {
    'Content-Type': 'text/html; charset=utf-8',
    'Cache-Control': 'no-store',
    'X-Content-Type-Options': 'nosniff',
    'Content-Security-Policy': "default-src 'none'; script-src 'unsafe-inline' 'wasm-unsafe-eval'; style-src 'unsafe-inline'; font-src data:; img-src data: blob:; worker-src blob:; base-uri 'none'; form-action 'none'"
};

function serve(file, port, ready) {
    const size = fs.statSync(file).size;
    const server = http.createServer((req, res) => {
        if (req.url !== '/' || !['HEAD', 'GET'].includes(req.method)) {
            res.writeHead(404).end();
            return;
        }
        res.writeHead(200, { ...headers, 'Content-Length': size });
        if (req.method === 'HEAD') return res.end();
        const stream = fs.createReadStream(file);
        stream.on('error', () => res.destroy());
        res.on('close', () => stream.destroy());
        stream.pipe(res);
    });
    server.listen(port, '127.0.0.1', () => ready('http://127.0.0.1:' + server.address().port + '/'));
    return server;
}

const planImage = opts => opts.diagram && opts.mode === 'graph' && !opts.tab && !opts.edge && !opts.graphNode;

function view(input, refs, opts) {
    const infoHeight = opts.infoHeight === undefined ? undefined : Number(opts.infoHeight);
    const diagramItem = opts.edge || opts.graphNode;
    if (!refs.length) {
        if (opts.mode || opts.change !== undefined || opts.tab || diagramItem || opts.node || opts.names || opts.diagram || opts.separate || infoHeight !== undefined) throw Error('Select tiles for view options');
        return {};
    }
    const selected = refs.map(ref => {
        const tiles = input.select(ref);
        if (tiles.length !== 1 || ref.endsWith('/*')) throw Error('Select one tile per reference');
        return tiles[0];
    });
    if (opts.mode === 'graph' && selected.some(tile => tile.rule.type !== 'plan')) {
        throw Error('Graph mode requires plan tiles');
    }
    if (opts.node && (diagramItem || opts.diagram && !planImage(opts))) throw Error('Choose a plan node or an info diagram');
    const highlight = opts.tab || diagramItem ? {
        ...(opts.tab && { tab: opts.tab }), ...(opts.edge && { graphEdge: opts.edge }), ...(opts.graphNode && { graphNode: opts.graphNode })
    } : undefined;
    const tiles = refs.map(from => ({ from, ...(highlight && { highlight }), ...(opts.node && { focus: opts.node }) }));
    const compare = opts.mode !== 'text' && !opts.separate && selected.length === 2 &&
        PlanDiff.withinNodeCountLimits(selected[0].rule.nodeCount, selected[1].rule.nodeCount);
    const entry = { tiles, compare, mode: opts.mode, info: planImage(opts) ? false : highlight ? true : undefined, infoHeight, names: opts.names,
        ...(opts.change !== undefined && { change: Number(opts.change) }) };
    return { entries: [entry] };
}

function dimensions(size) {
    const match = /^(\d+)x(\d+)$/.exec(size ?? '1600x960');
    if (!match || match.slice(1).some(n => Number(n) < 360 || Number(n) > 4096)) {
        throw Error('Use --size WIDTHxHEIGHT, each 360–4096');
    }
    return { width: Number(match[1]), height: Number(match[2]) };
}

// Use the very same virtualized Dagre viewport for an isolated plan. Size
// the browser to the final graph bounds, leaving the surrounding chrome
// outside the captured area. A focused node keeps its readable camera.
async function framePlan(page, scope, opts) {
    const viewport = scope.locator('.plan-graph-viewport:visible').first();
    await page.addStyleTag({ content: '.plan-graph-controls, .plan-toolbar, .plan-graph-details {display:none!important}' });
    if (opts.size || !opts.node) {
        const bounds = opts.size ? dimensions(opts.size) : await viewport.evaluate(el => ({
            width: Math.min(4096, Math.max(400, Number(el.dataset.graphWidth))),
            height: Math.min(4096, Math.max(360, Number(el.dataset.graphHeight) + 32))
        }));
        // Keep the requested pixel area inside the pane even when its
        // controls reflow at a breakpoint.
        await page.setViewportSize({ width: bounds.width + 160, height: bounds.height + 240 });
        await viewport.evaluate((host, { width, height }) => {
            host.style.cssText = 'flex:none;width:' + width + 'px;height:' + height + 'px';
        }, bounds);
    }
    return viewport;
}

async function screenshot(file, output, opts, { count, compare, change, whole }) {
    const viewport = dimensions(opts.size);
    let chromium, browser;
    try {
        ({ chromium } = require('playwright'));
    } catch (error) {
        if (error.code !== 'MODULE_NOT_FOUND') throw error;
        throw Error('PNG export needs Playwright and its Chromium browser. Install playwright next to the CLI and run npx playwright install chromium.');
    }
    const staging = fs.mkdtempSync(path.join(path.dirname(output), '.trace-image-'));
    const pending = path.join(staging, 'preview.png');
    try {
        browser = await chromium.launch({ headless: true });
        const page = await browser.newPage({ viewport, deviceScaleFactor: opts.size ? 1 : 1.5, reducedMotion: 'reduce', serviceWorkers: 'block' });
        const errors = [];
        page.on('pageerror', e => errors.push(e.message));
        const url = 'http://127.0.0.1/';
        await page.route('**/*', route => route.request().url() === url
            ? route.fulfill({ path: file, headers }) : route.abort());
        await page.goto(url);
        const wait = async root => {
            await page.waitForFunction(selector => {
                const doc = globalThis.document;
                const pending = doc.querySelectorAll('.tree-loading, [data-plan-layout="pending"]');
                return doc.querySelector('.payload-error, .diff-error, [data-plan-layout="failed"]') ||
                    (doc.querySelector(selector) && !Array.from(pending).some(n => {
                        const rect = n.getBoundingClientRect();
                        return rect.width && rect.height && rect.right > 0 && rect.bottom > 0 &&
                            rect.left < doc.documentElement.clientWidth && rect.top < doc.documentElement.clientHeight;
                    }));
            }, root);
            const error = page.locator('.payload-error, .diff-error, [data-plan-layout="failed"]').first();
            if (await error.count()) throw Error((await error.innerText()) || 'Could not render selection');
        };
        await wait(whole ? '.stage-header-bar, .trace-empty-card' : '.rule-cell.expanded');
        if (compare) {
            await page.waitForFunction(change => {
                const doc = globalThis.document;
                const count = doc.querySelector('#diff-chip .diff-change-count')?.textContent;
                return doc.querySelector('.diff-error, .payload-error') ||
                    (count && count !== '…' && (!change || count.startsWith(change + '/')));
            }, Number(change));
            await wait('.rule-cell.expanded');
        }
        let capture = page;
        const graphOnly = planImage(opts);
        if (!whole && (count === 1 || compare) && (!opts.diagram || graphOnly)) {
            const enter = page.locator('.rule-cell.expanded .tree-fullscreen:visible').first();
            if (await enter.count()) {
                await enter.click();
                await wait(compare ? '.fullscreen-diff-side' : '#fullscreen-root .fullscreen-rule');
            }
        }
        if (opts.mode === 'text') await wait('.rule-text-content');
        if (opts.mode === 'graph' && (!opts.diagram || graphOnly)) {
            const scope = await page.locator('#fullscreen-root .fullscreen-rule:visible, .fullscreen-diff-side:visible').count()
                ? page.locator('#fullscreen-root') : page;
            await scope.locator('.plan-graph-card:visible, [data-plan-layout="failed"]:visible').first().waitFor();
            if (await scope.locator('[data-plan-layout="failed"]:visible').count()) throw Error('Graph layout failed');
            if (graphOnly) capture = await framePlan(page, scope, opts);
            if (opts.fit || graphOnly && !opts.node) {
                for (const fit of await scope.locator('[data-graph-camera="fit"]').all()) {
                    await fit.evaluate(button => button.click());
                }
            }
        }
        // The fullscreen action can land over a camera control. Clear
        // pointer hover before capturing a deterministic frame.
        await page.mouse.move(0, 0);
        await page.evaluate(async () => {
            const w = globalThis;
            await w.document.fonts.ready;
            await new Promise(resolve => w.requestAnimationFrame(() => w.requestAnimationFrame(() => resolve())));
        });
        if (errors.length) throw Error(errors[0]);
        if (opts.diagram && !graphOnly) {
            const diagrams = page.locator('.info-graph-model-svg:visible');
            const svg = (opts.edge || opts.graphNode ? diagrams.filter({ has: page.locator('.info-target-selected') }) : diagrams).first();
            if (!await svg.count()) throw Error('No visible diagram. Choose an info tab with --tab.');
            // Keep the live SVG and its theme. The isolated image has no
            // scrollbars or controls, even when the pane is normally clipped.
            const bounds = await svg.evaluate((element, requested) => {
                const doc = globalThis.document;
                const view = element.viewBox.baseVal;
                const scale = Math.min(1.5, 4000 / view.width, 4000 / view.height);
                const frame = doc.createElement('div');
                frame.className = 'info-graph-model';
                const width = requested?.width ?? Math.ceil(view.width * scale);
                const height = requested?.height ?? Math.ceil(view.height * scale);
                frame.style.cssText = 'position:fixed;inset:0;z-index:99999;background:var(--surface-rule);border:none;overflow:hidden';
                // Keep the SVG's scoped marker references for selected edges.
                Object.assign(element.style, {
                    maxWidth: 'none', maxHeight: 'none', margin: '0',
                    width: width + 'px', height: height + 'px'
                });
                frame.append(element);
                doc.body.append(frame);
                return { width, height };
            }, opts.size ? viewport : undefined);
            await page.setViewportSize(bounds);
        }
        if (await page.locator('.graph-detail-limit:visible').count()) {
            throw Error('Graph too dense to capture every node. Choose a node with --node or use the interactive HTML.');
        }
        await capture.screenshot({ path: pending, animations: 'disabled' });
        if (errors.length) throw Error(errors[0]);
        fs.renameSync(pending, output);
    } finally {
        fs.rmSync(staging, { recursive: true, force: true });
        await browser?.close();
    }
}

function present(command, input, refs, opts, write) {
    const output = opts.output;
    if (opts.infoHeight !== undefined && (opts.diagram || /\.svg$/i.test(output))) throw Error('A diagram alone has no info panel height');
    if (opts.graphNode && opts.edge) throw Error('Choose one --edge or --graph-node');
    if (opts.graphNode === '' || opts.edge === '' || opts.tab === '') throw Error('Empty diagram selector');
    const image = command === 'image' || command === 'show' && /\.png$/i.test(output);
    if (command !== 'serve') {
        if (!output) throw Error('Specify -o REPORT.html or -o IMAGE.png');
        ensureOutput(output, input);
        if ((command === 'image' || command === 'show') && /\.svg$/i.test(output)) {
            require('./diagram').exportDiagram(input, refs, opts, opts.size ? dimensions(opts.size) : undefined);
            return write(output);
        }
        if (image && !/\.png$/i.test(output)) throw Error('Use -o IMAGE.png');
        if (!image && !/\.html?$/i.test(output)) throw Error('Use -o REPORT.html');
    }
    if (opts.diagram && (!image || refs.length !== 1)) throw Error('--diagram needs one tile and PNG output');
    if (opts.fit && (!image || opts.mode !== 'graph' || opts.diagram && !planImage(opts))) {
        throw Error('--fit requires a graph PNG with --mode graph');
    }
    if (opts.size && !image) throw Error('--size applies to PNG output');
    if (image && !refs.length) throw Error('Select at least one tile for a PNG');
    const port = Number(opts.port ?? 0);
    if (!Number.isInteger(port) || port < 0 || port > 65535) throw Error('Invalid loopback port');
    // Selecting entire queries retains their original steps, view hints
    // and completion status. Avoid assembling one enormous synthetic trace.
    const whole = refs.length > 0 && refs.every(ref => /^(?:[1-9]\d*|@[^/]+)$/.test(ref));
    if (whole && image && refs.length !== 1) throw Error('Choose one entry or specific tiles for a PNG');
    const copy = whole ? refs.map(input.file.number) : !refs.length;
    const spec = view(input, whole ? [] : refs, opts);
    if (!image && command !== 'serve') {
        const markers = command === 'recover' ? input.file.markers : undefined;
        const result = report(spec, output, input, { compact: opts.compact, copy, markers });
        write(result.entries + (result.entries === 1 ? ' entry · ' : ' entries · ') + result.tiles + (result.tiles === 1 ? ' tile' : ' tiles') +
            (result.incomplete ? ' · ' + result.incomplete + ' incomplete' : '') + ' → ' + output);
        return;
    }
    const temp = fs.mkdtempSync(path.join(os.tmpdir(), 'trace-view-'));
    const file = path.join(temp, 'report.html');
    const clean = () => fs.rmSync(temp, { recursive: true, force: true });
    try {
        report(spec, file, input, { copy, lazy: true });
        if (image) {
            // An authored review owns its layout. Keep the saved side-by-side
            // panes, selections and comparison, including the surrounding UI.
            const view = whole ? input.file.entry(copy[0]).view : spec.entries[0];
            return screenshot(file, output, opts, { whole, count: refs.length, compare: view?.compare, change: view?.change })
                .then(() => write(output)).finally(clean);
        }
        return new Promise((resolve, reject) => {
            const server = serve(file, port, write);
            const close = () => server.close();
            process.once('SIGINT', close);
            process.once('SIGTERM', close);
            function release() {
                process.off('SIGINT', close);
                process.off('SIGTERM', close);
            }
            server.once('error', error => { release(); reject(error); });
            server.once('close', () => { release(); resolve(); });
        }).finally(clean);
    } catch (error) { clean(); throw error; }
}

module.exports = { present, serve };
