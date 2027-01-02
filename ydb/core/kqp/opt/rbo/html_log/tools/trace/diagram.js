'use strict';

const fs = require('node:fs');
const path = require('node:path');
const { compactFigure, payload } = require('./reader');

function* hypergraphs(items) {
    for (const item of items) {
        if (item.type === 'hypergraph') yield item;
        if (item.type === 'switcher') for (const option of item.options) yield* hypergraphs(option.widgets);
    }
}

// Keep the viewer's geometry and ink, including its selected edge. Provide
// plain SVG paint attributes for readers without CSS color-mix support.
function svg(section, { edge, graphNode }, size) {
    const palette = ['#007979', '#9d4c38', '#68519c', '#146da3', '#887100', '#047c50', '#96496f'];
    const colors = new Map(section.edges.map((e, i) => [e, palette[i % palette.length]]));
    let description = '';
    const figure = compactFigure(section, (item, role, name) => {
        const active = item.id === (role === 'edge' ? edge : graphNode);
        if (active) description = name;
        if (role === 'node') return active ? ' data-selected="true"' : '';
        const group = item.left.length + item.right.length > 2;
        return ' color="' + colors.get(item) + '" fill="currentColor"' +
            (edge && !active ? ' opacity=".38"' : '') +
            (group || active ? ' stroke="currentColor" stroke-width="' + (active ? 2.5 : 1.5) + '"' : '') +
            (group ? ' fill-opacity="' + (active ? '.15' : '.07') + '"' : '');
    });
    if (figure.list !== undefined) throw Error('This hypergraph needs the interactive list. Use show to export HTML.');
    const { width, height, body } = figure;
    const w = size?.width ?? Math.ceil(width * 1.5), h = size?.height ?? Math.ceil(height * 1.5);
    const { viewer, sansRange } = require('./viewer-assets');
    const title = [section.title || 'Hypergraph', description || edge || graphNode].filter(Boolean).join(' · ')
        .replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;');
    // XML 1.0 disallows some control characters that can occur in a capture.
    return (`<svg xmlns="http://www.w3.org/2000/svg" width="${w}" height="${h}" viewBox="0 0 ${width} ${height}" role="img">
<title>${title}</title>
<style>
/* Geist Sans v1.7.1, Copyright (c) 2023 Vercel, in collaboration with basement.studio.
   SIL Open Font License 1.1, https://github.com/vercel/geist-font/blob/v1.7.1/OFL.txt */
@font-face{font-family:"Geist Sans";font-weight:100 900;src:url(data:font/woff2;base64,${viewer.slice(...sansRange)}) format("woff2")}
.compact-edge{color:color-mix(in oklab,oklch(58% .145 var(--edge-hue)) 78%,#1f1c18);stroke-linejoin:round}
.compact-edge-hit{display:none}
.compact-node path{fill:#e9e2d8;stroke:#2a251f;stroke-opacity:.66;stroke-width:1.15}
.compact-node[data-selected] path{fill:#cde2db;stroke:#00695c;stroke-opacity:1;stroke-width:2}
.compact-node text{fill:#1f1c18;font-family:"Geist Sans",Arial,sans-serif;font-weight:500}
</style>
<rect width="${width}" height="${height}" fill="#fefefd"/>${body}</svg>\n`)
        .replace(/[\p{Cs}\u0000-\u0008\u000b\u000c\u000e-\u001f\ufffe\uffff]/gu, '\ufffd');
}

function exportDiagram(input, refs, opts, size) {
    if (refs.length !== 1 || opts.mode || opts.node || opts.fit || opts.change !== undefined || opts.separate) {
        throw Error('SVG export needs one hypergraph tile, optionally --tab TITLE and --edge ID or --graph-node ID');
    }
    const tiles = input.select(refs[0]);
    if (tiles.length !== 1) throw Error('Select one tile for SVG');
    const tabs = payload(tiles[0], opts.names ?? 'ids').info;
    const candidates = [];
    for (const tab of tabs) {
        if (opts.tab !== undefined && tab.title.toLowerCase() !== opts.tab.toLowerCase()) continue;
        for (const item of hypergraphs(tab.sections)) {
            if (opts.edge && !item.edges.some(e => e.id === opts.edge)) continue;
            if (opts.graphNode && !item.nodes.some(n => n.id === opts.graphNode)) continue;
            candidates.push(item);
        }
    }
    if (candidates.length !== 1) {
        throw Error(candidates.length ? 'Select one hypergraph with --tab, --edge or --graph-node' :
            'No matching hypergraph. Use info to inspect tabs or export other diagrams as PNG.');
    }
    const content = svg(candidates[0], opts, size);
    const temp = fs.mkdtempSync(path.join(path.dirname(opts.output), '.trace-svg-'));
    try {
        const pending = path.join(temp, 'diagram.svg');
        fs.writeFileSync(pending, content, { flag: 'wx' });
        fs.renameSync(pending, opts.output);
    } finally { fs.rmSync(temp, { recursive: true, force: true }); }
}

module.exports = { exportDiagram };
