import { htmlEscape } from './04_core_services.js';
import { layout } from './vendor/tombolo/index.mjs';

/** @import { Targets } from './types/details' */
/** @import { InfoHyperedge, WireInfoHypergraphWidget } from './types/model' */
/** @import { Panel } from './vendor/tombolo/index.mjs' */

/** @type {WeakMap<WireInfoHypergraphWidget, Panel[]>} */
const layouts = new WeakMap();

// Compact uses display strings as keys. Keep trace identities and full text
// separate so truncation, aliases or repeated relation names cannot merge them.

/**
 * @param {WireInfoHypergraphWidget} section
 * @returns {Map<string, string>}
 */
function namesFor(section) {
    /** @type {Map<string, string>} */
    const names = new Map();
    /** @type {Set<string>} */
    const used = new Set();
    for (const [i, node] of section.nodes.entries()) {
        const title = Array.from(node.title.slice(0, 100).replace(/[\p{Cc}\p{Cs}\ufffe\uffff]/gu, ' ').trim());
        const prefix = title.length > 32 ? title.slice(0, 31).join('') + '…' : title.join('') || '#' + (i + 1);
        let name = prefix;
        for (let n = 2; used.has(name); n++) name = prefix + ' · ' + n;
        names.set(node.id, name);
        used.add(name);
    }
    return names;
}

// Both the interactive panel and the CLI's static SVG use these paths,
// bounds and labels. The host supplies interaction or paint attributes.

/**
 * @param {WireInfoHypergraphWidget} section
 * @param {Targets} targets
 */
function compactFigure(section, targets) {
    const names = namesFor(section);
    const text = /** @param {string} id */ (id) => names.get(id) ?? id;
    const nodes = new Map(section.nodes.map(node => [text(node.id), node]));
    const edgeTitle = /** @param {InfoHyperedge} edge */ (edge) => [
        edge.label, edge.left.map(text).join(', ') + ' ↔ ' + edge.right.map(text).join(', '), edge.text
    ].filter(Boolean).join('\n');

    let panels = layouts.get(section);
    if (!panels) {
        const edges = section.edges.map((edge, i) => ({
            id: String(i), left: edge.left.map(text), right: edge.right.map(text)
        }));
        panels = layout({ nodes: [...nodes.keys()], edges }, { matrix: false }).panels;
        layouts.set(section, panels);
    }

    if (!panels.length) {
        // Compact returns a list when no drawing preserves every membership.
        // Keep all items linked, including relations with no incident edge.
        let list = '<ul>';
        for (const node of section.nodes) {
            list += '<li data-graph-node-id="' + htmlEscape(node.id) + '"' +
                targets(node, 'node', node.title) + '>' + htmlEscape(node.title || node.id) + '</li>';
        }
        for (const edge of section.edges) {
            const title = edgeTitle(edge);
            list += '<li data-graph-edge-id="' + htmlEscape(edge.id) + '"' +
                targets(edge, 'edge', title) + '>' + htmlEscape(title) + '</li>';
        }
        return { list: list + '</ul>' };
    }

    // One viewport lets the ordinary Fit/1:1 control also handle split drawings.
    const width = Math.max(...panels.map(({ geometry: g }) => g.bounds[2] - g.bounds[0])) + 20;
    let height = 0;
    let body = '';
    for (const { graph, geometry } of panels) {
        const [l, t, r, b] = geometry.bounds;
        // An input can sit inside many nested joins. Limit the accumulated
        // wash behind its name while keeping each outline distinct.
        const compounds = graph.edges.filter(edge => edge.left.length + edge.right.length > 2).length;
        const tint = Math.min(0.08, 0.42 / Math.max(1, compounds));
        body += '<g style="--compound-tint:' + tint + '" transform="translate(' +
            ((width - r - l) / 2) + ' ' + (height + 10 - t) + ')">';
        height += b - t + 20;
        const order = graph.edges.map((edge, i) => ({ i, index: Number(edge.id), size: edge.left.length + edge.right.length }))
            .sort((a, b) => b.size - a.size);
        for (const { i, index, size } of order) {
            const edge = section.edges[index];
            const path = htmlEscape(geometry.paths[i]);
            const title = edgeTitle(edge);
            body += '<g class="info-graph-model-edge compact-edge' + (size > 2 ? ' compound' : '') +
                '" style="--edge-hue:' + ((195 + index * 137) % 360) + '" data-graph-edge-id="' +
                htmlEscape(edge.id) + '"' + targets(edge, 'edge', title) + '><title>' + htmlEscape(title) +
                '</title><path fill-rule="evenodd" d="' + path + '"/>' +
                // A fixed screen-space hit area keeps thin links clickable
                // when the entire diagram is fitted into a short panel.
                (size === 2 ? '<path class="compact-edge-hit" d="' + path + '"/>' : '') + '</g>';
        }
        for (const [i, name] of graph.nodes.entries()) {
            const node = nodes.get(name);
            if (!node) continue;
            const [x, y] = geometry.positions[i];
            const title = [node.title, node.text].filter(Boolean).join('\n');
            body += '<g class="info-graph-model-node compact-node" data-graph-node-id="' + htmlEscape(node.id) +
                '"' + targets(node, 'node', title) + '><title>' + htmlEscape(title) + '</title><path d="' +
                htmlEscape(geometry.labels[i]) + '"/><text x="' + x + '" y="' + (y + 4.3) +
                '" xml:space="preserve" text-anchor="middle" font-size="' + (Array.from(name).length <= 2 ? 15 : 12) + '">' +
                htmlEscape(name) + '</text></g>';
        }
        body += '</g>';
    }
    return { width, height, body };
}

/**
 * @param {WireInfoHypergraphWidget} section
 * @param {Targets} targets
 * @returns {string}
 */
function renderHypergraph(section, targets) {
    const header = '<div class="info-graph-model info-hypergraph" data-graph-layout="compact">';
    const figure = compactFigure(section, targets);
    if (figure.list !== undefined) return header + figure.list + '</div>';
    const { width, height, body } = figure;
    return header + '<svg class="info-graph-model-svg" role="group" aria-label="' +
        htmlEscape(section.title || 'Hypergraph') + '" width="' + width + '" height="' + height +
        '" viewBox="0 0 ' + width + ' ' + height + '">' + body + '</svg></div>';
}

export { compactFigure, renderHypergraph };
