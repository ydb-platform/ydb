import { renderHypergraph } from './10_info_hypergraph.js';
import { htmlEscape } from './04_core_services.js';
import { graphArrowDefs } from './06_icons.js';

/** @import { DagreEdgeLayout, DagreNodeLayout, DagrePoint, DagrePort, DiagramCaption } from './types/details' */
/** @import { InfoGraphHelpers, InfoGraphRenderContext } from './types/details' */
/** @import { InfoGraphEdge, InfoGraphNode, InfoGraphSection, InfoGraphTarget } from './types/model' */
/** @import { InfoGraphTargetOwner, WireInfoHypergraphWidget } from './types/model' */

const InfoGraphModel = (function() {
    const MARGIN = 9;

    /**
     * @param {InfoGraphTargetOwner} item
     * @returns {InfoGraphTarget[]}
     */
    function itemTargets(item) {
        return item.targets ?? [];
    }

    /**
     * @param {InfoGraphTargetOwner} item
     * @param {'node' | 'edge'} role
     * @returns {InfoGraphTarget | null}
     */
    function itemPrimary(item, role) {
        if (item.primaryTarget) return item.primaryTarget;
        const targets = itemTargets(item);
        return role === 'node' && targets.length === 1 && targets[0].type === 'node'
            ? targets[0]
            : null;
    }

    /**
     * @param {InfoGraphTargetOwner} item
     * @param {'node' | 'edge'} role
     * @param {string} accessibleName
     * @param {InfoGraphRenderContext} context
     * @param {InfoGraphHelpers} helpers
     * @returns {string}
     */
    function targetAttrs(item, role, accessibleName, context, helpers) {
        const targets = itemTargets(item);
        const primary = itemPrimary(item, role);
        if (!targets.length && !primary) return '';
        let attrs = helpers.infoTargetDataAttrs(targets, primary, {
            idScope: context.idScope
        }) + ' data-info-target-hover-mode="' +
            (role === 'node' ? 'preview' : 'highlight') + '"';
        const interactive = (role === 'node' && primary !== null) ||
            (role === 'edge' && item.primaryTarget !== undefined);
        if (interactive) {
            attrs = helpers.traceActionAttr(
                'activate-info-target', context.si, context.gi, context.ri
            ) + attrs + ' role="button" aria-pressed="false" tabindex="0" aria-label="' + htmlEscape(accessibleName) + '"';
        } else {
            attrs = ' data-si="' + context.si + '" data-gi="' + context.gi +
                '" data-ri="' + context.ri + '"' + attrs;
        }
        return attrs;
    }

    // Keep short captions and identifiers on one line. A pair of long keys
    // can use two lines if both fit intact. Reserve the space in Dagre too.

    /**
     * @param {string} label
     * @param {'node' | 'edge'} role
     * @returns {DiagramCaption}
     */
    function captionSize(label, role) {
        const node = role === 'node';
        if (!node && !label) return { width: 0, height: 0, split: 0 };
        // At 11px some engines round each mono advance to 7px.
        const measure = /** @param {number} length */ (length) => node ? Math.ceil(length * 7.5) + 20 : length * 7 + 10;
        const max = node ? 220 : 160;
        const width = Math.max(node ? 34 : 28, measure(label.length));
        if (width > max && label.length < 100) {
            let split = 0;
            let longest = label.length;
            for (const match of label.matchAll(/, | (?=[=→] )/g)) {
                const end = match.index + 1;
                const length = Math.max(end, label.length - end);
                if (length < longest) {
                    longest = length;
                    split = end;
                }
            }
            if (split && measure(longest) <= (node ? 300 : 336)) {
                return { width: measure(longest), height: node ? 44 : 36, split };
            }
        }
        return { width: Math.min(max, width), height: node ? 28 : 18, split: 0 };
    }

    /**
     * @param {string} label
     * @param {number} split
     * @returns {string}
     */
    function caption(label, split) {
        if (!split) return htmlEscape(label);
        return htmlEscape(label.slice(0, split)) + '<br>' + htmlEscape(label.slice(split));
    }

    // Dagre places each bend on the centerline of a rank. The rank may
    // contain wide captions or nodes. Only turn in the gaps *between*
    // ranks, otherwise a diagonal can cut across the next caption.

    /**
     * @param {ReadonlyMap<string, DagreNodeLayout>} nodes
     * @param {DagreEdgeLayout[]} edges
     * @param {boolean} horizontal
     */
    function routeConnections(
        nodes, edges, horizontal
    ) {
        const axis = horizontal ? 'x' : 'y';
        const cross = horizontal ? 'y' : 'x';
        const size = horizontal ? 'width' : 'height';
        /** @type {Map<number, number>} */
        const half = new Map();
        for (const box of [...nodes.values(), ...edges]) {
            if (box[size]) half.set(box[axis], Math.max(half.get(box[axis]) ?? 0, box[size] / 2));
        }
        const offset = /** @param {DagrePoint} p @param {number} step */ (p, step) => ({ x: p.x, y: p.y, [axis]: p[axis] + step });

        /** @type {Map<DagreNodeLayout, DagrePort[]>} */
        const before = new Map();
        /** @type {Map<DagreNodeLayout, DagrePort[]>} */
        const after = new Map();

        /**
         * @param {DagreNodeLayout} node
         * @param {DagrePoint} next
         * @param {number} direction
         * @returns {DagrePoint[]}
         */
        function port(node, next, direction) {
            const extent = half.get(node[axis]) ?? 0;
            const gap = Math.abs(next[axis] - node[axis]) - extent;
            const tip = offset(node, direction * node[size] / 2);
            const bend = offset(node, direction * (extent + Math.min(9, Math.max(0, gap / 2))));
            const side = direction > 0 ? after : before;
            const ports = side.get(node) ?? [];
            ports.push({ tip, bend, lane: next[cross] });
            side.set(node, ports);
            return [tip, bend];
        }
        for (const edge of edges) {
            const from = nodes.get(edge.model.from), to = nodes.get(edge.model.to);
            if (!from || !to || from[axis] === to[axis] || edge.points.length < 3) continue;
            const direction = Math.sign(to[axis] - from[axis]);
            /** @type {DagrePoint[]} */
            const lanes = [];
            for (const p of edge.points.slice(1, -1)) {
                const radius = half.get(p[axis]);
                if (radius) lanes.push(offset(p, -direction * radius), offset(p, direction * radius));
                else lanes.push(p);
            }
            edge.points = [
                ...port(from, lanes[0], direction),
                ...lanes,
                ...port(to, lanes[lanes.length - 1], -direction).reverse()
            ];
        }
        for (const side of [before, after]) {
            for (const [node, ports] of side) {
                ports.sort((a, b) => a.lane - b.lane);
                const span = (horizontal ? node.height : node.width) - 10;
                const step = Math.min(14, span / Math.max(1, ports.length - 1));
                ports.forEach(({ tip, bend }, index) => {
                    tip[cross] = bend[cross] = node[cross] + (index - (ports.length - 1) / 2) * step;
                });
            }
        }
    }

    /**
     * @param {InfoGraphSection} section
     * @returns {{ nodes: Map<string, DagreNodeLayout>; edges: DagreEdgeLayout[]; width: number; height: number }}
     */
    function layoutGraph(section) {
        const graph = new dagre.graphlib.Graph({
            multigraph: true,
            directed: section.directed !== false
        });
        graph.setGraph({
            rankdir: section.layout.rankdir,
            ranksep: section.layout.ranksep ?? 44,
            nodesep: section.layout.nodesep ?? 28,
            marginx: MARGIN,
            marginy: MARGIN
        });
        graph.setDefaultEdgeLabel(function() { return {}; });

        // The vendor uses object keys and separator-delimited edge identities.
        // Producer IDs remain opaque; only local numeric keys cross this boundary.
        const nodeKeys = new Map(section.nodes.map((node, index) => [node.id, String(index)]));
        const nodeKey = /** @param {InfoGraphNode['id']} id @returns {string} */ (id) => {
            const key = nodeKeys.get(id);
            if (key === undefined) throw new Error('Missing validated metadata graph node');
            return key;
        };
        const horizontal = section.layout.rankdir === 'LR' || section.layout.rankdir === 'RL';
        /** @type {Map<string, number>} */
        const arrivals = new Map();
        if (section.directed !== false) {
            for (const edge of section.edges) arrivals.set(edge.to, (arrivals.get(edge.to) ?? 0) + 1);
        }
        for (const node of section.nodes) {
            const box = captionSize(node.label, 'node');
            // Allow 9px per incoming arrow. Bound the growth for large fan-in.
            const room = 10 + 9 * Math.min(7, (arrivals.get(node.id) ?? 0) - 1);
            if (horizontal) box.height = Math.max(room, box.height);
            else box.width = Math.max(room, box.width);
            graph.setNode(nodeKey(node.id), { model: node, ...box });
        }
        for (const [index, edge] of section.edges.entries()) {
            graph.setEdge(nodeKey(edge.from), nodeKey(edge.to), {
                model: edge,
                // Center the caption on its edge. An offset caption can be
                // mistaken for the next edge and costs a row of panel height.
                labelpos: 'c',
                ...captionSize(edge.label ?? '', 'edge')
            }, String(index));
        }

        dagre.layout(graph);

        /** @type {Map<string, DagreNodeLayout>} */
        const nodes = new Map();
        for (const id of graph.nodes()) {
            const node = graph.node(id);
            nodes.set(node.model.id, node);
        }

        /** @type {DagreEdgeLayout[]} */
        const edges = [];
        for (const descriptor of graph.edges()) {
            const edge = graph.edge(descriptor);
            edges.push(edge);
        }
        routeConnections(nodes, edges, horizontal);
        const dimensions = graph.graph();
        return {
            nodes,
            edges,
            width: Math.max(1, Math.ceil(dimensions.width)),
            height: Math.max(1, Math.ceil(dimensions.height))
        };
    }

    /**
     * @param {DagrePoint[]} points
     * @returns {string}
     */
    function edgePath(points) {
        let path = 'M ' + points[0].x + ' ' + points[0].y;
        for (let index = 1; index < points.length; index++) {
            path += ' L ' + points[index].x + ' ' + points[index].y;
        }
        return path;
    }

    /**
     * @param {string} path
     * @returns {string}
     */
    function pathHash(path) {
        let hash = 2166136261;
        for (let index = 0; index < path.length; index++) {
            hash = Math.imul(hash ^ path.charCodeAt(index), 16777619);
        }
        return (hash >>> 0).toString(36);
    }

    /**
     * @param {string} nodeId
     * @param {DagreNodeLayout} node
     * @param {InfoGraphSection} section
     * @param {InfoGraphRenderContext} context
     * @param {InfoGraphHelpers} helpers
     * @returns {string}
     */
    function renderNode(nodeId, node, section, context, helpers) {
        const model = node.model;
        const mono = section.monospace?.node;
        let html = '<g class="info-graph-model-node' +
            (mono ? ' info-graph-model-node-mono' : '') + '"' +
            ' transform="translate(' + (node.x - node.width / 2) + ' ' +
                (node.y - node.height / 2) + ')"' +
            targetAttrs(model, 'node', model.label || nodeId, context, helpers) +
            ' data-graph-node-id="' + htmlEscape(nodeId) + '">';
        const title = [model.label, model.text].filter(Boolean).join('\n');
        if (model.text) html += '<title>' + htmlEscape(title) + '</title>';
        return html + '<rect width="' + node.width + '" height="' + node.height +
            '" rx="5"></rect><foreignObject class="info-graph-model-node-label-frame"' +
            ' x="8" y="0" width="' + (node.width - 16) + '" height="' + node.height +
            '"><div xmlns="http://www.w3.org/1999/xhtml"' +
            ' class="info-graph-model-node-label" title="' +
            htmlEscape(title) + '">' + caption(model.label, node.split) +
            '</div></foreignObject></g>';
    }

    // A directed link can name the two concrete operators at a boundary.
    // Determine direction from the graph nodes, not from target order or
    // the primary target (which only controls where navigation lands).

    /**
     * @param {InfoGraphEdge} edge
     * @param {ReadonlyMap<string, DagreNodeLayout>} nodes
     * @returns {string}
     */
    function connectionAttrs(edge, nodes) {
        const targets = itemTargets(edge);
        if (targets.length !== 2 || targets.some(t => t.type !== 'node')) return '';
        const owns = /** @param {string} id @param {InfoGraphTarget} target @returns {boolean} */ (id, target) => {
            const node = nodes.get(id)?.model;
            const same = /** @param {InfoGraphTarget} t */ (t) => t.type === 'node' && t.nodeId === target.nodeId;
            return !!node && (!!node.primaryTarget && same(node.primaryTarget) || itemTargets(node).some(same));
        };
        const [a, b] = targets;
        const forward = owns(edge.from, a) && owns(edge.to, b);
        const reverse = owns(edge.from, b) && owns(edge.to, a);
        if (forward === reverse) return '';
        return ' data-info-producer="' + htmlEscape((forward ? a : b).nodeId) + '"';
    }

    /**
     * @param {DagreEdgeLayout} edge
     * @param {ReadonlyMap<string, DagreNodeLayout>} nodes
     * @param {InfoGraphSection} section
     * @param {InfoGraphRenderContext} context
     * @param {InfoGraphHelpers} helpers
     * @param {string} markerId
     * @returns {string}
     */
    function renderEdge(edge, nodes, section, context, helpers, markerId) {
        const model = edge.model;
        const from = nodes.get(model.from)?.model.label || model.from;
        const to = nodes.get(model.to)?.model.label || model.to;
        const endpoints = from + (section.directed === false ? ' and ' : ' to ') + to;
        const name = model.label ? model.label + ', ' + endpoints : endpoints;
        const path = edgePath(edge.points);
        const mono = section.monospace?.edge;
        let html = '<g class="info-graph-model-edge' +
            (mono ? ' info-graph-model-edge-mono' : '') + '"' +
            targetAttrs(model, 'edge', [name, model.text].filter(Boolean).join(', '), context, helpers) +
            (markerId ? connectionAttrs(model, nodes) : '') +
            ' data-graph-edge-id="' + htmlEscape(model.id) + '">';
        const title = [model.label, model.text].filter(Boolean).join('\n');
        if (model.text) html += '<title>' + htmlEscape(title) + '</title>';
        html += '<path class="info-graph-model-edge-hit" d="' + htmlEscape(path) + '"></path>' +
            '<path class="info-graph-model-edge-line"' +
            (markerId ? ' marker-end="url(#' + htmlEscape(markerId) + ')"' : '') +
            ' d="' + htmlEscape(path) + '"></path>';
        if (model.label) {
            html += '<foreignObject class="info-graph-model-edge-label-frame" x="' +
                (edge.x - edge.width / 2) + '" y="' + (edge.y - edge.height / 2) +
                '" width="' + edge.width + '" height="' + edge.height +
                '"><div xmlns="http://www.w3.org/1999/xhtml"' +
                ' class="info-graph-model-edge-label" title="' +
                htmlEscape(title) + '">' + caption(model.label, edge.split) +
                '</div></foreignObject>';
        }
        return html + '</g>';
    }

    /**
     * @param {InfoGraphSection | WireInfoHypergraphWidget} section
     * @param {InfoGraphRenderContext} context
     * @param {InfoGraphHelpers} helpers
     * @returns {string}
     */
    function render(section, context, helpers) {
        if (section.type === 'hypergraph') {
            return renderHypergraph(section, (item, role, name) => targetAttrs(item, role, name, context, helpers));
        }
        const layout = layoutGraph(section);
        const directed = section.directed !== false;
        const markerId = directed
            ? 'info-graph-model-arrow-' + (context.idScope ? context.idScope + '-' : '') +
                [context.si, context.gi, context.ri, context.sectionIndex, context.domIndex,
                    pathHash(context.path)].join('-')
            : '';
        // An SVG image hides its descendants from assistive technology.
        // Expose the group so linked nodes and connections remain operable.
        const title = section.title || (directed ? 'Directed graph' : 'Graph');
        let html = '<div class="info-graph-model" data-graph-layout="dagre" ' +
            (section.comparisonKey ? 'data-comparison-key="' + htmlEscape(section.comparisonKey) +
                '" data-si="' + context.si + '" data-gi="' + context.gi + '" data-ri="' + context.ri + '" ' : '') +
            'data-graph-directed="' + directed + '"><svg class="info-graph-model-svg" role="group" ' +
            'aria-label="' + htmlEscape(title) + '" ' +
            (markerId ? 'style="--ink-arrow:url(#' + htmlEscape(markerId) + '-ink)" ' : '') +
            'width="' + layout.width + '" height="' + layout.height + '" viewBox="0 0 ' +
            layout.width + ' ' + layout.height + '">';
        if (markerId) html += graphArrowDefs(markerId);
        for (const edge of layout.edges) {
            html += renderEdge(edge, layout.nodes, section, context, helpers, markerId);
        }
        for (const [id, node] of layout.nodes) {
            html += renderNode(id, node, section, context, helpers);
        }
        return html + '</svg></div>';
    }

    return { render };
})();

export { InfoGraphModel };
