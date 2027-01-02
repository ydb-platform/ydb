import { planGraphIndex, resolvePlanChild } from './01_plan_graph.js';

/** @import { DashWindow, GraphBackEdgeLayout, GraphEdge, GraphEdgeLayout, GraphNode } from './types/graph' */
/** @import { GraphNodeLayout, GraphPoint, GraphRoute, PlanGraph, PlanGraphLayout } from './types/graph' */
/** @import { PlanNode, PlanNodeId } from './types/model' */

/* Geometry only. Never unfold references; input slots, including parallel ones,
 * are edges in their own right. Dagre places the sized cards of a PlanGraph;
 * plan input order stays semantic through each card's ordered output ports. */
/* Sized cards and ordered inputs, before any placement. */

const EDGE_STUB = 10;
const EDGE_RADIUS = 8;

// Thousands of inputs can leave the same card and run almost on top of
// one another all the way to the viewport boundary. Keep the nearest real
// link in each four-pixel band there. Only straight, offscreen branches
// qualify. A multi-rank route may return to the viewport in another lane.

/**
 * @param {GraphRoute} edge
 * @param {GraphNodeLayout[]} nodes
 * @param {ReadonlySet<number>} mounted
 * @param {GraphEdgeLayout['bounds']} view
 * @param {number} scale
 * @returns {string | null}
 */
function fanBoundary(edge, nodes, mounted,
    view, scale) {
    if (!('input' in edge) || edge.backward || edge.points.length !== 2) return null;
    const forward = !mounted.has(edge.to) && nodes[edge.from].outgoing.length > 64;
    if (!forward && (mounted.has(edge.from) || nodes[edge.to].incoming.length <= 64)) return null;
    const a = edge.points[forward ? 0 : 1], b = edge.points[forward ? 1 : 0];
    if ((b.x >= view.left && b.x <= view.right) || a.x === b.x) return null;
    const left = b.x < view.left;
    const t = ((left ? view.left : view.right) - a.x) / (b.x - a.x);
    const stub = forward ? EDGE_STUB : -EDGE_STUB;
    const y = a.y + stub + t * (b.y - a.y - 2 * stub);
    return (forward ? 'f' + edge.from : 't' + edge.to) + (left ? 'l' : 'r') + Math.floor(y * scale / 4);
}

// Spend the SVG budget on the active connection and visible pairs first.
// Never draw an edge to an unmounted card inside an overcrowded viewport.

/**
 * @param {GraphRoute[]} edges
 * @param {GraphNodeLayout[]} nodes
 * @param {GraphEdgeLayout['bounds']} view
 * @param {number} scale
 * @param {{ mounted: ReadonlySet<number>; omitted: ReadonlySet<number>; active: GraphRoute | null; pinned: GraphRoute | null; decorations: ReadonlyMap<number, string>; limit: number }} options
 */
function graphEdgeWindow(edges, nodes, view, scale,
    { mounted, omitted, active, pinned, decorations, limit }) {
    /** @type {Set<number>} */
    const visible = new Set();
    const pairs = /** @type {number[]} */ ([]), changed = /** @type {number[]} */ ([]), outside = /** @type {number[]} */ ([]);
    /** @type {Map<string, number>} */
    const bands = new Map();
    edges.forEach((edge, i) => {
        const { bounds } = edge;
        if (bounds.right < view.left || bounds.left > view.right || bounds.bottom < view.top || bounds.top > view.bottom) return;
        if (omitted.size && (omitted.has(edge.from) || omitted.has(edge.to))) return;
        const priority = edge === active || edge === pinned;
        if (priority) visible.add(i);
        if (mounted.has(edge.from) && mounted.has(edge.to)) {
            if (!priority) pairs.push(i);
            return;
        }
        // A removed input can be the only indication of a distant edit.
        // Keep its individual path and dash pattern throughout a pan.
        if (decorations.has(i)) {
            if (!priority) changed.push(i);
            return;
        }
        const key = fanBoundary(edge, nodes, mounted, view, scale);
        if (key === null) {
            if (!priority) outside.push(i);
            return;
        }
        const earlier = bands.get(key);
        if (earlier === undefined) { bands.set(key, i); return; }
        if (visible.has(earlier)) return;
        const previous = edges[earlier].bounds;
        if (priority || bounds.right - bounds.left < previous.right - previous.left) bands.set(key, i);
    });
    for (const group of [pairs, changed, outside, bands.values()]) {
        for (const i of group) {
            if (visible.has(i)) continue;
            if (visible.size >= limit) return { visible, limited: true };
            visible.add(i);
        }
    }
    return { visible, limited: false };
}

// SVG rasterizers can expand every dash before clipping, even on a line
// hundreds of screens long. Intersect the straight part with a padded
// viewport and move the pen across the hidden portions. Leave the rounded
// bends and both ports intact, including routes that leave and re-enter.

/**
 * @param {GraphPoint} a
 * @param {GraphPoint} b
 * @param {DashWindow} [clip]
 * @returns {string}
 */
function edgeLine(a, b, clip) {
    const end = b.x + ' ' + b.y;
    if (!clip) return 'L' + end;
    const dx = b.x - a.x, dy = b.y - a.y;
    if (Math.abs(dx) + Math.abs(dy) < 128) return 'L' + end;
    const left = dx < 0 ? clip.right : clip.left, right = dx < 0 ? clip.left : clip.right;
    const top = dy < 0 ? clip.bottom : clip.top, bottom = dy < 0 ? clip.top : clip.bottom;
    if ((dx === 0 && (a.x < left || a.x > right)) ||
        (dy === 0 && (a.y < top || a.y > bottom))) return 'M' + end;
    const enter = Math.max(0, dx ? (left - a.x) / dx : 0, dy ? (top - a.y) / dy : 0);
    const exit = Math.min(1, dx ? (right - a.x) / dx : 1, dy ? (bottom - a.y) / dy : 1);
    if (enter >= exit) return 'M' + end;
    const at = /** @param {number} t */ (t) => (a.x + t * dx) + ' ' + (a.y + t * dy);
    // Keep the dashes anchored to the route as the window moves.
    const periods = Math.hypot(dx, dy) / clip.period;
    const start = enter > 0 ? 'M' + at(Math.floor(enter * periods) / periods) : '';
    return start + (exit < 1 ? 'L' + at(exit) + 'M' + end : 'L' + end);
}

/* Straight segments with vertical stubs at both ports and rounded joints.
 * Distinct slopes keep crossings legible; curves through a shared gap
 * midline would run tangent to each other. */

/**
 * @param {readonly GraphPoint[]} points
 * @param {DashWindow} [clip]
 * @returns {string}
 */
function edgePathData(points, stubs = true, clip) {
    const first = points[0];
    const last = points[points.length - 1];
    const route = stubs ? [first, { x: first.x, y: first.y + EDGE_STUB }, ...points.slice(1, -1),
        { x: last.x, y: last.y - EDGE_STUB }, last] : points;
    let d = 'M' + first.x + ' ' + first.y;
    let pen = first;
    for (let i = 1; i < route.length - 1; i++) {
        const a = route[i - 1], b = route[i], c = route[i + 1];
        const ab = Math.hypot(b.x - a.x, b.y - a.y), bc = Math.hypot(c.x - b.x, c.y - b.y);
        const r = Math.min(EDGE_RADIUS, ab / 2, bc / 2);
        if (r < 0.5) { d += edgeLine(pen, b, clip); pen = b; continue; }
        d += edgeLine(pen, { x: b.x + (a.x - b.x) * r / ab, y: b.y + (a.y - b.y) * r / ab }, clip);
        pen = { x: b.x + (c.x - b.x) * r / bc, y: b.y + (c.y - b.y) * r / bc };
        d += 'Q' + b.x + ' ' + b.y + ' ' + pen.x + ' ' + pen.y;
    }
    return d + edgeLine(pen, last, clip);
}

/** @param {Pick<GraphEdgeLayout, 'points' | 'bounds'>} edge */
function finishBounds(edge) {
    const bounds = { left: Infinity, top: Infinity, right: -Infinity, bottom: -Infinity };
    for (const point of edge.points) {
        bounds.left = Math.min(bounds.left, point.x); bounds.right = Math.max(bounds.right, point.x);
        bounds.top = Math.min(bounds.top, point.y); bounds.bottom = Math.max(bounds.bottom, point.y);
    }
    edge.bounds = bounds;
}

// At overview zoom every card shows just its heading. Collapse the hidden
// rows within each Dagre rank and scale horizontal distances uniformly.
// Both sides of a comparison use the union's ranks, even where an entire
// rank only exists on one side.

/**
 * @param {PlanGraphLayout} layout
 * @param {PlanGraphLayout} basis
 * @param {number} height
 * @returns {PlanGraphLayout}
 */
function compactPlanRows(layout, basis, height) {
    /** @type {{ y: number; half: number; offset: number }[]} */
    const bands = [];
    for (const node of basis.nodes) {
        const band = bands[node.rank] ??= { y: node.y, half: 0, offset: 0 };
        band.half = Math.max(band.half, node.height / 2);
    }
    let removed = 0;
    for (const band of bands) {
        const trim = band.half - height / 2;
        band.offset = removed + trim;
        removed += trim * 2;
    }
    // Only shrink the horizontal grid where headings really are shorter
    // than detailed cards. Use one scale for the entire (possibly shared)
    // Dagre layout. Lanes then stay between the same two cards at any zoom.
    let spare = 0, span = 0;
    for (const card of basis.nodes) {
        span += card.width;
        spare += Math.max(0, card.width - (card.captionWidth ?? card.width));
    }
    const scale = span ? Math.max(0.82, 1 - spare / span) : 1;
    if (!removed && scale === 1) return layout;
    const compactX = /** @param {number} x */ (x) => 24 + (x - 24) * scale;
    // Inside a tall rank all original ports on a given side now share
    // the same height. Points in a gap translate with its adjacent ranks.

    /**
     * @param {number} y
     * @returns {number}
     */
    function compactY(y) {
        let lo = 0, hi = bands.length;
        while (lo < hi) {
            const mid = (lo + hi) >>> 1;
            if (bands[mid].y + bands[mid].half < y) lo = mid + 1;
            else hi = mid;
        }
        if (lo === bands.length) return y - removed;
        const { y: center, half, offset } = bands[lo];
        const distance = y - center;
        if (distance < -half) return y - offset + half - height / 2;
        return center - offset + Math.max(-height / 2, Math.min(height / 2, distance));
    }
    const nodes = layout.nodes.map(node => ({
        ...node, x: compactX(node.x), y: node.y - bands[node.rank].offset, height,
        width: Math.min(node.captionWidth ?? node.width, node.width * scale)
    }));
    const edges = layout.edges.map(edge => {
        const points = edge.points.map(({ x, y }) => ({ x: compactX(x), y: compactY(y) }));
        // Keep parallel ports distinct and inside a card that shrank more
        // than the grid. Include its straight clearance through a tall band.

        /**
         * @param {number} i
         * @param {number} end
         * @param {number} step
         */
        function port(i, end, step) {
            const old = layout.nodes[i], card = nodes[i];
            const x = card.x + (edge.points[end].x - old.x) * card.width / old.width;
            points[end].x = x;
            if (points.length > 2 && edge.points[end + step].x === edge.points[end].x &&
                Math.abs(points[end + step].y - points[end].y) <= EDGE_STUB) points[end + step].x = x;
        }
        port(edge.from, 0, 1);
        port(edge.to, points.length - 1, -1);
        const result = { ...edge, points };
        finishBounds(result);
        return result;
    });
    return { ...layout, nodes, edges, height: layout.height - removed, width: 48 + (layout.width - 48) * scale };

}

const BACK_EDGE_LANE = 28;
const BACK_EDGE_PORT = 24;

/* Removed inputs that would close a cycle leave the consumer's top and enter
 * the input's bottom. Ports stay inside each card; horizontal segments stay
 * inside complete rank gaps, including when cards have different heights.
 * Long returns use lanes outside the layout. All geometry remains available
 * to the ordinary edge culler, regardless of how many removals there are. */

/**
 * @param {PlanGraphLayout} layout
 * @param {ReadonlyArray<{ readonly from: PlanNodeId; readonly to: PlanNodeId; readonly label?: string }>} edges
 * @returns {GraphBackEdgeLayout[]}
 */
function layoutPlanBackEdges(layout, edges) {
    /** @type {GraphBackEdgeLayout[]} */
    const result = edges.flatMap(edge => {
        const from = layout.byId.get(edge.from), to = layout.byId.get(edge.to);
        return from === undefined || to === undefined ? [] : [{
            from, to, ...(edge.label === undefined ? {} : { label: edge.label }),
            points: [], bounds: { left: 0, top: 0, right: 0, bottom: 0 }
        }];
    });
    if (!result.length) return result;
    /** @type {Map<number, { top: number; bottom: number }>} */
    const rows = new Map();
    for (const node of layout.nodes) {
        const top = node.y - node.height / 2;
        const bottom = node.y + node.height / 2;
        const row = rows.get(node.rank);
        rows.set(node.rank, { top: Math.min(row?.top ?? top, top), bottom: Math.max(row?.bottom ?? bottom, bottom) });
    }
    const ranks = [...rows].sort((a, b) => a[0] - b[0]);
    const rankOf = new Map(ranks.map(([rank], i) => [rank, i]));
    const outgoing = /** @type {Map<number, number>} */ (new Map()), incoming = /** @type {Map<number, number>} */ (new Map());
    for (const edge of result) {
        outgoing.set(edge.from, (outgoing.get(edge.from) ?? 0) + 1);
        incoming.set(edge.to, (incoming.get(edge.to) ?? 0) + 1);
    }
    const usedOut = /** @type {Map<number, number>} */ (new Map()), usedIn = /** @type {Map<number, number>} */ (new Map());
    const port = /** @param {GraphNodeLayout} node @param {number} i @param {number} count @returns {number} */ (node, i, count) =>
        node.x + node.width / 2 - BACK_EDGE_PORT - i * Math.min(6, (node.width - 2 * BACK_EDGE_PORT) / Math.max(1, count - 1));
    result.forEach((edge, lane) => {
        const from = layout.nodes[edge.from], to = layout.nodes[edge.to];
        const fromTop = from.y - from.height / 2, toBottom = to.y + to.height / 2;
        const fromRank = /** @type {number} */ (rankOf.get(from.rank));
        const toRank = /** @type {number} */ (rankOf.get(to.rank));
        if (fromRank <= toRank) throw new Error('A plan back edge must point to an earlier rank');
        const gapPosition = /** @param {number} lower @param {number} upper @returns {number} */ (lower, upper) =>
            (lower + upper) / 2 - lane * Math.min(6, Math.max(0, (upper - lower) / 2 - 4) / Math.max(1, result.length - 1));
        const above = gapPosition(ranks[fromRank - 1][1].bottom, ranks[fromRank][1].top);
        const below = gapPosition(ranks[toRank][1].bottom, ranks[toRank + 1][1].top);
        const out = usedOut.get(edge.from) ?? 0, into = usedIn.get(edge.to) ?? 0;
        usedOut.set(edge.from, out + 1); usedIn.set(edge.to, into + 1);
        const start = { x: port(from, out, /** @type {number} */ (outgoing.get(edge.from))), y: fromTop };
        const end = { x: port(to, into, /** @type {number} */ (incoming.get(edge.to))), y: toBottom };
        if (fromRank === toRank + 1) {
            edge.points = [start, { x: start.x, y: above }, { x: end.x, y: above }, end];
        } else {
            const x = layout.width + BACK_EDGE_LANE * (lane + 1);
            edge.points = [start, { x: start.x, y: above }, { x, y: above }, { x, y: below }, { x: end.x, y: below }, end];
        }
        finishBounds(edge);
    });
    return result;
}

/**
 * @param {PlanNode} root
 * @param {(node: PlanNode) => { width: number; height: number; captionWidth?: number }} size
 * @returns {PlanGraph}
 */
function buildPlanGraph(root, size) {
    const index = planGraphIndex(root);
    /** @type {GraphNode[]} */
    const nodes = [];
    /** @type {Map<PlanNodeId, number>} */
    const byId = new Map();
    // Definitions are indexed in depth-first input order: the tree's order.
    for (const node of index.nodes.values()) {
        byId.set(node.id, nodes.length);
        nodes.push({ node, ...size(node), incoming: [], outgoing: [] });
    }
    /** @type {GraphEdge[]} */
    const edges = [];
    nodes.forEach((from, i) => from.node.c.forEach((child, input) => {
        const to = byId.get(resolvePlanChild(index, child).id);
        if (to === undefined) throw new Error('Missing validated plan node');
        from.outgoing.push(edges.length);
        nodes[to].incoming.push(edges.length);
        edges.push({ from: i, to, input });
    }));
    return { nodes, byId, edges };
}

export { buildPlanGraph, edgePathData, finishBounds, layoutPlanBackEdges, compactPlanRows, graphEdgeWindow };
