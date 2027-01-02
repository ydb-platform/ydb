import { planEdgeDecorationKey, planInputLabel } from './01_plan_graph.js';
import { finishBounds } from './17_plan_graph_layout.js';

/** @import { AlignedPlanInputSources, AlignedRoute, AlignedRouteTargets, GraphBackEdgeLayout } from './types/graph' */
/** @import { GraphEdgeLayout, GraphNodeLayout, PlanGraph, PlanGraphLayout, StabilityMatch } from './types/graph' */
/** @import { PlanNodeId } from './types/model' */

/* Project a complete source graph onto one shared pair layout. Shared card
 * sizes must already accommodate both sources before that layout is computed;
 * increasing them here would invalidate its non-overlap and routing guarantees.
 * Nodes, edge slots and metadata remain the original source's identities.
 * Backward routes are valid display geometry, never input to another DAG layout.
 */

/**
 * @param {PlanGraph} source
 * @param {PlanGraphLayout} shared
 * @param {ReadonlyMap<PlanNodeId, PlanNodeId>} ids
 * @param {readonly GraphBackEdgeLayout[]} [sharedBackEdges]
 * @param {AlignedPlanInputSources} [inputSources]
 * @returns {PlanGraphLayout}
 */
function projectAlignedPlanLayout(
    source,
    shared,
    ids,
    sharedBackEdges = [],
    inputSources
) {
    if (inputSources && inputSources.backEdges.length !== sharedBackEdges.length) {
        throw new Error('Aligned back-edge provenance does not match its geometry');
    }
    /** @type {Set<number>} */
    const used = new Set();
    const sharedIndexes = source.nodes.map(node => {
        const id = ids.get(node.node.id);
        const index = id === undefined ? undefined : shared.byId.get(id);
        if (index === undefined) throw new Error('Aligned source node is missing from the shared graph');
        if (used.has(index)) throw new Error('Aligned node mapping must be one-to-one');
        used.add(index);
        return index;
    });
    const nodes = source.nodes.map(/** @returns {GraphNodeLayout} */ (node, i) => {
        const common = shared.nodes[sharedIndexes[i]];
        if (common.width < node.width || common.height < node.height) {
            throw new Error('Shared card dimensions must accommodate both source plans');
        }
        return { ...node, x: common.x, y: common.y, rank: common.rank,
            width: common.width, height: common.height, captionWidth: common.captionWidth ?? common.width,
            incoming: node.incoming.slice(), outgoing: node.outgoing.slice() };
    });

    // Nested maps avoid delimiter collisions in arbitrary producer labels.
    // FIFO queues preserve distinct repeated occurrences in linear time.
    /** @type {Map<number, AlignedRouteTargets>} */
    const routes = new Map();

    /**
     * @param {number} from
     * @param {number} to
     * @param {string | null} label
     * @param {AlignedRoute} route
     */
    function add(from, to, label, route) {
        if (label === null) return;
        let targets = routes.get(from);
        if (!targets) routes.set(from, targets = new Map());
        let labels = targets.get(to);
        if (!labels) targets.set(to, labels = new Map());
        let queue = labels.get(label);
        if (!queue) labels.set(label, queue = { routes: [], next: 0 });
        queue.routes.push(route);
    }
    for (const edge of shared.edges) {
        const node = shared.nodes[edge.from].node;
        const label = inputSources
            ? inputSources.edges.get(planEdgeDecorationKey(node.id, edge.input))?.[inputSources.side] ?? null
            : planInputLabel(node, edge.input);
        add(edge.from, edge.to, label, { points: edge.points, backward: edge.backward ?? false });
    }
    sharedBackEdges.forEach((edge, i) => {
        const label = inputSources ? inputSources.backEdges[i][inputSources.side] : edge.label ?? '';
        add(edge.from, edge.to, label, { points: edge.points, backward: true });
    });
    const edges = source.edges.map(/** @returns {GraphEdgeLayout} */ (edge) => {
        const label = planInputLabel(source.nodes[edge.from].node, edge.input);
        const queue = routes.get(sharedIndexes[edge.from])?.get(sharedIndexes[edge.to])?.get(label);
        const route = queue?.routes[queue.next++];
        if (!route) throw new Error('Aligned source input is missing from the shared graph');
        /** @type {GraphEdgeLayout} */
        const result = {
            from: edge.from, to: edge.to, input: edge.input,
            ...(route.backward ? { backward: true } : {}),
            // Preserve the actual union corridor, including its endpoint.
            // Reassigning the port by logical ordinal creates a zigzag and
            // can make an otherwise identical edge move between panes.
            points: route.points.map(point => ({ ...point })),
            bounds: { left: 0, top: 0, right: 0, bottom: 0 }
        };
        finishBounds(result);
        return result;
    });
    // Both projections include the same return corridors, including A-only
    // ones, so Fit and synchronized cameras use identical world extents.
    let width = shared.width;
    for (const edge of sharedBackEdges) width = Math.max(width, edge.bounds.right + 28);
    return { nodes, edges, byId: new Map(source.byId), width, height: shared.height };
}

const MAX_STABILITY_POINTS = 300000;

// Removing then restoring the required gaps turns collision avoidance
// into weighted isotonic regression, preserving left-to-right order.

/**
 * @param {readonly number[]} desired
 * @param {readonly number[]} weights
 * @param {readonly number[]} offsets
 * @returns {number[]}
 */
function stabilityPositions(desired, weights, offsets) {
    /** @type {Array<{ sum: number; weight: number; count: number }>} */
    const blocks = [];
    for (let i = 0; i < desired.length; i++) {
        let block = { sum: (desired[i] - offsets[i]) * weights[i], weight: weights[i], count: 1 };
        while (blocks.length && blocks[blocks.length - 1].sum / blocks[blocks.length - 1].weight > block.sum / block.weight) {
            const previous = /** @type {typeof block} */ (blocks.pop());
            block = { sum: previous.sum + block.sum, weight: previous.weight + block.weight, count: previous.count + block.count };
        }
        blocks.push(block);
    }
    /** @type {number[]} */
    const result = [];
    for (const block of blocks) for (let i = 0; i < block.count; i++) result.push(block.sum / block.weight + offsets[result.length]);
    return result;
}

/* Soft horizontal stabilization against an intrinsic (never already stabilized)
 * reference. It deliberately does not undo Dagre branch permutations: ranks,
 * card sizes and within-rank order take priority over freezing coordinates.
 * Anonymous/reallocated identities are safe only when the caller supplied a
 * verified structural match. Weak overlap and excessive route work retain the
 * exact intrinsic layout instead of imposing a misleading comparison. */

/**
 * @param {PlanGraphLayout} target
 * @param {PlanGraphLayout} reference
 * @param {readonly StabilityMatch[]} matches
 * @returns {PlanGraphLayout}
 */
function stabilizePlanLayout(target, reference, matches) {
    if (target.nodes.length < 3 || reference.nodes.length < 3 || target.nodes.length > 50000 ||
            reference.nodes.length > 50000 || matches.length > 50000 ||
            target.nodes[0].node.op !== reference.nodes[0].node.op) return target;
    /** @type {Map<number, GraphNodeLayout>} */
    const anchors = new Map();
    /** @type {Set<number>} */
    const referenceIds = new Set();
    for (const match of matches) {
        const a = reference.byId.get(match.a), b = target.byId.get(match.b);
        if (a === undefined || b === undefined || reference.nodes[a].node.op !== target.nodes[b].node.op) continue;
        if (anchors.has(b) || referenceIds.has(a)) return target;
        anchors.set(b, reference.nodes[a]); referenceIds.add(a);
    }
    // Display wrappers are often recreated or renamed between snapshots. A
    // compatible root operator and strong descendant correspondence suffice;
    // the root itself must not become an unverified coordinate constraint.
    if (anchors.size < 3 || anchors.size / target.nodes.length < 0.6 || anchors.size / reference.nodes.length < 0.6) return target;
    let inputPoints = 0;
    for (const edge of target.edges) {
        inputPoints += edge.points.length;
        if (inputPoints > MAX_STABILITY_POINTS) return target;
    }
    // Each intermediate rank contains a pair of Dagre waypoints in a
    // reserved lane. Pin those lanes. Only the two ports and their short
    // vertical stubs need to move with their owning cards.
    /** @type {{ row: number[]; height: number; lanes: number[] }[]} */
    const ranks = [];
    target.nodes.forEach(({ rank, height }, i) => {
        const band = ranks[rank] ??= { row: [], height: 0, lanes: [] };
        band.row.push(i);
        band.height = Math.max(band.height, height);
    });

    /**
     * @param {number} i
     * @returns {boolean}
     */
    function hasStub(i) {
        const node = target.nodes[i];
        return node.height < ranks[node.rank].height;
    }
    // readDagreGeometry gives each short card one extra vertical stub
    // through the rest of its rank. Unexpected geometry stays independent.
    for (const { from, to, points } of target.edges) {
        const first = target.nodes[from].rank + 1, last = target.nodes[to].rank;
        let at = hasStub(from) ? 2 : 1;
        if (first > last || points.length !== at + 2 * (last - first) + (hasStub(to) ? 2 : 1)) return target;
        for (let rank = first; rank < last; rank++, at += 2) {
            if (points[at].x !== points[at + 1].x) return target;
            ranks[rank].lanes.push(points[at].x);
        }
    }

    // Match Dagre's node separation and half the sum of its node/edge
    // separations. Leave at most one extra gap on either side of the plan.
    const gap = 36, laneGap = 28, margin = 24;
    // The automatic camera centers both plans. Express the anchor in
    // that frame and bound any single pull from a much wider reference.
    const centerOffset = (target.width - reference.width) / 2;
    const maxShift = target.width / 5;

    /**
     * @param {number} i
     * @returns {number}
     */
    function desired(i) {
        const x = target.nodes[i].x, anchor = anchors.get(i);
        if (!anchor) return x;
        const delta = anchor.x + centerOffset - x;
        return x + Math.max(-maxShift, Math.min(maxShift, delta));
    }
    const shifts = target.nodes.map(() => 0);
    for (const { row, lanes } of ranks) {
        row.sort((a, b) => target.nodes[a].x - target.nodes[b].x);
        lanes.sort((a, b) => a - b);
        let cursor = 0, first = 0;
        while (first < row.length) {
            while (cursor < lanes.length && lanes[cursor] < target.nodes[row[first]].x) cursor++;
            let end = first + 1;
            while (end < row.length && (cursor === lanes.length || target.nodes[row[end]].x < lanes[cursor])) end++;
            // Fit only the contiguous cards between two fixed lanes.
            const ids = row.slice(first, end);
            let width = 0;
            const offsets = ids.map(i => {
                const size = target.nodes[i].width, x = width + size / 2;
                width += size + gap;
                return x;
            });
            width -= gap;
            const low = cursor ? lanes[cursor - 1] + laneGap : margin - gap;
            const high = (cursor < lanes.length ? lanes[cursor] - laneGap : target.width - margin + gap) - width;
            if (low > high + 0.001) return target;
            const fitted = stabilityPositions(ids.map(desired), ids.map(i => anchors.has(i) ? 8 : 1), offsets);
            ids.forEach((i, k) => {
                const x = Math.max(low + offsets[k], Math.min(high + offsets[k], fitted[k]));
                shifts[i] = x - target.nodes[i].x;
            });
            first = end;
        }
    }
    if (shifts.every(shift => Math.abs(shift) < 0.001)) return target;
    const edges = target.edges.map(edge => {
        const points = edge.points.map(p => ({ ...p }));
        points[0].x += shifts[edge.from];
        if (hasStub(edge.from)) points[1].x += shifts[edge.from];
        points[points.length - 1].x += shifts[edge.to];
        if (hasStub(edge.to)) points[points.length - 2].x += shifts[edge.to];
        const copy = { ...edge, points, bounds: { ...edge.bounds } };
        finishBounds(copy);
        return copy;
    });
    const nodes = target.nodes.map((node, i) => ({ ...node, x: node.x + shifts[i] }));
    let left = Infinity, right = -Infinity;
    for (const node of nodes) { left = Math.min(left, node.x - node.width / 2); right = Math.max(right, node.x + node.width / 2); }
    for (const edge of edges) { left = Math.min(left, edge.bounds.left); right = Math.max(right, edge.bounds.right); }
    const shift = margin - left;
    for (const node of nodes) node.x += shift;
    for (const edge of edges) {
        for (const point of edge.points) point.x += shift;
        edge.bounds.left += shift; edge.bounds.right += shift;
    }
    return { nodes, edges, byId: new Map(target.byId), width: Math.ceil(right - left + margin * 2), height: target.height };
}

// Card sizes are known before Dagre finishes. Use those of the matching
// operators in pending peers too, so the first painted graph already leaves
// room for the largest card in each rank. Only empty space grows.

/**
 * @param {PlanGraphLayout} layout
 * @param {readonly PlanGraph[]} peers
 * @returns {PlanGraphLayout}
 */
function shareGraphRows(layout, peers) {
    if (!peers.length) return layout;
    const ranks = /** @type {number[]} */ ([]), half = /** @type {number[]} */ ([]);
    for (const { y, height, rank } of layout.nodes) {
        ranks[rank] = y;
        half[rank] = Math.max(half[rank] ?? 0, height / 2);
    }
    const growth = half.map(() => 0);
    for (const peer of peers) {
        if (peer === layout || peer.nodes.length > layout.nodes.length * 2) continue;
        /** @type {number[]} */
        const sizes = [];
        let matched = 0;
        for (const card of peer.nodes) {
            const { node, height } = card;
            const i = layout.byId.get(node.id);
            if (i === undefined || node.generatedId) continue;
            const other = layout.nodes[i];
            if (other.node.generatedId || other.node.op !== node.op) continue;
            const { rank } = other;
            if ('rank' in card && card.rank !== rank) { matched = 0; break; }
            sizes[rank] = Math.max(sizes[rank] ?? 0, height / 2);
            matched++;
        }
        if (matched * 2 < Math.max(layout.nodes.length, peer.nodes.length) || matched < 2) continue;
        sizes.forEach((size, i) => { growth[i] = Math.max(growth[i], size - half[i]); });
    }
    let added = 0;
    const shift = growth.map(h => (added += 2 * h) - h);
    if (!added) return layout;
    const nodes = layout.nodes.map(node => ({ ...node, y: node.y + shift[node.rank] }));
    const edges = layout.edges.map(edge => {
        let rank = nodes[edge.from].rank;
        const end = nodes[edge.to].rank;
        const points = edge.points.map(({ x, y }) => {
            while (rank < end && y > (ranks[rank] + half[rank] + ranks[rank + 1] - half[rank + 1]) / 2) rank++;
            return { x, y: y + shift[rank] };
        });
        const next = { ...edge, points, bounds: { ...edge.bounds } };
        finishBounds(next);
        return next;
    });
    return { ...layout, nodes, edges, height: layout.height + added };
}

export { projectAlignedPlanLayout, shareGraphRows, stabilizePlanLayout };
