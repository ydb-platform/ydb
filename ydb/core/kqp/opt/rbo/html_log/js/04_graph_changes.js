/** @import { DiagramChanges, PlanDiffResult, PlanDiffSide } from './types/comparison' */
/** @import { InfoGraphEdge, InfoGraphNode, InfoGraphSection, InfoSection, InfoTab, PlanNodeId } from './types/model' */

/* A producer can opt in a diagram whose nodes are groups of plan operators.
 * Match the groups by shared members, never by display numbers or layout.
 * The semantic attributes are node text and the edge label and text. */

/**
 * @param {readonly InfoTab[]} tabs
 * @returns {Map<string, InfoGraphSection>}
 */
function comparableGraphs(tabs) {
    /** @type {Map<string, InfoGraphSection>} */
    const graphs = new Map();
    /** @param {InfoSection} section */
    function visit(section) {
        if (section.type === 'graphModel' && section.comparisonKey) graphs.set(section.comparisonKey, section);
        if (section.type === 'switcher') {
            for (const option of section.options) option.widgets.forEach(visit);
        }
    }
    for (const tab of tabs) tab.sections.forEach(visit);
    return graphs;
}

/**
 * @param {InfoGraphNode} node
 * @returns {Set<PlanNodeId>}
 */
function members(node) {
    const ids = new Set(node.targets?.map(t => t.nodeId));
    if (node.primaryTarget) ids.add(node.primaryTarget.nodeId);
    return ids;
}

// Cancel identical records before relaxing the match. Each pass is linear
// in the number of records and the size of their keys, even for duplicates.

/**
 * @template T
 * @template {string} K
 * @param {T[]} a
 * @param {T[]} b
 * @param {K[]} passes
 * @param {(item: T, side: PlanDiffSide, by: K) => string | undefined} key
 */
function pairBy(
    a, b, passes, key
) {
    const paired = /** @type {Map<number, number>} */ (new Map()), taken = /** @type {Set<number>} */ (new Set()), exact = /** @type {Set<number>} */ (new Set());
    for (const by of passes) {
        if (taken.size === b.length || paired.size === a.length) break;
        /** @type {Map<string, number[]>} */
        const buckets = new Map();
        for (let j = b.length - 1; j >= 0; j--) {
            if (taken.has(j)) continue;
            const id = key(b[j], 'b', by);
            if (id === undefined) continue;
            const group = buckets.get(id) ?? [];
            group.push(j);
            buckets.set(id, group);
        }
        for (let i = 0; i < a.length; i++) {
            if (paired.has(i)) continue;
            const id = key(a[i], 'a', by);
            const j = id === undefined ? undefined : buckets.get(id)?.pop();
            if (j === undefined) continue;
            paired.set(i, j);
            taken.add(j);
            if (by === passes[0]) exact.add(i);
        }
    }
    return { paired, taken, exact };
}

/**
 * @param {InfoGraphSection | undefined} a
 * @param {InfoGraphSection | undefined} b
 * @param {PlanDiffResult} result
 * @returns {DiagramChanges}
 */
function compareInfoGraphs(
    a, b, result
) {
    /** @type {DiagramChanges} */
    const changes = { nodes: [], edges: [] };
    const left = a?.nodes ?? [], right = b?.nodes ?? [];
    const groups = /** @param {InfoGraphNode[]} nodes @param {PlanDiffSide} side */ (nodes, side) => {
        // Count a shared operator once. An overlapping group must not cause
        // a quadratic number of pair candidates or win by duplicating votes.
        /** @type {Map<number, number>} */
        const owner = new Map();
        const keys = nodes.map((node, i) => {
            const ids = members(node), matches = /** @type {number[]} */ ([]);
            for (const id of ids) {
                const match = result[side].nodes.get(id)?.match;
                if (match === undefined || match === null) continue;
                matches.push(match);
                owner.set(match, owner.has(match) ? -1 : i);
            }
            // Shared operators cannot safely vote, but are still part of the
            // membership of every group. Require the complete set here.
            const signature = ids.size && ids.size === matches.length
                ? matches.sort((x, y) => x - y).join(',') : undefined;
            return { signature, text: node.text ?? '' };
        });
        return { owner, keys };
    };
    const ga = groups(left, 'a'), gb = groups(right, 'b');
    const { paired, taken } = pairBy(ga.keys, gb.keys, ['value', 'members'], ({ signature, text }, _, by) =>
        signature !== undefined && by === 'value' ? signature + ':' + text : signature);
    const votes = left.map(() => /** @type {Map<number, number>} */ (new Map()));
    for (const [match, i] of ga.owner) {
        const j = gb.owner.get(match);
        if (i < 0 || j === undefined || j < 0) continue;
        votes[i].set(j, (votes[i].get(j) ?? 0) + 1);
    }
    const pairs = votes.flatMap((row, i) => Array.from(row, ([j, count]) => ({ i, j, count })));
    pairs.sort((x, y) => y.count - x.count || x.i - y.i || x.j - y.j);
    for (const { i, j } of pairs) {
        if (!paired.has(i) && !taken.has(j)) {
            paired.set(i, j);
            taken.add(j);
        }
    }
    /** @type {Map<string, string>} */
    const destinations = new Map();
    for (const [i, node] of left.entries()) {
        const j = paired.get(i);
        if (j === undefined) {
            changes.nodes.push({ status: 'removed', a: node });
            continue;
        }
        const peer = right[j];
        destinations.set(node.id, peer.id);
        const signature = ga.keys[i].signature;
        const membership = signature === undefined || signature !== gb.keys[j].signature;
        if (membership || (node.text ?? '') !== (peer.text ?? '')) {
            changes.nodes.push({ status: 'modified', a: node, b: peer, ...(membership && { membership }) });
        }
    }
    right.forEach((node, j) => {
        if (!taken.has(j)) changes.nodes.push({ status: 'added', b: node });
    });

    // A group pair can have several inputs. Cancel unchanged connections,
    // then prefer the same ordered operator binding, even when both sets
    // of values changed and the emitter visited the inputs in reverse.
    const leftEdges = a?.edges ?? [], rightEdges = b?.edges ?? [];

    /**
     * @param {InfoGraphEdge} edge
     * @param {PlanDiffSide} side
     * @param {'value' | 'binding' | 'groups'} by
     * @returns {string | undefined}
     */
    function key(edge, side, by) {
        const from = side === 'a' ? destinations.get(edge.from) : edge.from;
        const to = side === 'a' ? destinations.get(edge.to) : edge.to;
        if (from === undefined || to === undefined) return;
        if (by === 'groups') return JSON.stringify([from, to]);
        const bindings = edge.targets?.length ? edge.targets : edge.primaryTarget ? [edge.primaryTarget] : [];
        const targets = bindings.map(t => result[side].nodes.get(t.nodeId)?.match ?? side);
        return JSON.stringify(by === 'binding' ? [from, to, targets] :
            [from, to, targets, edge.label ?? '', edge.text ?? '']);
    }
    const edges = pairBy(leftEdges, rightEdges, ['value', 'binding', 'groups'], key);
    for (const [i, edge] of leftEdges.entries()) {
        if (edges.exact.has(i)) continue;
        const j = edges.paired.get(i);
        if (j === undefined) changes.edges.push({ status: 'removed', a: edge });
        else changes.edges.push({ status: 'modified', a: edge, b: rightEdges[j] });
    }
    for (const [j, edge] of rightEdges.entries()) {
        if (!edges.taken.has(j)) changes.edges.push({ status: 'added', b: edge });
    }
    return changes;
}

export { comparableGraphs, compareInfoGraphs };
