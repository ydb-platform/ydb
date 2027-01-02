import { planGraphIndex, planInputLabel, planNodeDecorationKey, planEdgeDecorationKey } from './01_plan_graph.js';
import { diffChangeStops } from './04_plan_changes.js';
import { htmlEscape } from './04_core_services.js';

/** @import { PlanDiffNodeChange, PlanDiffResult, PlanDiffSide } from './types/comparison' */
/** @import { PlanNode, PlanNodeId, PlanReference } from './types/model' */
/** @import { CombinedPlanInputSources, CombinedPlanNodeSources, CombinedPlanRenderModel } from './types/plans' */
/** @import { PlanDiffRenderOptions, PlanDiffRowDecoration, UnionEdge } from './types/plans' */

/* One semantic diff, two projections. Reference rows show use-site changes;
 * graph edges carry their own status, independent of the target node's label. */

/**
 * @param {string} text
 * @param {number} offset
 * @returns {boolean}
 */
function splitsDiffCodePoint(text, offset) {
    return offset > 0 && (text.codePointAt(offset - 1) ?? 0) > 0xffff;
}

/**
 * @param {string} a
 * @param {string} b
 * @returns {number}
 */
function commonDiffPrefixLength(a, b) {
    const max = Math.min(a.length, b.length);
    let i = 0;
    while (i < max && a.charAt(i) === b.charAt(i)) i++;
    if (splitsDiffCodePoint(a, i) || splitsDiffCodePoint(b, i)) i--;
    return i;
}

/**
 * @param {string} a
 * @param {string} b
 * @param {number} prefixLength
 * @returns {number}
 */
function commonDiffSuffixLength(a, b, prefixLength) {
    const max = Math.min(a.length, b.length) - prefixLength;
    let i = 0;
    while (i < max && a.charAt(a.length - 1 - i) === b.charAt(b.length - 1 - i)) i++;
    if (splitsDiffCodePoint(a, a.length - i) || splitsDiffCodePoint(b, b.length - i)) i--;
    return i;
}

/**
 * @param {CombinedPlanInputSources} sources
 * @returns {string}
 */
function combinedPlanInputLabel(sources) {
    if (sources.a === null) return sources.b === null ? '…' : 'B:' + sources.b;
    if (sources.b === null) return 'A:' + sources.a;
    return sources.a === sources.b ? sources.a : 'A:' + sources.a + ' → B:' + sources.b;
}

/**
 * @param {PlanDiffNodeChange} change
 * @param {PlanDiffSide} side
 * @returns {string}
 */
function changeClass(change, side) {
    if (change.status === 'added') return 'diff-mark-add';
    if (change.status === 'removed') return 'diff-mark-rem';
    return [change.moved ? 'diff-mark-move diff-mark-move-' + (side === 'a' ? 'from' : 'to') : '',
        change.status === 'modified' ? 'diff-mark-modified' : ''].filter(Boolean).join(' ');
}

/**
 * @param {PlanNode} node
 * @param {PlanDiffNodeChange} change
 * @param {PlanDiffSide} side
 * @param {string} scope
 * @param {boolean} reference
 * @returns {PlanDiffRowDecoration}
 */
function rowDecoration(node, change, side,
    scope, reference) {
    const start = commonDiffPrefixLength(node.l, change.otherLabel);
    const end = node.l.length - commonDiffSuffixLength(node.l, change.otherLabel, start);
    let attrs = '';
    if (!reference && change.match !== null && (change.moved || change.status === 'modified')) {
        const kind = change.moved ? 'move' : 'change';
        attrs = ' data-diff-link-id="' + kind + '-' + change.match + '" data-diff-link-kind="' + kind +
            '" data-diff-link-side="' + (side === 'a' ? 'from' : 'to') + '" data-diff-link-scope="' + htmlEscape(scope) + '"';
    }
    return {
        className: changeClass(change, side), attrs,
        labelChange: change.match !== null && end > start ? { start, end } : null,
        fieldChanges: change.fieldChanges, diffSide: side
    };
}

/**
 * @param {PlanDiffResult} result
 * @param {PlanDiffSide} side
 * @param {{ moveScope: string }} options
 * @returns {{ tree: PlanNode; renderOptions: PlanDiffRenderOptions }}
 */
function buildSideRenderModel(result, side, options) {
    const model = result[side], index = planGraphIndex(model.tree);
    const rowDecorations = /** @type {Map<string, PlanDiffRowDecoration>} */ (new Map()), edgeDecorations = /** @type {Map<string, string>} */ (new Map());
    for (const [id, change] of model.nodes) {
        const node = index.nodes.get(id);
        if (!node) throw new Error('Diff projection is missing a node');
        rowDecorations.set(planNodeDecorationKey(id), rowDecoration(node, change, side, options.moveScope, false));
    }
    for (const [parent, statuses] of model.edges) statuses.forEach((status, input) => {
        if (status !== 'same') edgeDecorations.set(planEdgeDecorationKey(parent, input), status === 'added' ? 'diff-mark-add' : 'diff-mark-rem');
    });
    /** @type {Array<{ key: string; depth: number }>} */
    const rows = [];
    /** @type {Array<{ node: PlanNode | PlanReference; parent: PlanNodeId | null; input: number; depth: number }>} */
    const pending =
        [{ node: model.tree, parent: null, input: 0, depth: 0 }];
    while (pending.length) {
        const item = /** @type {typeof pending[number]} */ (pending.pop());
        if ('ref' in item.node) {
            if (item.parent === null) throw new Error('Diff root is a reference');
            const node = index.nodes.get(item.node.ref), change = model.nodes.get(item.node.ref);
            if (!node || !change) throw new Error('Diff projection is missing a reference');
            const key = planEdgeDecorationKey(item.parent, item.input);
            const decoration = rowDecoration(node, change, side, options.moveScope, true);
            decoration.className = edgeDecorations.get(key) ?? decoration.className;
            if (edgeDecorations.has(key)) decoration.inputChanged = true;
            rowDecorations.set(key, decoration);
            rows.push({ key, depth: item.depth });
        } else {
            if (item.parent !== null && edgeDecorations.has(planEdgeDecorationKey(item.parent, item.input))) {
                const decoration = rowDecorations.get(planNodeDecorationKey(item.node.id));
                if (decoration) decoration.inputChanged = true;
            }
            rows.push({ key: planNodeDecorationKey(item.node.id), depth: item.depth });
            for (let input = item.node.c.length - 1; input >= 0; input--) pending.push({
                node: item.node.c[input], parent: item.node.id, input, depth: item.depth + 1
            });
        }
    }
    const signatures = rows.map(row => rowDecorations.get(row.key)?.className ?? '');
    rows.forEach((row, i) => {
        const decoration = rowDecorations.get(row.key);
        if (!decoration || !signatures[i]) return;
        const previous = i > 0 && signatures[i - 1] === signatures[i];
        const next = i + 1 < rows.length && signatures[i + 1] === signatures[i];
        if (!previous) decoration.className += ' diff-run-start';
        if (!next) decoration.className += ' diff-run-end';
        if (!previous || rows[i - 1].depth !== row.depth) decoration.className += ' diff-corner-top-left';
        if (!next || rows[i + 1].depth !== row.depth) decoration.className += ' diff-corner-bottom-left';
    });
    const initialFocus = Array.from(new Set(diffChangeStops(result).flatMap(stop => {
        const anchor = side === 'a' ? stop.anchorA : stop.anchorB;
        return anchor === null ? stop[side] : [anchor, ...stop[side]];
    })));
    return { tree: model.tree, renderOptions: { rowDecorations, edgeDecorations, initialFocus } };
}

// A result owns one combined projection. No rule refs, preferences, or
// sessions enter this cache; UI source bindings are separate.
/** @type {WeakMap<PlanDiffResult, CombinedPlanRenderModel>} */
const combinedModels = new WeakMap();

/**
 * @param {ReadonlyMap<PlanNodeId, UnionEdge[]>} children
 * @param {PlanNodeId} from
 * @param {PlanNodeId} to
 * @returns {boolean}
 */
function reaches(children, from, to) {
    /** @type {Set<PlanNodeId>} */
    const seen = new Set([from]);
    const stack = [from];
    while (stack.length) {
        const id = /** @type {PlanNodeId} */ (stack.pop());
        if (id === to) return true;
        for (const edge of children.get(id) ?? []) {
            if (!seen.has(edge.to)) { seen.add(edge.to); stack.push(edge.to); }
        }
    }
    return false;
}

/**
 * @param {PlanNode} node
 * @returns {PlanNodeId[]}
 */
function childIds(node) {
    return node.c.map(child => 'ref' in child ? child.ref : child.id);
}

/* One union graph from both sides. Matched pairs share a card; B's inputs and
 * order drive the shape; inputs only A had are inserted after the input they
 * followed in A. A removed input that would close a cycle with B's structure
 * (a reordered join, for example) becomes a back edge instead of a graph edge,
 * so the union stays a DAG for layout. */

/**
 * @param {PlanDiffResult} result
 * @returns {CombinedPlanRenderModel}
 */
function buildCombinedRenderModel(result) {
    const cached = combinedModels.get(result);
    if (cached) return cached;
    const indexA = planGraphIndex(result.a.tree), indexB = planGraphIndex(result.b.tree);
    /** @type {Set<string>} */
    const used = new Set(indexB.nodes.keys());
    const unique = /** @param {string} base @returns {PlanNodeId} */ (base) => {
        let id = base;
        for (let n = 2; used.has(id); n++) id = base + '#' + n;
        used.add(id);
        return /** @type {PlanNodeId} */ (id);
    };
    /** @type {Map<PlanNodeId, PlanNodeId>} */
    const fromA = new Map();
    for (const match of result.matches) fromA.set(match.a, match.b);
    for (const id of indexA.nodes.keys()) if (!fromA.has(id)) fromA.set(id, unique('a:' + id));
    const fromB = new Map(Array.from(indexB.nodes.keys(), id => [id, id]));
    const toA = new Map(result.matches.map(match => [match.b, match.a]));

    /** @type {Map<PlanNodeId, PlanNode>} */
    const nodes = new Map();
    /** @type {Map<PlanNodeId, CombinedPlanNodeSources>} */
    const sources = new Map();
    /** @type {Map<string, PlanDiffRowDecoration>} */
    const rowDecorations = new Map();
    for (const [id, node] of indexB.nodes) {
        const change = result.b.nodes.get(id);
        if (!change) throw new Error('Combined diff is missing a node');
        const peerId = toA.get(id), peer = peerId === undefined ? null : indexA.nodes.get(peerId) ?? null;
        const fields = node.a.slice();
        /** @type {Array<{ side: PlanDiffSide; metaIndex: number }>} */
        const fieldSources = node.a.map((_, metaIndex) => ({ side: 'b', metaIndex }));
        const keysB = new Set(node.a.map(field => field.key));
        peer?.a.forEach((field, metaIndex) => {
            if (keysB.has(field.key)) return;
            fields.push(field);
            fieldSources.push({ side: 'a', metaIndex });
        });
        nodes.set(id, { id, op: node.op, color: node.color, overviewLabel: node.overviewLabel, l: node.l, a: fields, c: [] });
        sources.set(id, { a: peer, b: node, fields: fieldSources });
        rowDecorations.set(planNodeDecorationKey(id), rowDecoration(node, change, 'b', '', true));
    }
    for (const [id, node] of indexA.nodes) {
        const change = result.a.nodes.get(id);
        if (!change) throw new Error('Combined diff is missing a node');
        if (change.status !== 'removed') continue;
        const uid = /** @type {PlanNodeId} */ (fromA.get(id));
        nodes.set(uid, { id: uid, op: node.op, color: node.color, overviewLabel: node.overviewLabel, l: node.l, a: node.a, c: [] });
        sources.set(uid, { a: node, b: null, fields: node.a.map((_, metaIndex) => ({ side: 'a', metaIndex })) });
        rowDecorations.set(planNodeDecorationKey(uid), rowDecoration(node, change, 'a', '', true));
    }

    // A union draws each shared occurrence once. Reserve exact target/label
    // pairs first, then pair remaining occurrences of that target in source
    // order. This preserves parallel inputs when just one occurrence moves or
    // disappears, instead of accidentally assigning it another input's label.
    /** @type {Map<PlanNodeId, UnionEdge[]>} */
    const children = new Map();
    for (const [id, node] of indexB.nodes) {
        const peerId = toA.get(id), peer = peerId === undefined ? undefined : indexA.nodes.get(peerId);
        const inputsA = peer === undefined ? [] : childIds(peer).map(child => /** @type {PlanNodeId} */ (fromA.get(child)));
        const inputsB = childIds(node);
        /** @type {Map<PlanNodeId, number[]>} */
        const byTarget = new Map();
        /** @type {Map<PlanNodeId, Map<string, number[]>>} */
        const byLabel = new Map();
        // Reverse queues let pop() consume the first occurrence in O(1).
        for (let input = inputsA.length - 1; input >= 0; input--) {
            const target = inputsA[input], label = planInputLabel(/** @type {PlanNode} */ (peer), input);
            const all = byTarget.get(target) ?? [];
            all.push(input);
            byTarget.set(target, all);
            const labels = byLabel.get(target) ?? /** @type {Map<string, number[]>} */ (new Map());
            const exact = labels.get(label) ?? [];
            exact.push(input);
            labels.set(label, exact);
            byLabel.set(target, labels);
        }
        const usedA = new Uint8Array(inputsA.length);
        const matched = inputsB.map(/** @returns {number | null} */ (target, input) => {
            const exact = byLabel.get(target)?.get(planInputLabel(node, input))?.pop();
            if (exact === undefined) return null;
            usedA[exact] = 1;
            return exact;
        });
        children.set(id, inputsB.map(/** @returns {UnionEdge} */ (to, input) => {
            let aInput = matched[input];
            if (aInput === null) {
                const remaining = byTarget.get(to);
                while (remaining?.length && usedA[remaining[remaining.length - 1]]) remaining.pop();
                aInput = remaining?.pop() ?? null;
                if (aInput !== null) usedA[aInput] = 1;
            }
            return {
                to, status: aInput === null ? 'added' : 'same', aInput,
                sources: { a: aInput === null ? null : planInputLabel(/** @type {PlanNode} */ (peer), aInput), b: planInputLabel(node, input) }
            };
        }));
    }
    for (const uid of nodes.keys()) if (!children.has(uid)) children.set(uid, []);
    /** @type {Array<CombinedPlanInputSources & { from: PlanNodeId; to: PlanNodeId; label: string }>} */
    const backEdges = [];
    for (const [id, node] of indexA.nodes) {
        const parent = /** @type {PlanNodeId} */ (fromA.get(id));
        const list = /** @type {UnionEdge[]} */ (children.get(parent));
        /** @type {Map<number, number>} */
        const samePositions = new Map();
        list.forEach((edge, position) => {
            if (edge.aInput !== null) samePositions.set(edge.aInput, position);
        });
        /** @type {Map<number, UnionEdge[]>} */
        const inserted = new Map();
        /** @type {Map<PlanNodeId, boolean>} */
        const reachesParent = new Map();
        let after = -1;
        const inputs = childIds(node);
        for (let input = 0; input < inputs.length; input++) {
            const to = /** @type {PlanNodeId} */ (fromA.get(inputs[input]));
            const samePosition = samePositions.get(input);
            if (samePosition !== undefined) {
                after = Math.max(after, samePosition);
                continue;
            }
            const sources = { a: planInputLabel(node, input), b: null };
            // Adding another outgoing edge cannot change whether a target
            // already reaches this consumer. Reuse the answer for parallel
            // inputs, and merge input order once instead of repeated splices.
            let cyclic = reachesParent.get(to);
            if (cyclic === undefined) {
                cyclic = reaches(children, to, parent);
                reachesParent.set(to, cyclic);
            }
            if (cyclic) {
                backEdges.push({ from: parent, to, ...sources, label: combinedPlanInputLabel(sources) });
                continue;
            }
            const additions = inserted.get(after) ?? [];
            additions.push({ to, status: 'removed', sources, aInput: input });
            inserted.set(after, additions);
        }
        if (inserted.size) {
            const ordered = inserted.get(-1) ?? [];
            list.forEach((edge, position) => {
                ordered.push(edge);
                for (const addition of inserted.get(position) ?? []) ordered.push(addition);
            });
            children.set(parent, ordered);
        }
    }

    /** @type {Set<PlanNodeId>} */
    const consumed = new Set();
    for (const list of children.values()) for (const edge of list) consumed.add(edge.to);
    const roots = [result.b.tree.id, ...Array.from(nodes.keys()).filter(id => id !== result.b.tree.id && !consumed.has(id))];

    /** @type {Map<string, string>} */
    const edgeDecorations = new Map();
    /** @type {Map<string, CombinedPlanInputSources>} */
    const inputSources = new Map();
    /** @type {Set<PlanNodeId>} */
    const visited = new Set();
    const emit = /** @param {PlanNodeId} id @returns {PlanNode} */ (id) => {
        const node = /** @type {PlanNode} */ (nodes.get(id));
        visited.add(id);
        return node;
    };
    /** @type {PlanNode} */
    let root;
    if (roots.length === 1) root = emit(roots[0]);
    else {
        const id = unique('diff-root');
        root = { id, op: 'Diff', l: 'Plan A → Plan B', a: [], c: [] };
        nodes.set(id, root);
        children.set(id, roots.map(to => ({ to, status: 'same', sources: { a: null, b: null }, aInput: null })));
        visited.add(id);
    }
    /** @type {Array<{ node: PlanNode; edges: UnionEdge[]; i: number }>} */
    const stack = [{ node: root, edges: children.get(root.id) ?? [], i: 0 }];
    while (stack.length) {
        const top = stack[stack.length - 1];
        if (top.i >= top.edges.length) { stack.pop(); continue; }
        const edge = top.edges[top.i++];
        const key = planEdgeDecorationKey(top.node.id, top.node.c.length);
        inputSources.set(key, edge.sources);
        (top.node.inputLabels ??= []).push(combinedPlanInputLabel(edge.sources));
        if (edge.status !== 'same') {
            edgeDecorations.set(key, edge.status === 'added' ? 'diff-mark-add' : 'diff-mark-rem');
        } else if (edge.sources.a !== edge.sources.b) edgeDecorations.set(key, 'diff-mark-modified');
        if (visited.has(edge.to)) { top.node.c.push({ ref: edge.to }); continue; }
        const child = emit(edge.to);
        top.node.c.push(child);
        stack.push({ node: child, edges: children.get(child.id) ?? [], i: 0 });
    }
    /** @type {CombinedPlanRenderModel} */
    const model = {
        tree: root, idsFromA: fromA, idsFromB: fromB, sources,
        renderOptions: {
            rowDecorations, edgeDecorations, inputSources, combined: true,
            initialFocus: Array.from(new Set(diffChangeStops(result).flatMap(stop =>
                [...stop.b, ...stop.a.map(id => /** @type {PlanNodeId} */ (fromA.get(id)))]))).filter(id => visited.has(id)),
            backEdges: backEdges.filter(edge => visited.has(edge.from) && visited.has(edge.to))
        }
    };
    combinedModels.set(result, model);
    return model;
}

const DiffRenderer = { buildSideRenderModel, buildCombinedRenderModel, changeStops: diffChangeStops };
export { DiffRenderer, combinedPlanInputLabel, commonDiffPrefixLength, commonDiffSuffixLength };
