import { planGraphIndex } from './01_plan_graph.js';

/** @import { PlanDiffChangeStop, PlanDiffResult } from './types/comparison' */
/** @import { PlanNode, PlanNodeId } from './types/model' */

/* One stop per edit: a connected group of changed operators across both plans.
 * A matched pair counts once. An operator changes itself through its content
 * (operator, label, fields), by being added or removed, or by moving to other
 * consumers; a position shift caused by a sibling is not a change, and a
 * consumer whose inputs differ is explained by those inputs unless none of
 * them changed. A relocated operator joins the edit where it landed, and its
 * old site only when it moved up past a removed consumer. Stops follow B's
 * reading order; each side lists its members and an anchor to reveal: the
 * edit's topmost member on that side, or its nearest kept ancestor. Every
 * operator the views mark as changed or moved belongs to exactly one stop. */
/** @type {WeakMap<PlanDiffResult, readonly PlanDiffChangeStop[]>} */
const changeStopCache = new WeakMap();
/* Depth-first first occurrences, carrying each visit's result to its inputs. */

/**
 * @param {PlanNode} tree
 * @param {(node: PlanNode, parent: { readonly ancestor: PlanNodeId | null } | null) => { readonly ancestor: PlanNodeId | null }} visit
 */
function walkFirstOccurrences(tree,
    visit) {
    const index = planGraphIndex(tree), seen = /** @type {Set<PlanNodeId>} */ (new Set());
    /** @type {Array<{ node: PlanNode; parent: ReturnType<typeof visit> | null }>} */
    const stack = [{ node: tree, parent: null }];
    while (stack.length) {
        const { node, parent } = /** @type {typeof stack[number]} */ (stack.pop());
        if (seen.has(node.id)) continue;
        seen.add(node.id);
        const state = visit(node, parent);
        for (let input = node.c.length - 1; input >= 0; input--) {
            const child = node.c[input], target = 'ref' in child ? index.nodes.get(child.ref) : child;
            if (target && !seen.has(target.id)) stack.push({ node: target, parent: state });
        }
    }
}

/**
 * @param {PlanDiffResult} result
 * @returns {readonly PlanDiffChangeStop[]}
 */
function diffChangeStops(result) {
    const cached = changeStopCache.get(result);
    if (cached) return cached;
    const toA = new Map(result.matches.map(match => [match.b, match.a]));
    const toB = new Map(result.matches.map(match => [match.a, match.b]));
    // Union keys: a matched pair or B-only operator is its B id; A-only operators are prefixed.
    const A_ONLY = '\u0000';
    const keyOfA = /** @param {PlanNodeId} id @returns {string} */ (id) => toB.get(id) ?? A_ONLY + id;
    /** @type {Map<string, number>} */
    const order = new Map();
    /** @type {Map<string, PlanNodeId | null>} */
    const ancestorA = new Map();
    // Union keys are plain strings; B keys and unprefixed A keys are node ids.
    const asId = /** @param {string} key @returns {PlanNodeId} */ (key) => /** @type {PlanNodeId} */ (key);
    walkFirstOccurrences(result.b.tree, (node, parent) => {
        order.set(node.id, order.size);
        ancestorA.set(node.id, parent?.ancestor ?? null);
        return { ancestor: toA.get(node.id) ?? parent?.ancestor ?? null };
    });
    /** @type {Map<PlanNodeId, PlanNodeId | null>} */
    const ancestorB = new Map();
    // When both roots change, start on the new root and its inputs. An
    // isolated removed root can be many screens from the rest of the DAG.
    const rootPosition = toA.has(result.b.tree.id) ? -1 : 0;
    let sequence = 0;
    walkFirstOccurrences(result.a.tree, (node, parent) => {
        const ancestor = parent?.ancestor ?? null;
        ancestorB.set(node.id, ancestor);
        // An A-only operator reads just after its nearest kept ancestor.
        if (!toB.has(node.id)) order.set(keyOfA(node.id), (ancestor === null ? rootPosition : order.get(ancestor) ?? -1) + 0.5 + ++sequence * 1e-9);
        return { ancestor: toB.get(node.id) ?? ancestor };
    });

    // Each side's ordered inputs and consumers in union keys.
    const sides = [
        { side: /** @type {const} */ ('b'), index: planGraphIndex(result.b.tree), key: /** @param {PlanNodeId} id @returns {string} */ (id) => id },
        { side: /** @type {const} */ ('a'), index: planGraphIndex(result.a.tree), key: keyOfA }
    ].map(entry => {
        const inputs = /** @type {Map<string, string[]>} */ (new Map()), consumers = /** @type {Map<string, Set<string>>} */ (new Map());
        for (const [id, node] of entry.index.nodes) {
            const list = node.c.map(child => entry.key('ref' in child ? child.ref : child.id));
            inputs.set(entry.key(id), list);
            for (const target of list) {
                const known = consumers.get(target);
                if (known) known.add(entry.key(id));
                else consumers.set(target, new Set([entry.key(id)]));
            }
        }
        return { ...entry, inputs, consumers };
    });
    const [sideB, sideA] = sides;
    const consumersOf = /** @param {typeof sideA} side @param {string} key @returns {Set<string>} */ (side, key) => side.consumers.get(key) ?? /** @type {Set<string>} */ (new Set());
    const sameSet = /** @param {Set<string>} x @param {Set<string>} y @returns {boolean} */ (x, y) => x.size === y.size && Array.from(x).every(item => y.has(item));

    const changed = /** @type {Set<string>} */ (new Set()), moved = /** @type {Set<string>} */ (new Set());
    for (const [id, node] of sideB.index.nodes) {
        const peer = toA.get(id), nodeA = peer === undefined ? undefined : sideA.index.nodes.get(peer);
        if (nodeA === undefined) { changed.add(id); continue; }
        if (!sameSet(consumersOf(sideB, id), consumersOf(sideA, id))) moved.add(id);
        if (moved.has(id) || nodeA.op !== node.op || nodeA.l !== node.l || result.b.nodes.get(id)?.fieldChanges) changed.add(id);
    }
    for (const id of sideA.index.nodes.keys()) if (!toB.has(id)) changed.add(keyOfA(id));
    // A consumer whose inputs differ with no changed input to explain it
    // (rewired or reordered inputs) is its own change.
    for (const [key, inputsB] of sideB.inputs) {
        const inputsA = sideA.inputs.get(key);
        if (inputsA === undefined || changed.has(key)) continue;
        if (inputsA.length === inputsB.length && inputsA.every((input, i) => inputsB[i] === input)) continue;
        // Count repeated slots in linear time. Equal counts with a different
        // order mean a reorder, even when the inputs have their own edits.
        /** @type {Map<string, number>} */
        const delta = new Map();
        for (const input of inputsA) delta.set(input, (delta.get(input) ?? 0) + 1);
        for (const input of inputsB) delta.set(input, (delta.get(input) ?? 0) - 1);
        let reordered = true;
        for (const [input, difference] of delta) {
            if (!difference) continue;
            reordered = false;
            if (!changed.has(input)) {
                changed.add(key);
                break;
            }
        }
        if (reordered) changed.add(key);
    }

    /** @type {Map<string, string[]>} */
    const neighbours = new Map();
    const link = /** @param {string} from @param {string} to */ (from, to) => {
        for (const [key, next] of [[from, to], [to, from]]) {
            const list = neighbours.get(key);
            if (list) list.push(next);
            else neighbours.set(key, [next]);
        }
    };
    for (const side of sides) {
        for (const [from, inputs] of side.inputs) {
            for (const to of inputs) {
                if (!changed.has(from) || !changed.has(to)) continue;
                // The site a relocated operator left joins its edit only when it
                // moved up to its old consumer's own consumer.
                if (side === sideA && moved.has(to) &&
                    !Array.from(consumersOf(sideB, to)).some(consumer => consumersOf(sideA, from).has(consumer))) continue;
                link(from, to);
            }
        }
    }
    const position = /** @param {string} key @returns {number} */ (key) => order.get(key) ?? Infinity;
    const byPosition = /** @param {string} x @param {string} y @returns {number} */ (x, y) => position(x) - position(y);
    const components = /** @param {Iterable<string>} keys @param {(key: string) => readonly string[]} adjacent @returns {string[][]} */ (keys, adjacent) => {
        const seen = /** @type {Set<string>} */ (new Set()), groups = /** @type {string[][]} */ ([]);
        for (const start of Array.from(keys).sort(byPosition)) {
            if (seen.has(start)) continue;
            const members = [start];
            seen.add(start);
            for (let i = 0; i < members.length; i++) {
                for (const next of adjacent(members[i])) if (!seen.has(next)) { seen.add(next); members.push(next); }
            }
            groups.push(members);
        }
        return groups;
    };
    const cores = components(changed, key => neighbours.get(key) ?? []);

    // Views color every operator the matcher marks (including input-only
    // modifications and position shifts). Each such operator joins the nearest
    // change through other marked operators, without connecting changes or
    // becoming an anchor; a marked cluster with no change nearby is its own.
    /** @type {Map<string, string[]>} */
    const adjacency = new Map();
    for (const side of sides) {
        for (const [from, inputs] of side.inputs) {
            for (const to of inputs) {
                for (const [key, next] of [[from, to], [to, from]]) {
                    const list = adjacency.get(key);
                    if (list) list.push(next);
                    else adjacency.set(key, [next]);
                }
            }
        }
    }
    /** @type {Set<string>} */
    const marked = new Set();
    for (const [id, change] of result.b.nodes) if (change.status !== 'same' || change.moved) marked.add(id);
    for (const [id, change] of result.a.nodes) if (change.status !== 'same' || change.moved) marked.add(keyOfA(id));
    /** @type {Map<string, number>} */
    const groupOf = new Map();
    /** @type {string[]} */
    const queue = [];
    cores.forEach((members, group) => members.forEach(key => { groupOf.set(key, group); queue.push(key); }));
    const extras = cores.map(/** @returns {string[]} */ () => []);
    for (let head = 0; head < queue.length; head++) {
        const group = /** @type {number} */ (groupOf.get(queue[head]));
        for (const next of adjacency.get(queue[head]) ?? []) {
            if (!marked.has(next) || groupOf.has(next)) continue;
            groupOf.set(next, group);
            extras[group].push(next);
            queue.push(next);
        }
    }
    const loose = Array.from(marked).filter(key => !groupOf.has(key));
    const looseSet = new Set(loose);
    for (const members of components(loose, key => (adjacency.get(key) ?? []).filter(next => looseSet.has(next)))) {
        cores.push(members);
        extras.push([]);
    }

    /** @type {Array<{ stop: PlanDiffChangeStop; position: number }>} */
    const stops = [];
    cores.forEach((core, group) => {
        const a = /** @type {PlanNodeId[]} */ ([]), b = /** @type {PlanNodeId[]} */ ([]);
        for (const key of [...core, ...extras[group]].sort(byPosition)) {
            if (key.startsWith(A_ONLY)) a.push(asId(key.slice(1)));
            else {
                b.push(asId(key));
                const peer = toA.get(asId(key));
                if (peer !== undefined) a.push(peer);
            }
        }
        const top = [...core].sort(byPosition)[0];
        const topA = top.startsWith(A_ONLY) ? asId(top.slice(1)) : null;
        stops.push({
            position: position(top),
            stop: {
                a, b,
                anchorA: topA ?? toA.get(asId(top)) ?? ancestorA.get(top) ?? null,
                anchorB: topA === null ? asId(top) : ancestorB.get(topA) ?? null
            }
        });
    });
    const ordered = stops.sort((x, y) => x.position - y.position).map(entry => entry.stop);
    changeStopCache.set(result, ordered);
    return ordered;
}

export { diffChangeStops };
