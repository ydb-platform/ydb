/** @import { PlanGraphIndex, PlanNode, PlanNodeId, PlanReference, PlanReferenceSite } from './types/model' */

/* Read-only indexes over validated, compact plan definitions and references. */

/** @type {WeakMap<PlanNode, PlanGraphIndex>} */
const indexes = new WeakMap();

/**
 * @param {PlanNode} root
 * @returns {PlanGraphIndex}
 */
function planGraphIndex(root) {
    const cached = indexes.get(root);
    if (cached !== undefined) return cached;
    /** @type {Map<PlanNodeId, PlanNode>} */
    const nodes = new Map();
    /** @type {Map<PlanNodeId, PlanNodeId | null>} */
    const parents = new Map();
    /** @type {Map<PlanNodeId, number>} */
    const uses = new Map();
    /** @type {Map<PlanNodeId, PlanReferenceSite[]>} */
    const references = new Map();
    /** @type {Array<{ node: PlanNode | PlanReference; parent: PlanNodeId | null; childIndex: number }>} */
    const stack =
        [{ node: root, parent: null, childIndex: 0 }];
    while (stack.length) {
        const { node, parent, childIndex } = stack[stack.length - 1];
        stack.pop();
        const id = 'ref' in node ? node.ref : node.id;
        uses.set(id, (uses.get(id) ?? 0) + 1);
        if ('ref' in node) {
            if (parent === null) throw new Error('Validated plan root is a reference');
            const sites = references.get(id) ?? [];
            sites.push({ parentId: parent, childIndex });
            references.set(id, sites);
            continue;
        }
        nodes.set(node.id, node);
        parents.set(node.id, parent);
        for (let i = node.c.length - 1; i >= 0; i--) {
            stack.push({ node: node.c[i], parent: node.id, childIndex: i });
        }
    }
    /** @type {Map<PlanNodeId, number>} */
    const shared = new Map();
    for (const id of nodes.keys()) if ((uses.get(id) ?? 0) > 1) shared.set(id, shared.size + 1);
    const index = { nodes, parents, shared, uses, references };
    indexes.set(root, index);
    return index;
}

/**
 * @param {PlanGraphIndex} index
 * @param {PlanNode | PlanReference} child
 * @returns {PlanNode}
 */
function resolvePlanChild(index, child) {
    if (!('ref' in child)) return child;
    const node = index.nodes.get(child.ref);
    if (node === undefined) throw new Error('Validated plan references a missing node');
    return node;
}

/**
 * @param {PlanNodeId} id
 * @returns {string}
 */
function planNodeDecorationKey(id) {
    return JSON.stringify(['node', id]);
}

/**
 * @param {PlanNodeId} parent
 * @param {number} childIndex
 * @returns {string}
 */
function planEdgeDecorationKey(parent, childIndex) {
    return JSON.stringify(['edge', parent, childIndex]);
}

/**
 * @param {PlanNode} node
 * @param {number} index
 * @returns {string}
 */
function planInputLabel(node, index) {
    return node.inputLabels?.[index] ?? String(index + 1);
}

export { planGraphIndex, planNodeDecorationKey, planEdgeDecorationKey, planInputLabel, resolvePlanChild };
