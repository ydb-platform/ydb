import { treeMaterializerForContainer } from './17_tree_runtime.js';

/** @import { PlanDiffSide } from './types/comparison' */
/** @import { PlanNode, PlanNodeId, RuleRef } from './types/model' */
/** @import { CombinedPlanViewSources, PlanGraphMetadataSource, PlanGraphView, PlanTargetView } from './types/plans' */
/** @import { TreeIdScope, TreeMaterializer, TreeScrollBlock, TreeTarget, TreeTargetRange } from './types/tree' */

/* Semantic targeting is independent of either renderer's row/geometry model. */

/**
 * @param {PlanNode} node
 * @param {number} metaIndex
 * @param {RuleRef} ref
 * @param {TreeIdScope} idScope
 * @param {CombinedPlanViewSources} [sources]
 * @returns {PlanGraphMetadataSource | null}
 */
function planGraphMetadataSource(
    node, metaIndex, ref, idScope,
    sources
) {
    if (!Number.isInteger(metaIndex) || metaIndex < 0 || metaIndex >= node.a.length) return null;
    if (!sources) return { ref, node, metaIndex, idScope };
    const pair = sources.nodes.get(node.id), field = pair?.fields[metaIndex];
    if (!pair || !field) return null;
    const original = pair[field.side];
    if (!original) return null;
    return { ref: sources[field.side].ref, node: original, metaIndex: field.metaIndex,
        idScope: field.side === 'a' ? 'fsdiff-a' : 'fsdiff-b' };
}

/**
 * @param {CombinedPlanViewSources} sources
 * @param {PlanDiffSide} side
 * @param {TreeTarget} target
 * @returns {PlanNodeId[]}
 */
function planGraphSourceTargetIds(
    sources, side, target
) {
    const pending = new Set([target.nodeId]);
    /** @type {PlanNodeId[]} */
    const result = [];
    // Source membership comes from original inputs, including edges drawn as
    // back edges in the union. A union traversal would mix the two snapshots.
    for (const id of pending) {
        const rendered = sources[side].ids.get(id);
        if (rendered === undefined) continue;
        const node = sources.nodes.get(rendered)?.[side];
        if (!node) continue;
        result.push(rendered);
        if (target.type === 'subtree') for (const child of node.c) pending.add('ref' in child ? child.ref : child.id);
    }
    return result;
}
/** @type {Map<HTMLElement, PlanGraphView>} */
const graphViews = new Map();
const PlanGraphViews = Object.freeze({
    /** @param {PlanGraphView} view */
    attach(view) {
        if (graphViews.has(view.container)) throw new Error('A plan graph is already mounted');
        graphViews.set(view.container, view);
    },
    /** @param {PlanGraphView} view */
    dispose(view) {
        if (graphViews.get(view.container) !== view) return;
        graphViews.delete(view.container); view.dispose();
    },
    /** @param {(view: PlanGraphView) => void} fn */
    forEach(fn) { Array.from(graphViews.values()).forEach(fn); }
});

/**
 * @param {Element | null} container
 * @returns {PlanGraphView | null}
 */
function planGraphViewForContainer(container) {
    return container instanceof window.HTMLElement ? graphViews.get(container) ?? null : null;
}

/**
 * @param {Element} element
 * @returns {PlanGraphView | null}
 */
function planGraphViewForElement(element) {
    return planGraphViewForContainer(element.closest('.rule-tree-wrap'));
}

/**
 * @param {RuleRef} ref
 * @param {TreeIdScope} [idScope]
 * @returns {PlanTargetView[]}
 */
function planGraphTargetViewsForSource(ref, idScope) {
    /** @type {PlanTargetView[]} */
    const result = [];
    PlanGraphViews.forEach(view => {
        if (!view.container.isConnected || view.container.closest('[inert]')) return;
        const target = view.targetViewForSource(ref, idScope);
        if (target) result.push(target);
    });
    return result;
}

/**
 * @param {RuleRef & { nodeId?: PlanNodeId }} ref
 * @param {TreeScrollBlock} block
 */
function revealGraphNode(ref, block) {
    if (ref.nodeId === undefined) return;
    for (const view of planGraphTargetViewsForSource(ref)) {
        view.revealTarget({ type: 'node', nodeId: ref.nodeId }, block);
    }
}
// A linked diagram can name many operators or overlapping subtrees.
// Scan only the mounted window. Explicit IDs include shared uses, whereas
// a subtree covers the rows beneath its definition in this projection.

/**
 * @param {TreeMaterializer} tree
 * @param {ReadonlySet<PlanNodeId>} ids
 * @param {TreeTargetRange[]} [subtrees]
 * @returns {HTMLElement[]}
 */
function treeTargetElements(
    tree,
    ids,
    subtrees = [],
    primaryOnly = false
) {
    subtrees.sort((a, b) => a.start - b.start);
    const { rowsEl, rowModel } = tree.state;
    /** @type {HTMLElement[]} */
    const elements = [];
    let i = 0;
    for (const element of /** @type {NodeListOf<HTMLElement>} */ (rowsEl.querySelectorAll('[data-tree-row]'))) {
        const index = Number(element.dataset.treeRow);
        const row = rowModel.rows.at(index);
        if (row?.kind !== 'node' || (primaryOnly && !row.primary)) continue;
        while (i < subtrees.length && index >= subtrees[i].end) ++i;
        if (!ids.has(row.node.id) && (i === subtrees.length || index < subtrees[i].start)) continue;
        const node = /** @type {HTMLElement | null} */ (element.querySelector('.tree-node-row'));
        if (node) elements.push(node);
    }
    return elements;
}

// Diffs decorate a definition and its uses separately. Only the primary
// occurrence is a destination for a node change.

/**
 * @param {Element} container
 * @param {ReadonlySet<PlanNodeId>} ids
 * @returns {HTMLElement[]}
 */
function visiblePlanNodeElements(container, ids) {
    const graph = planGraphViewForContainer(container);
    if (graph) return graph.visibleNodeElements(ids);
    const tree = treeMaterializerForContainer(container);
    return tree ? treeTargetElements(tree, ids, [], true) : [];
}

/**
 * @param {Element | null} container
 * @returns {PlanTargetView | null}
 */
function planTargetView(container) {
    const graph = planGraphViewForContainer(container);
    if (graph) return graph;
    const tree = treeMaterializerForContainer(container);
    if (!tree || !container) return null;
    return {
        clearPick: tree.clearPick,
        visibleTargetElements(targets) {
            const ids = /** @type {Set<PlanNodeId>} */ (new Set()), subtrees = /** @type {TreeTargetRange[]} */ ([]);
            for (const target of targets) {
                if (target.type === 'node' && !target.connection) ids.add(target.nodeId);
                else {
                    const range = tree.visibleTargetRange(target);
                    if (range) subtrees.push(range);
                }
            }
            return treeTargetElements(tree, ids, subtrees);
        },
        previewTarget: target => tree.previewTarget(target),
        revealTarget(target, block, onReveal, group) {
            const { start } = tree.revealTarget(target, block, group);
            const element = /** @type {HTMLElement | null} */ (tree.state.rowsEl.querySelector('[data-tree-row="' + start + '"] .tree-node-row'));
            if (element) onReveal?.(element);
            return element;
        }
    };
}

export {
    PlanGraphViews,
    planGraphMetadataSource,
    planGraphSourceTargetIds,
    planGraphTargetViewsForSource,
    planGraphViewForContainer,
    planGraphViewForElement,
    planTargetView,
    revealGraphNode,
    visiblePlanNodeElements
};
