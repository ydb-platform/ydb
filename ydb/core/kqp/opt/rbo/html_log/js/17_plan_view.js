import { InfoTargetController } from './09_info_target_controller.js';
import { renderPlanGraph } from './17_plan_graph_view.js';
import { cancelNeighborAlignments } from './17_plan_neighborhood.js';
import { cancelDagreLayouts } from './17_plan_dagre_layout.js';
import { PlanGraphViews, planGraphViewForContainer } from './17_plan_runtime.js';
import { traceRuleText } from './12_trace_access.js';
import { updatePlanToolbar } from './17_plan_toolbar.js';
import { planViewMode } from './17_plan_view_state.js';
import { captureTextViewPaneScroll, disposeAllTextViews, renderBoundedText } from './17_text_view.js';
import {
    captureTreeMaterializerPaneScroll,
    disposeAllTreeMaterializers,
    disposeTreeMaterializersInSubtree,
    refreshVisibleTreeMaterializers,
    renderVirtualTree,
    revealTreeMaterializerNode,
    saveVisibleTreeMaterializerAnchors,
    treeMaterializerCurrentNode,
    treeMaterializerOwnsPaneScroll
} from './17_tree_view.js';

/** @import { PlanNode, PlanNodeId, RuleRef } from './types/model' */
/** @import { PlanDiffRenderOptions } from './types/plans' */
/** @import { TreeAnchorKey, TreeIdScope } from './types/tree' */

/* The rendering/lifecycle choice between a plan's available representations. */

/**
 * @param {HTMLElement} container
 * @param {PlanNode} tree
 * @param {RuleRef} ref
 * @param {string} key
 * @param {TreeAnchorKey} anchorKey
 * @param {TreeIdScope} idScope
 * @param {boolean} showFields
 * @param {boolean} showPinned
 * @param {string} query
 * @param {PlanDiffRenderOptions} [options]
 */
function renderPlanView(
    container, tree, ref, key,
    anchorKey, idScope, showFields,
    showPinned, query, options
) {
    const previousGraph = planGraphViewForContainer(container);
    if (previousGraph) PlanGraphViews.dispose(previousGraph);
    const mode = planViewMode(ref);
    if (container.dataset.planMode === 'text' && mode !== 'text') {
        captureTextViewPaneScroll(container);
        container.classList.remove('rule-text-wrap');
        for (const attr of ['tabindex', 'role', 'aria-label']) container.removeAttribute(attr);
    }
    container.dataset.planMode = mode;
    if (mode === 'text') {
        disposeTreeMaterializersInSubtree(container);
        renderBoundedText(container, traceRuleText(ref.si, ref.gi, ref.ri), query, ref);
    } else if (mode === 'graph') {
        disposeTreeMaterializersInSubtree(container);
        renderPlanGraph(container, tree, ref, key, anchorKey, idScope, showFields, showPinned, query, options);
    } else {
        renderVirtualTree(container, tree, ref, key, anchorKey, idScope, showFields, showPinned, query, options);
    }
    updatePlanToolbar(container, ref);
}
/* A combined diff is always a graph, under its own camera per compared pair. */

/**
 * @param {HTMLElement} container
 * @param {PlanNode} tree
 * @param {RuleRef} ref
 * @param {string} key
 * @param {string} pairKey
 * @param {boolean} showFields
 * @param {boolean} showPinned
 * @param {string} query
 * @param {PlanDiffRenderOptions} options
 */
function renderCombinedPlanView(
    container, tree, ref, key, pairKey,
    showFields, showPinned, query, options
) {
    const previousGraph = planGraphViewForContainer(container);
    if (previousGraph) PlanGraphViews.dispose(previousGraph);
    disposeTreeMaterializersInSubtree(container);
    renderPlanGraph(container, tree, ref, key, `combined:${pairKey}`, 'fsdiff-b', showFields, showPinned, query, options);
}
/** @param {...Element} roots */
function disposePlanViewsInSubtree(...roots) {
    for (const root of roots) {
        InfoTargetController.releaseInfoHosts(root);
        captureTextViewPaneScroll(root);
        for (const pane of root.querySelectorAll('.rule-text-wrap')) captureTextViewPaneScroll(pane);
    }
    disposeTreeMaterializersInSubtree(...roots);
    PlanGraphViews.forEach(view => {
        if (roots.some(root => root.contains(view.container))) PlanGraphViews.dispose(view);
    });
}
function disposeAllPlanViews() {
    disposeAllTextViews();
    disposeAllTreeMaterializers(); PlanGraphViews.forEach(PlanGraphViews.dispose);
    cancelNeighborAlignments();
    cancelDagreLayouts();
}
function refreshVisiblePlanViews() {
    refreshVisibleTreeMaterializers();
    PlanGraphViews.forEach(view => { if (view.container.isConnected && !view.container.closest('[inert]')) view.refresh(); });
}

/**
 * @param {Element | null} container
 * @returns {boolean}
 */
function planViewOwnsPaneScroll(container) {
    return !!container?.querySelector(':scope > .rule-text-content') ||
        !!planGraphViewForContainer(container) || treeMaterializerOwnsPaneScroll(container);
}

/**
 * @param {Element | null} container
 * @returns {boolean}
 */
function capturePlanViewPaneScroll(container) {
    // Graph interactions write their camera immediately; hidden peers never save
    // stale physical positions over that state during eviction/fullscreen exit.
    return captureTextViewPaneScroll(container) || !!planGraphViewForContainer(container) || captureTreeMaterializerPaneScroll(container);
}
const saveVisiblePlanViewAnchors = saveVisibleTreeMaterializerAnchors;

/* Tree/graph switching keeps the user on the same logical node. */

/**
 * @param {Element | null} container
 * @returns {PlanNodeId | null}
 */
function currentPlanNode(container) {
    const graph = planGraphViewForContainer(container);
    return graph ? graph.currentNode()?.id ?? null : treeMaterializerCurrentNode(container);
}

/**
 * @param {RuleRef} ref
 * @param {PlanNodeId} nodeId
 */
function revealPlanNode(ref, nodeId) {
    PlanGraphViews.forEach(view => {
        if (view.ref.si === ref.si && view.ref.gi === ref.gi && view.ref.ri === ref.ri &&
                view.container.isConnected && !view.container.closest('[inert]')) {
            view.revealTarget({ type: 'node', nodeId }, 'nearest');
        }
    });
    revealTreeMaterializerNode(ref, nodeId);
}

export {
    capturePlanViewPaneScroll,
    currentPlanNode,
    disposeAllPlanViews,
    revealPlanNode,
    disposePlanViewsInSubtree,
    planViewOwnsPaneScroll,
    refreshVisiblePlanViews,
    renderCombinedPlanView,
    renderPlanView,
    saveVisiblePlanViewAnchors
};
