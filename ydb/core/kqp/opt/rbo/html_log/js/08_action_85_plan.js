import { forEachRule, ruleHasPlanText, ruleIsTextTile, ruleRef } from './12_trace_access.js';
import { withRuleLocalViewportStability } from './15_trace_viewport_anchor.js';
import { planGraphViewForContainer } from './17_plan_runtime.js';
import { treeMaterializerForContainer } from './17_tree_runtime.js';
import { currentPlanNode, revealPlanNode } from './17_plan_view.js';
import { resetGraphFollow } from './17_plan_follow.js';
import {
    planViewMode,
    publishGraphAnchor,
    requestedPlanPositionStability,
    resetGraphCamera,
    resetGraphAlignment,
    setPlanPositionStability,
    setPlanViewMode
} from './17_plan_view_state.js';
import { clearInlineRuleTreeRenderSignature } from './18_rule_panel_projection.js';
import { renderRuleTreeImmediatelyIfMounted, requestRuleTreeRenderIfVisible } from './18_rule_render_scheduler.js';
import { updateBulkDetailControls } from './18_rule_ui_controls.js';
import {
    refreshFullscreenPlans,
    rerenderActiveFullscreenDiff,
    rerenderFullscreenRuleIfActive
} from './19_fullscreen_overlay.js';
import { currentSearchQuery } from './21_runtime_search.js';
import { diffRuntime } from './22_diff_runtime.js';
import { isActiveDiffRule, isFullscreenDiff, setDiffPresentation } from './22_diff_state.js';
import { scheduleDiffMoveArrows } from './22_diff_view_arrows.js';
import { invalidatePlanSearch, scheduleSearchRefresh, thawSearchMatches } from './21_search_results.js';

/** @import { TraceActionContext } from './08_action_00_context.js' */
/** @import { PlanViewMode } from './types/plans' */

/**
 * @param {Element | null} source
 * @returns {Element | null}
 */
function planToolbarPane(source) {
    return source?.closest('.rule-exp-wrap')?.querySelector(':scope > .rule-content > .rule-tree-pane > .rule-tree-wrap') ?? null;
}

/** @param {TraceActionContext} context */
function createTracePlanActions(context) {
    /** @param {() => void} change */
    function updateGraphProjection(change) {
        const query = currentSearchQuery();
        withRuleLocalViewportStability(function() {
            change();
            forEachRule(/** @param {number} si @param {number} gi @param {number} ri */ function(si, gi, ri) {
                const ref = ruleRef(si, gi, ri);
                if (ruleIsTextTile(ref) || planViewMode(ref) !== 'graph') return;
                clearInlineRuleTreeRenderSignature(si, gi, ri);
                requestRuleTreeRenderIfVisible(si, gi, ri, query, false);
            });
            refreshFullscreenPlans();
            scheduleDiffMoveArrows();
        });
        updateBulkDetailControls();
    }
    return {
        /**
         * @param {boolean} keep
         * @param {Event | undefined} ev
         */
        setKeepPositions(keep, ev) {
            context.consumeEvent(ev);
            if (requestedPlanPositionStability() === keep) return;
            updateGraphProjection(() => {
                resetGraphFollow();
                resetGraphAlignment();
                setPlanPositionStability(keep);
            });
        },
        /** @param {Event | undefined} ev */
        recenterGraphs(ev) {
            context.consumeEvent(ev);
            updateGraphProjection(() => {
                resetGraphFollow(true);
                resetGraphAlignment();
                forEachRule((si, gi, ri) => resetGraphCamera(ruleRef(si, gi, ri)));
            });
        },

        /**
         * @param {number} si
         * @param {number} gi
         * @param {number} ri
         * @param {PlanViewMode} mode
         * @param {Event | undefined} ev
         * @param {Element | null} [source]
         */
        setView(si, gi, ri, mode, ev, source = null) {
            context.consumeEvent(ev);
            const ref = ruleRef(si, gi, ri);
            if (ruleIsTextTile(ref)) throw new Error('Tree and graph views require a plan tile');
            if (mode === 'text' && (!ruleHasPlanText(ref) || isActiveDiffRule(si, gi, ri))) {
                throw new Error('Source text requires a plan with text outside a structural comparison');
            }
            if ((mode === 'text') !== (planViewMode(ref) === 'text')) invalidatePlanSearch();
            thawSearchMatches();
            // The toolbar names the pane being switched; commands carry no position.
            const pane = planToolbarPane(source);
            const nodeId = currentPlanNode(pane);
            withRuleLocalViewportStability(function() {
                // Tree rows carry no camera: the graph centers the tree's node at its own zoom.
                if (mode === 'graph' && planViewMode(ref) === 'tree' && nodeId !== null) {
                    publishGraphAnchor(ref, 'tree', () => ({ nodes: [nodeId], dx: 0, dy: 0, scale: null, selected: null }), !!pane?.closest('.fullscreen-rule'));
                }
                setPlanViewMode(ref, mode);
                updateBulkDetailControls();
                renderRuleTreeImmediatelyIfMounted(si, gi, ri, currentSearchQuery(), true);
                if (isFullscreenDiff()) rerenderActiveFullscreenDiff();
                else rerenderFullscreenRuleIfActive(si, gi, ri, 'plan');
                if (nodeId !== null && mode !== 'text') revealPlanNode(ref, nodeId);
                scheduleDiffMoveArrows();
                scheduleSearchRefresh();
            });
        },
        // Like the bulk detail rows: every plan tile, mounted or not, switches;
        // mounted trees re-render lazily because their view no longer matches.

        /**
         * @param {PlanViewMode} mode
         * @param {Event | undefined} ev
         */
        setAll(mode, ev) {
            context.consumeEvent(ev);
            thawSearchMatches();
            const query = currentSearchQuery();
            let changed = false;
            withRuleLocalViewportStability(function() {
                forEachRule(/** @param {number} si @param {number} gi @param {number} ri */ function(si, gi, ri) {
                    const ref = ruleRef(si, gi, ri);
                    if (ruleIsTextTile(ref) || planViewMode(ref) === mode) return;
                    if (planViewMode(ref) === 'text') invalidatePlanSearch();
                    setPlanViewMode(ref, mode);
                    requestRuleTreeRenderIfVisible(si, gi, ri, query, false);
                    changed = true;
                });
                if (!changed) return;
                refreshFullscreenPlans();
                scheduleDiffMoveArrows();
            });
            updateBulkDetailControls();
        },

        /**
         * @param {'split' | 'combined'} command
         * @param {Event | undefined} ev
         */
        diffPresentation(command, ev) {
            context.consumeEvent(ev);
            if ((command === 'combined') === diffRuntime().combined) return;
            thawSearchMatches();
            setDiffPresentation(command === 'combined');
            rerenderActiveFullscreenDiff();
            scheduleDiffMoveArrows();
        },

        /**
         * @param {Element} element
         * @param {Event | undefined} ev
         */
        jumpColumns(element, ev) {
            context.consumeEvent(ev);
            const pane = planToolbarPane(element);
            const state = treeMaterializerForContainer(pane)?.state;
            if (state) state.container.scrollLeft = element.getAttribute('data-destination') === 'columns' ? 0 : state.columnOffset;
        },

        /**
         * @param {Element} element
         * @param {string} command
         * @param {Event | undefined} ev
         */
        camera(element, command, ev) {
            context.consumeEvent(ev);
            const view = planGraphViewForContainer(planToolbarPane(element));
            if (!view) return;
            if (command === 'fit') view.fit();
            else if (command === 'in') view.zoom(1.25);
            else if (command === 'out') view.zoom(0.8);
            else if (command === 'actual') view.actualSize();
        }
    };
}

export { createTracePlanActions };
