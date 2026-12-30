import { TraceState } from './03_trace_state.js';
import { traceIconSvg } from './06_icons.js';
import { currentUiState } from './12_runtime.js';
import { fullscreenCurrentRule, ruleRef, ruleState } from './12_trace_access.js';
import { openRulePath } from './13_layout_updates.js';
import { refreshVirtualRowsNow } from './14_virtual_update.js';
import {
    centerDiffPairInTraceIfFullyVisible,
    ruleVisibleEnoughForNavigation,
    scrollRuleIntoView
} from './15_trace_viewport_anchor.js';
import { requestedPlanPositionStability } from './17_plan_view_state.js';
import { clearRuleFieldRowSessionOverrides } from './17_tree_model.js';
import { refreshVisiblePlanViews, saveVisiblePlanViewAnchors } from './17_plan_view.js';
import { renderRuleTreeImmediatelyIfMounted, requestRuleTreeRenderIfVisible } from './18_rule_render_scheduler.js';
import {
    clearFullscreenBackgroundInert,
    removeFullscreenOverlay,
    rerenderFullscreenRuleIfActive,
    restoreFullscreenTriggerFocus,
    syncFullscreenOverlay
} from './19_fullscreen_overlay.js';
import {
    ensureRuleVisible,
    updateCycleButtonLabel,
    updateRuleDisplay,
    updateStageDisplay
} from './20_display_navigation_controls.js';
import { currentSearchQuery } from './21_runtime_search.js';
import { updateSearchLabelHighlights, updateSearchScope } from './21_search_results.js';
import { diffRuntime } from './22_diff_runtime.js';
import {
    activeDiffResultForRender,
    fullscreenModeForRule,
    isDiffActive,
    isActiveDiffRule,
    isFullscreenDiff,
    sameRuleRef
} from './22_diff_state.js';
import { renderDiffInlineTrees } from './22_diff_view_projection.js';

/** @import { RuleRef } from './types/model' */
/** @import { FullscreenMode, RuleFeature } from './types/runtime' */

/* Rule fullscreen state and transitions. */

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 */
function updateFullscreenButton(si, gi, ri) {
    const btn = /** @type {HTMLButtonElement | null} */ (document.querySelector(
        '#fsbtn-' + si + '-' + gi + '-' + ri
    ));
    if (!btn) return;

    btn.classList.remove('active');
    btn.title = 'Enter fullscreen';
    btn.setAttribute('aria-label', 'Enter fullscreen');
    btn.innerHTML = traceIconSvg('enter-fullscreen');
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {FullscreenMode} [mode]
 */
function setFullscreenFocus(si, gi, ri, mode) {
    const ref = ruleRef(si, gi, ri);
    const previous = fullscreenCurrentRule();
    const nextMode = mode ?? fullscreenModeForRule(ref);
    openRulePath(si, gi, ri);
    TraceState.setFullscreenState(currentUiState(), {
        mode: nextMode,
        currentRule: ref
    });

    if (previous) {
        updateRuleDisplay(previous.si, previous.gi, previous.ri);
        updateFullscreenButton(previous.si, previous.gi, previous.ri);
        if (isDiffActive()) renderDiffInlineTrees(activeDiffResultForRender());
    }

    document.body.classList.add('fullscreen-active');
    updateStageDisplay(si);
    refreshVirtualRowsNow();
    updateCycleButtonLabel();
    updateFullscreenButton(si, gi, ri);
    updateSearchLabelHighlights(currentSearchQuery());
    syncFullscreenOverlay(currentSearchQuery());
}

/** @param {RuleRef} ref */
function revealRuleAfterFullscreenExit(ref) {
    ensureRuleVisible(ref.si, ref.gi, ref.ri);
    if (ruleVisibleEnoughForNavigation(ref)) return;

    scrollRuleIntoView(ref);
    requestRuleTreeRenderIfVisible(ref.si, ref.gi, ref.ri,
                                   currentSearchQuery(), false);
}

/**
 * @param {Event | null} ev
 * @param {RuleRef} [revealRef]
 */
function closeFullscreen(ev, revealRef) {
    if (ev) {
        ev.stopPropagation();
        ev.preventDefault();
    }
    const previous = fullscreenCurrentRule();
    if (previous === null) return;

    saveVisiblePlanViewAnchors();
    const centerDiffPair = revealRef === undefined && isFullscreenDiff();
    const target = revealRef ?? previous;
    TraceState.clearFullscreen(currentUiState());
    document.body.classList.remove('fullscreen-active');
    clearFullscreenBackgroundInert();
    removeFullscreenOverlay(true);
    updateSearchScope();
    updateRuleDisplay(previous.si, previous.gi, previous.ri);
    refreshVirtualRowsNow();
    renderRuleTreeImmediatelyIfMounted(previous.si, previous.gi, previous.ri,
                                       currentSearchQuery(), false);
    updateFullscreenButton(previous.si, previous.gi, previous.ri);
    updateSearchLabelHighlights(currentSearchQuery());
    if (isDiffActive()) renderDiffInlineTrees(activeDiffResultForRender());
    refreshVisiblePlanViews();
    // On small screens the middle of a comparison can be two clipped
    // edges, with neither return button visible. Prefer the active rule.
    if (!centerDiffPair || !centerDiffPairInTraceIfFullyVisible()) revealRuleAfterFullscreenExit(target);
    restoreFullscreenTriggerFocus(target);
}

/**
 * @param {Event} [ev]
 * @returns {boolean}
 */
function isTitleControlClick(ev) {
    if (ev === undefined) return false;
    const target = /** @type {HTMLElement | null} */ (ev.target);
    return target !== null &&
        target.closest('button, input, select, textarea, label') !== null;
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {RuleRef | null}
 */
function otherActiveDiffRule(si, gi, ri) {
    if (!isDiffActive()) return null;

    /** @type {RuleRef | null} */
    const diffA = diffRuntime().diffA;
    /** @type {RuleRef | null} */
    const diffB = diffRuntime().diffB;
    if (sameRuleRef(diffA, si, gi, ri) &&
        diffB !== null && !sameRuleRef(diffB, si, gi, ri)) {
        return diffB;
    }

    if (sameRuleRef(diffB, si, gi, ri) &&
        diffA !== null && !sameRuleRef(diffA, si, gi, ri)) {
        return diffA;
    }

    return null;
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {RuleFeature} feature
 * @returns {RuleRef | null}
 */
function disableOtherFullscreenDiffFeature(si, gi, ri, feature) {
    if (!isFullscreenDiff()) return null;

    const other = otherActiveDiffRule(si, gi, ri);
    if (!other || !ruleState(other.si, other.gi, other.ri)[feature]) return null;

    const change = TraceState.setRuleFeature(
        currentUiState(),
        other.si,
        other.gi,
        other.ri,
        feature,
        false
    );
    if (change.changed && feature === 'fields') {
        clearRuleFieldRowSessionOverrides(other.si, other.gi, other.ri);
    }
    return change.changed ? other : null;
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 */
function rerenderRuleAfterFeatureChange(si, gi, ri) {
    // Both sources determine the shared card sizes, even when only one source
    // changes its visible fields. Remount the pair with the same preferences.
    if (requestedPlanPositionStability() && isActiveDiffRule(si, gi, ri)) renderDiffInlineTrees();
    else requestRuleTreeRenderIfVisible(si, gi, ri, currentSearchQuery(), false);
    rerenderFullscreenRuleIfActive(si, gi, ri);
}

export {
    closeFullscreen,
    disableOtherFullscreenDiffFeature,
    isTitleControlClick,
    rerenderRuleAfterFeatureChange,
    setFullscreenFocus
};
