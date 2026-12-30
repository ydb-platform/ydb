import { TraceState } from './03_trace_state.js';
import { TraceDiffState } from './04_core_services.js';
import { fullscreenCurrentRule } from './12_trace_access.js';
import { openRulePath } from './13_layout_updates.js';
import { updateDiffSelectionButtonContent } from './14_rule_row_projection.js';
import {
    applyLayoutState,
    refreshLayoutTransitionDisplays,
    updateAllDisplays
} from './20_display_navigation_controls.js';
import { currentSearchQuery, restoreSearchAfterDiff } from './21_runtime_search.js';
import { updateSearchLabelHighlights } from './21_search_results.js';
import {
    applyDiffSession,
    currentDiffSession,
    invalidateActiveDiffResult,
    syncFullscreenModeWithDiff
} from './22_diff_state.js';
import { clearDiffMoveArrows } from './22_diff_view_arrows.js';
import { clearDiffSelectionButtons, updateDiffButton } from './22_diff_view_projection.js';
import { cancelPendingDiffJob } from './22_diff_worker.js';

/** @import { DiffCloseEffects } from './types/diff' */
/** @import { TraceTransitionSummary } from './types/runtime' */
/** @import { TraceDiffCloseOutcome } from './types/services' */

/**
 * @param {TraceTransitionSummary | null} layoutChange
 * @returns {TraceTransitionSummary | null}
 */
function keepFullscreenRulePathOpen(layoutChange) {
    const ref = fullscreenCurrentRule();
    if (!ref) return layoutChange;
    return TraceState.mergeTransitionSummary(layoutChange, openRulePath(ref.si, ref.gi, ref.ri));
}

/** @param {TraceTransitionSummary | null} layoutChange */
function refreshDiffLayout(layoutChange) {
    if (layoutChange?.changed) refreshLayoutTransitionDisplays(layoutChange);
    else updateAllDisplays();
}

/**
 * @param {TraceDiffCloseOutcome} options
 * @returns {TraceTransitionSummary | null}
 */
function restoreDiffLayout({ restoreState, restoreViewport }) {
    if (!restoreState) return null;
    if (restoreViewport) restoreSearchAfterDiff(restoreState, restoreViewport);
    return applyLayoutState(restoreState);
}

// Input actions and search navigation share the same close transaction. The
// two view effects are supplied by the caller to keep coordination acyclic;
// closing a comparison does not reset the active search cursor or pending hit.

/**
 * @param {DiffCloseEffects} effects
 * @returns {true}
 */
function closeDiffSession(effects) {
    cancelPendingDiffJob();
    invalidateActiveDiffResult();
    const outcome = TraceDiffState.closeSession(currentDiffSession());
    const layoutChange = restoreDiffLayout(outcome);
    clearDiffSelectionButtons('both');
    applyDiffSession(outcome.session);
    clearDiffMoveArrows();
    syncFullscreenModeWithDiff();
    refreshDiffLayout(keepFullscreenRulePathOpen(layoutChange));
    if (outcome.restoreViewport !== null) effects.restoreViewport(outcome.restoreViewport);
    effects.rerenderTrees(currentSearchQuery());
    updateSearchLabelHighlights(currentSearchQuery());
    updateDiffSelectionButtonContent();
    updateDiffButton();
    return true;
}

export { closeDiffSession, keepFullscreenRulePathOpen, refreshDiffLayout, restoreDiffLayout };
