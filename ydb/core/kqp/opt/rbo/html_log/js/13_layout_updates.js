import { TraceState } from './03_trace_state.js';
import { currentUiState } from './12_runtime.js';
import { clearTraceLayoutModel } from './13_layout_model.js';
import { invalidateTraceScrollbarGeometry } from './26_trace_scrollbar.js';

/** @import { TraceTransitionSummary } from './types/runtime' */

/* Layout mutations and their ordered geometry/coverage invalidation. */

function invalidateTraceLayout() {
    clearTraceLayoutModel();
    invalidateTraceScrollbarGeometry();
}

/**
 * @param {boolean} open
 * @returns {TraceTransitionSummary}
 */
function setLayoutPanelsOpen(open) {
    const change = TraceState.setLayoutPanelsOpen(currentUiState(), open);
    invalidateTraceLayout();
    return change;
}

/** @returns {TraceTransitionSummary} */
function collapseLayout() {
    return setLayoutPanelsOpen(false);
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {TraceTransitionSummary}
 */
function openRulePath(si, gi, ri) {
    const change = TraceState.openRulePath(currentUiState(), si, gi, ri);
    invalidateTraceLayout();
    return change;
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {boolean} expandRule
 * @returns {TraceTransitionSummary}
 */
function openRulePathForSearchMatch(si, gi, ri, expandRule) {
    const change = TraceState.openRulePathForSearchMatch(currentUiState(), si, gi, ri, expandRule);
    invalidateTraceLayout();
    return change;
}

export { invalidateTraceLayout, setLayoutPanelsOpen, collapseLayout, openRulePath, openRulePathForSearchMatch };
