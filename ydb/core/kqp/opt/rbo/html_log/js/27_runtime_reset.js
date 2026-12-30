import { TracePayloads } from './01_trace_decode_repository.js';
import { TraceState } from './03_trace_state.js';
import { InfoTargetController } from './09_info_target_controller.js';
import { TraceActionDrags } from './11_action_drags.js';
import { TraceActionHover } from './11_action_hover.js';
import { activeTraceLoaded, advanceTraceGeneration, currentUiState } from './12_runtime.js';
import { resetRenderFrameRuntime } from './12_runtime_jobs.js';
import { currentTraceStore } from './12_trace_access.js';
import {
    captureFieldPreferences,
    resetFieldPreferences,
    restoreFieldPreferences
} from './12_trace_field_preferences.js';
import { activeTraceIds } from './12_trace_selection.js';
import { ViewSessionStore } from './12_view_sessions.js';
import { invalidateTraceLayout } from './13_layout_updates.js';
import { VirtualizationRuntime } from './14_projection_state.js';
import { updateDiffSelectionButtonContent } from './14_rule_row_projection.js';
import { captureMountedRulePanes } from './14_rule_session_panes.js';
import { updateVirtualRange } from './14_virtual_scroll_projection.js';
import {
    cancelVirtualRowsRefresh,
    refreshVirtualRowsNow,
    renderTraceShell,
    resetTraceScroll
} from './14_virtual_update.js';
import { requiredShellElement, syncTraceDocumentStatus, syncTracePicker } from './16_html_shell.js';
import { closeSettingsPopover } from './16_top_bar_popovers.js';
import { disposeAllPlanViews, saveVisiblePlanViewAnchors } from './17_plan_view.js';
import { RulePanelLazyRuntimeOwner, rulePanelLazyRuntime } from './18_rule_panel_state.js';
import { renderPendingDiffPlainTrees } from './18_rule_payload_render.js';
import { cancelLazyRenderFrames, scheduleVisibleRuleRenderScan } from './18_rule_render_scheduler.js';
import { updateBulkDetailControls } from './18_rule_ui_controls.js';
import { clearFullscreenBackgroundInert, removeFullscreenOverlay } from './19_fullscreen_overlay.js';
import { saveLayoutState, updateCycleButtonLabel } from './20_display_navigation_controls.js';
import { TraceSearchRuntime, restoreSearchStageVisibility } from './21_runtime_search.js';
import { cancelGlobalSearchSummaryJob, clearPendingSearchActivation } from './21_search_results.js';
import {
    cancelScheduledSearch,
    captureTraceSessionSearchIntent,
    restoreSearchViewportState,
    restoreTraceSessionSearch,
    saveSearchViewportState
} from './21_search_ui.js';
import { DiffUiRuntime } from './22_diff_runtime.js';
import {
    activeDiffPairKey,
    applyDiffSession,
    currentDiffSession,
    isActiveDiffRule,
    isDiffActive
} from './22_diff_state.js';
import { cancelDiffMoveArrowUpdate, clearDiffMoveArrows, scheduleDiffMoveArrows } from './22_diff_view_arrows.js';
import { updateDiffButton } from './22_diff_view_projection.js';
import { beginPendingDiffJob, cancelPendingDiffJob } from './22_diff_worker.js';
import { applyPreferredRuleWidth, RuleResizeRuntime, takeRuleResizeDrag } from './25_rule_resize_drag.js';
import { TraceScrollingRuntime, resetWheelScrollRuntime } from './26_scroll_state.js';
import { teardownTraceScrollbar } from './26_trace_scrollbar.js';
import { centerDiffPairInTraceIfFullyVisible, scrollRuleIntoView } from './15_trace_viewport_anchor.js';
import { initialArchiveSession } from './27_initial_views.js';

/** @import { RuleRef } from './types/model' */
/** @import { TraceDocumentStateCheckpoint, TraceLayoutSnapshot, TraceRenderMode } from './types/runtime' */
/** @import { TraceSession, ViewSessionScopePolicy } from './types/runtime' */
/** @import { TraceSessionSearchIntent } from './types/search' */
/** @import { TraceDiffSession, TraceViewportState } from './types/services' */

/**
 * @param {TraceLayoutSnapshot} snapshot
 * @returns {TraceLayoutSnapshot}
 */
function cloneTraceLayoutSnapshot(snapshot) {
    return snapshot.map(function(stage) {
        return {
            ...stage,
            groups: stage.groups.map(function(group) {
                return {
                    ...group,
                    rules: group.rules.map(function(rule) { return { ...rule }; })
                };
            })
        };
    });
}

/**
 * @param {TraceViewportState} viewport
 * @returns {TraceViewportState}
 */
function cloneTraceViewportState(viewport) {
    return { ...viewport };
}

/**
 * @param {RuleRef | null} ref
 * @returns {RuleRef | null}
 */
function cloneTraceRuleRef(ref) {
    return ref === null ? null : { ...ref };
}

/**
 * @param {TraceSessionSearchIntent | null} intent
 * @returns {TraceSessionSearchIntent | null}
 */
function cloneTraceSearchIntent(intent) {
    return intent === null ? null : {
        query: intent.query,
        revealedEmptyStages: intent.revealedEmptyStages.slice(),
        activeMatch: intent.activeMatch === null ? null : { ...intent.activeMatch },
        restorePoint: intent.restorePoint === null ? null : {
            insideDiff: intent.restorePoint.insideDiff,
            layout: cloneTraceLayoutSnapshot(intent.restorePoint.layout),
            viewport: cloneTraceViewportState(intent.restorePoint.viewport)
        },
        globalSummary: intent.globalSummary === null ? null : {
            ...intent.globalSummary,
            targets: intent.globalSummary.targets.map(target => ({ ...target }))
        },
        globalCursor: intent.globalCursor === null ? null : { ...intent.globalCursor }
    };
}

/**
 * @param {TraceDiffSession | null} session
 * @returns {TraceDiffSession | null}
 */
function cloneTraceDiffSession(session) {
    if (session === null) return null;
    if (session.kind === 'selecting') {
        return { ...session, a: cloneTraceRuleRef(session.a), b: cloneTraceRuleRef(session.b) };
    }
    return { ...session, a: { ...session.a }, b: { ...session.b },
        savedState: cloneTraceLayoutSnapshot(session.savedState),
        savedViewport: cloneTraceViewportState(session.savedViewport) };
}

/**
 * @param {TraceSession} session
 * @returns {TraceSession}
 */
function cloneTraceSession(session) {
    return {
        layout: cloneTraceLayoutSnapshot(session.layout),
        viewport: cloneTraceViewportState(session.viewport),
        search: cloneTraceSearchIntent(session.search),
        diff: cloneTraceDiffSession(session.diff)
    };
}

/**
 * @param {TraceSession} session
 * @param {boolean} columnsOnly
 * @returns {TraceSession}
 */
function reconcileTraceSession(session, columnsOnly) {
    return {
        layout: session.layout,
        viewport: session.viewport,
        search: session.search === null ? null : {
            query: session.search.query,
            revealedEmptyStages: columnsOnly ? session.search.revealedEmptyStages : [],
            activeMatch: null,
            restorePoint: columnsOnly ? session.search.restorePoint : null,
            globalSummary: null,
            globalCursor: null
        },
        // Spelling changes keep both endpoint positions. The restored
        // comparison is recomputed against the newly projected payloads.
        diff: columnsOnly ? session.diff : null
    };
}

const TraceSessions = ViewSessionStore.createTraceScope(
    'trace-view',
    /** @type {ViewSessionScopePolicy<TraceSession>} */ ({
        clone: cloneTraceSession,
        reconcileDocument: reconcileTraceSession
    })
);

function resetLazyRenderRuntime() {
    const lazy = rulePanelLazyRuntime();
    // Clear the queue first: a discarded queue frame requeues non-empty work.
    lazy.ruleRenderQueue.length = 0;
    lazy.queuedRuleRenders = Object.create(null);
    lazy.pendingVisibleRuleChecks = Object.create(null);
    cancelLazyRenderFrames();
}

function resetDiffRuntime() {
    cancelPendingDiffJob();
    cancelDiffMoveArrowUpdate();
    clearDiffMoveArrows();
}

function resetSearchRuntime() {
    cancelScheduledSearch();
    clearPendingSearchActivation();
    cancelGlobalSearchSummaryJob();
}
function resetFullscreenRuntime() {
    document.body.classList.remove('fullscreen-active');
    clearFullscreenBackgroundInert();
    removeFullscreenOverlay();
}

function resetRuleResizeRuntime() {
    takeRuleResizeDrag();
}

function resetFeatureRuntimeOwners() {
    TraceActionDrags.resetRuntime();
    RuleResizeRuntime.reset();
    TraceSearchRuntime.reset();
    DiffUiRuntime.reset();
    RulePanelLazyRuntimeOwner.reset();
    VirtualizationRuntime.reset();
    TraceScrollingRuntime.reset();
}

/** @returns {TraceDiffSession | null} */
function captureTraceSessionDiffIntent() {
    const session = currentDiffSession();
    return session.a === null && session.b === null ? null : session;
}

/** @returns {TraceSession} */
function captureTraceSession() {
    return {
        layout: saveLayoutState(),
        viewport: saveSearchViewportState(),
        search: captureTraceSessionSearchIntent(),
        diff: captureTraceSessionDiffIntent()
    };
}

function saveActiveTraceSession() {
    if (!activeTraceLoaded()) return;
    TraceSessions.set(activeTraceIds(), captureTraceSession());
}

/** @returns {TraceSession | null} */
function traceSessionForActiveTrace() {
    return TraceSessions.get(activeTraceIds());
}

/** @param {TraceSession | null} session */
function restoreTraceSessionLayoutBeforeRender(session) {
    if (session === null) return;
    TraceState.applyLayoutState(currentUiState(), session.layout);
    invalidateTraceLayout();
}

/** @param {TraceSession | null} session */
function restoreTraceSessionDiffBeforeRender(session) {
    if (session === null || session.diff === null) return;
    applyDiffSession(session.diff);
    if (session.diff.savedState === null) clearDiffMoveArrows();
}

/** @param {TraceSession | null} session */
function restoreTraceSessionBeforeRender(session) {
    restoreSearchStageVisibility(session?.search?.revealedEmptyStages ?? []);
    restoreTraceSessionLayoutBeforeRender(session);
    restoreTraceSessionDiffBeforeRender(session);
}

/** @param {TraceSession | null} session */
function restoreTraceSessionViewport(session) {
    if (session === null) return;
    if (session.initialFocus) {
        const diff = session.diff;
        const { si, gi, ri } = session.initialFocus;
        // A review can open several other examples before its comparison.
        if (!isActiveDiffRule(si, gi, ri) || !centerDiffPairInTraceIfFullyVisible()) scrollRuleIntoView(session.initialFocus);
        if (diff?.kind === 'active') applyDiffSession({ ...diff, savedViewport: saveSearchViewportState() });
        return;
    }
    restoreSearchViewportState(session.viewport);
}

/** @param {TraceSession | null} session */
function restartRestoredInlineDiff(session) {
    if (session === null || session.diff === null) return;

    updateDiffButton();
    updateDiffSelectionButtonContent();

    if (!isDiffActive()) {
        scheduleDiffMoveArrows();
        return;
    }

    const pairKey = activeDiffPairKey();
    if (pairKey === '') return;
    beginPendingDiffJob(pairKey, session.initialChange);
    renderPendingDiffPlainTrees();
    scheduleDiffMoveArrows();
}

/** @param {TraceSession | null} session */
function restoreTraceSessionAfterRender(session) {
    restoreTraceSessionViewport(session);
    restoreTraceSessionSearch(session === null ? null : session.search);
    restartRestoredInlineDiff(session);
}

/** @returns {TraceDocumentStateCheckpoint} */
function resetTraceDocumentState() {
    const checkpoint = {
        preferences: captureFieldPreferences(),
        viewSessions: ViewSessionStore.checkpoint()
    };
    resetFieldPreferences();
    ViewSessionStore.resetDocument();
    return checkpoint;
}

/** @param {TraceDocumentStateCheckpoint} checkpoint */
function restoreTraceDocumentState(checkpoint) {
    restoreFieldPreferences(checkpoint.preferences);
    ViewSessionStore.restore(checkpoint.viewSessions);
}

function captureMountedTracePanes() {
    captureMountedRulePanes();
    saveVisiblePlanViewAnchors();
}

/** @param {'document' | 'selection'} [scope] */
function resetTraceSwitchRuntime(scope = 'document') {
    captureMountedTracePanes();
    advanceTraceGeneration();
    // The open picker belongs to the document. Its results can be edited
    // repeatedly while the selected traces underneath it are replaced.
    if (scope !== 'selection' || requiredShellElement('trace-picker-menu').hidden) closeSettingsPopover();
    TraceActionHover.resetProjection();
    TraceActionDrags.cancelOwnedDrags();
    resetRuleResizeRuntime();
    resetFullscreenRuntime();
    resetSearchRuntime();
    resetDiffRuntime();
    resetLazyRenderRuntime();
    cancelVirtualRowsRefresh();
    teardownTraceScrollbar();
    resetWheelScrollRuntime();
    InfoTargetController.reset();
    disposeAllPlanViews();
    if (activeTraceLoaded()) TracePayloads.cancel(currentTraceStore().payloads);
    resetRenderFrameRuntime();
    resetFeatureRuntimeOwners();
}

function refreshTraceControlsAfterLoad() {
    syncTracePicker();
    updateBulkDetailControls();
    updateCycleButtonLabel();
    updateDiffButton();
}

/* A trace opened without saved state shows its first rule, unless the host
 * asked for a collapsed start. */
/** @returns {TraceSession | null} */
function openInitialTraceRule() {
    if (/** @type {HTMLElement} */ (requiredShellElement('optimizer-trace-app')).hasAttribute('data-initial-collapsed')) return null;
    const initial = initialArchiveSession();
    if (initial) return initial;
    const uiState = currentUiState();
    uiState.stages.some(function(stage, si) {
        const gi = stage.groups.findIndex(function(group) {
            return group.rules.length > 0;
        });
        if (gi >= 0) TraceState.openRulePath(uiState, si, gi, 0);
        return gi >= 0;
    });
    return null;
}

/** @param {TraceRenderMode} mode */
function renderLoadedTrace(mode) {
    syncTraceDocumentStatus();
    if (mode === 'reset-scroll') resetTraceScroll();
    applyPreferredRuleWidth(/** @type {HTMLElement} */ (requiredShellElement('trace-root')));
    renderTraceShell();
    updateVirtualRange();
    refreshVirtualRowsNow();
    scheduleVisibleRuleRenderScan();
    refreshTraceControlsAfterLoad();
}

export {
    TraceSessions,
    openInitialTraceRule,
    renderLoadedTrace,
    resetTraceDocumentState,
    resetTraceSwitchRuntime,
    restoreTraceDocumentState,
    restoreTraceSessionAfterRender,
    restoreTraceSessionBeforeRender,
    saveActiveTraceSession,
    traceSessionForActiveTrace
};
