import { TraceActionHover } from './11_action_hover.js';
import { createFrameSlot } from './12_runtime_jobs.js';
import { VIEWPORT_ANCHOR_EPSILON } from './12_trace_geometry.js';
import { getTraceLayoutModel } from './13_layout_model.js';
import { ownedRuleRef, virtualRuntime } from './14_projection_state.js';
import { treeWrapHasDomContent } from './14_rule_session_panes.js';
import {
    clearUnmountedRuleRenderState,
    mountedRuleNeedsRender,
    renderTraceShellProjection,
    syncVirtualRowElement,
    syncVirtualStageShells
} from './14_virtual_reconcile.js';
import {
    createVirtualProjection,
    markVirtualRefreshComplete,
    recordTraceViewportInteraction,
    syncTraceCanvasWidth,
    tracePhysicalMaxScrollLeft,
    traceRestorableMaxScrollLeft,
    traceScrollLeftValue,
    traceScrollTransactionTarget,
    traceViewportInteractionActive,
    updateVirtualRange,
    updateVirtualRangeForScrollLeft,
    virtualScrollWithinRefreshSlack
} from './14_virtual_scroll_projection.js';
import { requiredShellElement } from './16_html_shell.js';
import { disposePlanViewsInSubtree } from './17_plan_view.js';
import { projectMountedInfoPanelHeights } from './18_rule_panel_projection.js';
import {
    ensureVisibleExpandedRuleBody,
    RULE_SCROLL_INLINE_RENDER_BUDGET_MS,
    renderVisibleEmptyRuleTreeImmediately,
    scheduleRuleVisibilityCheck,
    scheduleVisibleRuleRenderScan,
    showVisibleRuleTreePendingIfEmpty
} from './18_rule_render_scheduler.js';
import { elementIntersectsLazyViewport, isRuleExpandedInLayout, lazyViewportRect } from './18_rule_render_status.js';
import { syncFullscreenBackgroundInert } from './19_fullscreen_overlay.js';
import { currentSearchQuery } from './21_runtime_search.js';
import { scheduleSearchRefresh, updateSearchLabelHighlights } from './21_search_results.js';
import { scheduleDiffMoveArrows, syncDiffMoveArrowsForTraceScroll } from './22_diff_view_arrows.js';
import {
    initTraceScrollbar,
    refreshTraceScrollbarGeometry,
    teardownTraceScrollbar,
    updateTraceScrollbar
} from './26_trace_scrollbar.js';

/** @import { TraceScrollIntent, VirtualRowsRefreshOptions } from './types/layout' */

/* Virtual projection and scroll commits; viewport events are owned by 25_host_resize. */

const virtualRowsFrame = createFrameSlot('virtual-rows-refresh');

/**
 * @param {HTMLElement} traceEl
 * @param {VirtualRowsRefreshOptions} options
 * @returns {number}
 */
function desiredVirtualRefreshScrollLeft(traceEl, options) {
    if (options.desiredScrollLeft !== undefined) {
        if (!Number.isFinite(options.desiredScrollLeft)) {
            throw new Error('Virtual refresh requested a non-finite scroll position');
        }
        // A host hidden by display:none has no scroll box: nothing can move it.
        if (traceEl.getClientRects().length > 0) return Math.max(0, options.desiredScrollLeft);
    }
    return traceScrollLeftValue(traceEl);
}

/**
 * @param {number} si
 * @returns {HTMLElement | null}
 */
function stageRulesRowElement(si) {
    const stage = document.getElementById('stage-exp-' + si);
    return /** @type {HTMLElement | null | undefined} */ (stage?.querySelector('.rules-row')) ?? null;
}

/**
 * @param {number} start
 * @param {boolean} renderedAny
 * @returns {boolean}
 */
function inlineVisibleRuleRenderBudgetAllows(start, renderedAny) {
    if (!renderedAny) return true;
    return Date.now() - start < RULE_SCROLL_INLINE_RENDER_BUDGET_MS;
}

/**
 * @param {ReadonlySet<string>} nextMounted
 * @param {ReadonlySet<string>} previousMounted
 * @param {boolean} inlineRender
 */
function scheduleMountedRuleVisibilityChecks(nextMounted, previousMounted, inlineRender) {
    // Read phase: one layout covers every mounted cell. Renders and
    // placeholders below reuse these results instead of re-measuring.
    const viewport = lazyViewportRect();
    /** @type {Map<string, boolean>} */
    const visible = new Map();
    for (const key of nextMounted) {
        const ref = ownedRuleRef(key);
        if (!isRuleExpandedInLayout(ref.si, ref.gi, ref.ri)) continue;
        visible.set(key, elementIntersectsLazyViewport(
            document.getElementById('rule-' + key),
            viewport
        ));
    }

    const inlineStart = Date.now();
    let inlineRenderedAny = false;
    const query = currentSearchQuery();

    for (const [key, isVisible] of visible) {
        const ref = ownedRuleRef(key);
        if (previousMounted.has(key) &&
                !(isVisible && mountedRuleNeedsRender(ref.si, ref.gi, ref.ri))) {
            if (isVisible) {
                ensureVisibleExpandedRuleBody(ref.si, ref.gi, ref.ri, {
                    render: false,
                    reason: 'virtual-sync',
                    visible: true
                });
            }
            continue;
        }
        let renderedInline = false;
        if (isVisible && inlineRender &&
                inlineVisibleRuleRenderBudgetAllows(
                    inlineStart,
                    inlineRenderedAny
                )) {
            renderedInline = renderVisibleEmptyRuleTreeImmediately(
                ref.si,
                ref.gi,
                ref.ri,
                query,
                true
            );
            inlineRenderedAny = inlineRenderedAny || renderedInline;
        }
        if (!renderedInline) {
            if (isVisible) {
                showVisibleRuleTreePendingIfEmpty(ref.si, ref.gi, ref.ri, 'virtual-scroll', true);
            }
            scheduleRuleVisibilityCheck(ref.si, ref.gi, ref.ri);
        }
    }
}

/** @param {VirtualRowsRefreshOptions} options */
function refreshVirtualRowsCoreForCommit(options) {
    const traceEl = /** @type {HTMLElement} */ (requiredShellElement('trace-root'));
    const desiredScrollLeft = desiredVirtualRefreshScrollLeft(traceEl, options);
    const model = getTraceLayoutModel();
    syncTraceCanvasWidth(model);
    const maxScrollLeft = traceRestorableMaxScrollLeft(model, traceEl);
    // Engines snap scroll offsets to whole pixels (WebKit truncates, others
    // round), so only an integral target is reachable everywhere.
    const targetScrollLeft = traceScrollTransactionTarget(
        Math.round(desiredScrollLeft),
        Math.floor(maxScrollLeft)
    );
    updateVirtualRangeForScrollLeft(traceEl, targetScrollLeft);
    const projection = createVirtualProjection(model, traceEl, targetScrollLeft);
    const nextMounted = projection.ruleKeys;
    const previousMounted = virtualRuntime().mountedRuleKeys;
    /** @type {HTMLElement[]} */
    const created = [];
    clearUnmountedRuleRenderState(nextMounted);
    syncVirtualStageShells(model, projection);

    for (const stageModel of projection.stages) {
        const rowEl = stageRulesRowElement(stageModel.si);
        if (rowEl === null) throw new Error('Mounted stage is missing its rules row');
        if (rowEl.classList.contains('empty-rules-row')) continue;

        rowEl.classList.add('virtual-row');
        rowEl.setAttribute('data-virtual-row', 'stage-' + stageModel.si);
        if (stageModel.row !== null) {
            syncVirtualRowElement(stageModel.row, rowEl, projection.row, created);
        } else if (treeWrapHasDomContent(rowEl)) {
            disposePlanViewsInSubtree(rowEl);
            rowEl.replaceChildren();
        }
    }
    setTraceScrollLeft(traceEl, targetScrollLeft, maxScrollLeft, 'position');
    if (Math.abs(traceScrollLeftValue(traceEl) - targetScrollLeft) >
                VIEWPORT_ANCHOR_EPSILON) {
        throw new Error('Trace canvas width disagrees with its layout model');
    }
    virtualRuntime().mountedRuleKeys = nextMounted;
    projectMountedInfoPanelHeights(created);
    updateSearchLabelHighlights(currentSearchQuery());

    scheduleMountedRuleVisibilityChecks(
        nextMounted,
        previousMounted,
        !traceViewportInteractionActive()
    );

    updateTraceScrollbar(false);
    markVirtualRefreshComplete(traceEl);
    scheduleSearchRefresh();
}

/** @param {VirtualRowsRefreshOptions} [options] */
function refreshVirtualRows(options = {}) {
    TraceActionHover.hideTimelineHints();
    refreshVirtualRowsCoreForCommit(options);
    // This commit already covers any refresh it queued.
    virtualRowsFrame.cancel();
    syncFullscreenBackgroundInert();
}

function scheduleVirtualRowsRefresh() {
    virtualRowsFrame.schedule(refreshVirtualRows);
}

function cancelVirtualRowsRefresh() {
    virtualRowsFrame.cancel();
}

/** @param {VirtualRowsRefreshOptions} [options] */
function refreshVirtualRowsNow(options = {}) {
    virtualRowsFrame.cancel();
    refreshVirtualRows(options);
}

function onTraceVirtualScroll() {
    TraceActionHover.hideTimelineHints();
    recordTraceViewportInteraction();
    const traceEl = /** @type {HTMLElement} */ (requiredShellElement('trace-root'));
    const suppressRefresh = virtualScrollWithinRefreshSlack(traceEl);
    updateVirtualRange();
    updateTraceScrollbar(true);
    if (!suppressRefresh) scheduleVirtualRowsRefresh();
    scheduleSearchRefresh();
    scheduleVisibleRuleRenderScan();
    syncDiffMoveArrowsForTraceScroll(traceEl);
    scheduleDiffMoveArrows();
}

/**
 * @param {HTMLElement} traceEl
 * @param {boolean} changed
 */
function syncTraceScrollTransactionDiffArrows(traceEl, changed) {
    if (!changed) return;
    syncDiffMoveArrowsForTraceScroll(traceEl);
    scheduleDiffMoveArrows();
}

/**
 * @param {HTMLElement} traceEl
 * @param {number} target
 * @param {number} maxScrollLeft
 * @param {TraceScrollIntent} intent
 * @returns {boolean}
 */
function setTraceScrollLeft(traceEl, target, maxScrollLeft, intent) {
    const before = traceScrollLeftValue(traceEl);
    const next = traceScrollTransactionTarget(target, maxScrollLeft);
    const changed = Math.abs(next - before) > VIEWPORT_ANCHOR_EPSILON;
    if (changed) traceEl.scrollLeft = next;

    if (changed && intent === 'input') {
        onTraceVirtualScroll();
        return true;
    }

    if (intent === 'refresh') {
        updateVirtualRangeForScrollLeft(traceEl, traceScrollLeftValue(traceEl));
        refreshVirtualRowsNow();
    }

    syncTraceScrollTransactionDiffArrows(traceEl, changed);
    return changed;
}

function resetTraceScroll() {
    const traceEl = /** @type {HTMLElement} */ (requiredShellElement('trace-root'));
    setTraceScrollLeft(traceEl, 0, tracePhysicalMaxScrollLeft(traceEl), 'position');
    updateTraceScrollbar(false);
    traceEl.scrollTop = 0;
}

function renderTraceShell() {
    teardownTraceScrollbar();
    const traceEl = renderTraceShellProjection();
    initTraceScrollbar(/** @param {number} scrollLeft @returns {boolean} */ function(scrollLeft) {
        return setTraceScrollLeft(traceEl, scrollLeft, tracePhysicalMaxScrollLeft(traceEl), 'input');
    });
    refreshTraceScrollbarGeometry();
}

export {
    cancelVirtualRowsRefresh,
    onTraceVirtualScroll,
    refreshVirtualRowsNow,
    renderTraceShell,
    resetTraceScroll,
    scheduleVirtualRowsRefresh,
    setTraceScrollLeft
};
