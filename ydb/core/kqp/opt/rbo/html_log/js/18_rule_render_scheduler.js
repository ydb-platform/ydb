import { currentTraceGeneration } from './12_runtime.js';
import { createFrameSlot, runtimeJobCurrent } from './12_runtime_jobs.js';
import { groupCount, groupRuleCount, ruleKey, validRuleRef } from './12_trace_access.js';
import { ownedRuleRef, virtualRuntime } from './14_projection_state.js';
import { rulePanelLazyRuntime } from './18_rule_panel_state.js';
import { renderPlainRuleTree } from './18_rule_payload_render.js';
import {
    clearRuleTreePending,
    elementIntersectsLazyViewport,
    isRuleExpandedInLayout,
    mountedRuleTreeIsEmpty,
    plainRuleTreeRenderNeeded,
    renderRuleTreeLoadingPlaceholder,
    ruleBodyRenderState,
    ruleTreeRenderNeeded
} from './18_rule_render_status.js';
import { requestRuleInfoRenderIfVisible } from './18_rule_ui_info.js';
import { rerenderFullscreenRuleIfActive } from './19_fullscreen_overlay.js';
import { currentSearchQuery } from './21_runtime_search.js';
import { scheduleSearchRefresh } from './21_search_results.js';
import { activeDiffResultForRender, diffSideForRule } from './22_diff_state.js';
import { renderDiffRuleTree } from './22_diff_view_projection.js';

/** @import { EnsureRuleBodyOptions, EnsureRuleBodyResult, RuleRenderJob } from './types/details' */
/** @import { RuleRef } from './types/model' */

/* Viewport-aware rule render scheduling. */

const ruleRenderQueueFrame = createFrameSlot('lazy-rule-render-queue', {
    onDiscard: function() {
        if (rulePanelLazyRuntime().ruleRenderQueue.length > 0) scheduleRuleRenderQueue();
    }
});
const visibleRuleCheckFrame = createFrameSlot('visible-rule-checks');
const visibleRuleScanFrame = createFrameSlot('visible-rule-render-scan');

function cancelLazyRenderFrames() {
    ruleRenderQueueFrame.cancel();
    visibleRuleScanFrame.cancel();
    visibleRuleCheckFrame.cancel();
}

const RULE_RENDER_BUDGET_MS = 12;
const RULE_SCROLL_INLINE_RENDER_BUDGET_MS = 6;

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 */
function markRuleTreePending(si, gi, ri) {
    const container = document.getElementById('tree-' + ruleKey(si, gi, ri));
    if (container) {
        renderRuleTreeLoadingPlaceholder(container, 'lazy');
    }
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {string} reason
 * @param {boolean} [visible]
 * @returns {boolean}
 */
function showVisibleRuleTreePendingIfEmpty(si, gi, ri, reason, visible) {
    const result = ensureVisibleExpandedRuleBody(si, gi, ri, {
        render: false,
        reason,
        visible
    });
    return result.placeholder;
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {string} query
 * @param {boolean} force
 */
function queueRuleTreeRender(si, gi, ri, query, force) {
    if (!validRuleRef(si, gi, ri)) return;
    if (!isRuleExpandedInLayout(si, gi, ri)) return;
    if (!ruleTreeRenderNeeded(si, gi, ri, query, force)) {
        requestRuleInfoRenderIfVisible(si, gi, ri);
        return;
    }

    markRuleTreePending(si, gi, ri);

    const runtime = rulePanelLazyRuntime();
    const key = ruleKey(si, gi, ri);
    const existing = runtime.queuedRuleRenders[key];
    if (existing) {
        existing.force = existing.force || force;
        existing.traceGeneration = currentTraceGeneration();
        scheduleRuleRenderQueue();
        return;
    }

    /** @type {RuleRenderJob} */
    const job = {
        key,
        si,
        gi,
        ri,
        force,
        traceGeneration: currentTraceGeneration()
    };
    runtime.queuedRuleRenders[key] = job;
    runtime.ruleRenderQueue.push(job);
    scheduleRuleRenderQueue();
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {string} query
 * @param {boolean} force
 * @returns {boolean}
 */
function renderRuleTreeImmediatelyIfMounted(si, gi, ri, query, force) {
    if (!validRuleRef(si, gi, ri)) return false;
    if (!isRuleExpandedInLayout(si, gi, ri)) return false;
    const key = ruleKey(si, gi, ri);
    const container = document.getElementById('tree-' + key);
    if (!container) return false;

    if (ruleTreeRenderNeeded(si, gi, ri, query, force)) {
        rerenderRuleTree(si, gi, ri, query, force);
    }
    requestRuleInfoRenderIfVisible(si, gi, ri);
    return true;
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {string} query
 * @param {boolean} [visible]
 * @returns {boolean}
 */
function renderVisibleEmptyRuleTreeImmediately(si, gi, ri, query, visible) {
    if (!mountedRuleTreeIsEmpty(si, gi, ri)) return false;
    const result = ensureVisibleExpandedRuleBody(si, gi, ri, {
        query: query,
        render: true,
        placeholder: false,
        reason: 'inline-visible',
        visible
    });
    return result.rendered;
}

function scheduleRuleRenderQueue() {
    ruleRenderQueueFrame.schedule(runRuleRenderQueue);
}
function runRuleRenderQueue() {
    const runtime = rulePanelLazyRuntime();

    const start = Date.now();
    let renderedAny = false;
    while (runtime.ruleRenderQueue.length > 0 &&
           (!renderedAny || Date.now() - start < RULE_RENDER_BUDGET_MS)) {
        const job = runtime.ruleRenderQueue[0];
        runtime.ruleRenderQueue.splice(0, 1);
        delete runtime.queuedRuleRenders[job.key];

        if (!runtimeJobCurrent(job) || !validRuleRef(job.si, job.gi, job.ri)) {
            continue;
        }

        if (!isRuleExpandedInLayout(job.si, job.gi, job.ri)) {
            clearRuleTreePending(job.si, job.gi, job.ri);
            continue;
        }

        const cell = document.getElementById('rule-' + job.key);
        if (!elementIntersectsLazyViewport(cell)) {
            clearRuleTreePending(job.si, job.gi, job.ri);
            continue;
        }

        const query = currentSearchQuery();
        if (!ruleTreeRenderNeeded(job.si, job.gi, job.ri, query, job.force)) {
            clearRuleTreePending(job.si, job.gi, job.ri);
            requestRuleInfoRenderIfVisible(job.si, job.gi, job.ri);
            continue;
        }

        rerenderRuleTree(job.si, job.gi, job.ri, query, job.force);
        requestRuleInfoRenderIfVisible(job.si, job.gi, job.ri);
        renderedAny = true;
    }

    if (runtime.ruleRenderQueue.length > 0) scheduleRuleRenderQueue();
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {string} query
 * @param {boolean} force
 */
function requestRuleTreeRenderIfVisible(si, gi, ri, query, force) {
    if (!validRuleRef(si, gi, ri)) return;
    if (!isRuleExpandedInLayout(si, gi, ri)) return;
    if (!ruleTreeRenderNeeded(si, gi, ri, query, force)) {
        requestRuleInfoRenderIfVisible(si, gi, ri);
        return;
    }

    const key = ruleKey(si, gi, ri);
    const container = document.getElementById('tree-' + key);
    const cell = document.getElementById('rule-' + key);
    if (!container || !cell) return;

    if (!elementIntersectsLazyViewport(cell)) {
        return;
    }

    queueRuleTreeRender(si, gi, ri, query, force);
}

/**
 * @param {string} query
 * @param {boolean} force
 */
function requestVisibleRuleRenders(query, force) {
    // Only mounted rule cells can intersect the lazy viewport, so scanning
    // the mounted key set instead of every rule keeps this O(mounted).
    for (const key of virtualRuntime().mountedRuleKeys) {
        const ref = ownedRuleRef(key);
        requestRuleTreeRenderIfVisible(ref.si, ref.gi, ref.ri, query, force);
    }
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 */
function scheduleRuleVisibilityCheck(si, gi, ri) {
    if (!validRuleRef(si, gi, ri)) return;
    const runtime = rulePanelLazyRuntime();
    const key = ruleKey(si, gi, ri);
    runtime.pendingVisibleRuleChecks[key] = {
        si,
        gi,
        ri,
        traceGeneration: currentTraceGeneration()
    };

    visibleRuleCheckFrame.schedule(runPendingRuleVisibilityChecks);
}

function runPendingRuleVisibilityChecks() {
    const runtime = rulePanelLazyRuntime();

    const pending = runtime.pendingVisibleRuleChecks;
    runtime.pendingVisibleRuleChecks = Object.create(null);

    for (const key of Object.keys(pending)) {
        const ref = pending[key];
        if (!runtimeJobCurrent(ref) || !validRuleRef(ref.si, ref.gi, ref.ri)) continue;
        requestRuleTreeRenderIfVisible(
            ref.si,
            ref.gi,
            ref.ri,
            currentSearchQuery(),
            false
        );
        requestRuleInfoRenderIfVisible(ref.si, ref.gi, ref.ri);
    }
}

/** @param {number} si */
function scheduleStageRuleVisibilityChecks(si) {
    for (let gi = 0; gi < groupCount(si); gi++) {
        for (let ri = 0; ri < groupRuleCount(si, gi); ri++) {
            if (isRuleExpandedInLayout(si, gi, ri)) {
                scheduleRuleVisibilityCheck(si, gi, ri);
            }
        }
    }
}

function scheduleVisibleRuleRenderScan() {
    visibleRuleScanFrame.schedule(function runScheduledVisibleRuleRenderScan() {
        requestVisibleRuleRenders(currentSearchQuery(), false);
    });
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {EnsureRuleBodyOptions} [options]
 * @returns {EnsureRuleBodyResult}
 */
function ensureVisibleExpandedRuleBody(
    si,
    gi,
    ri,
    options = {}
) {
    /** @type {EnsureRuleBodyResult} */
    const result = { rendered: false, placeholder: false };
    if (!validRuleRef(si, gi, ri) || !isRuleExpandedInLayout(si, gi, ri)) return result;
    const key = ruleKey(si, gi, ri);
    const container = document.getElementById('tree-' + key);
    const cell = document.getElementById('rule-' + key);
    if (!container || !cell) return result;
    if (!(options.visible ?? elementIntersectsLazyViewport(cell))) return result;

    let state = ruleBodyRenderState(container);
    const query = options.query ?? currentSearchQuery();
    if ((state === 'empty' ||
            state === 'render-queued' ||
            state === 'payload-pending') &&
            options.render !== false &&
            ruleTreeRenderNeeded(si, gi, ri, query, options.force ?? false)) {
        result.rendered = renderRuleTreeImmediatelyIfMounted(
            si, gi, ri, query, options.force ?? false
        );
        state = ruleBodyRenderState(container);
    }

    if (state === 'empty' && options.placeholder !== false) {
        result.placeholder = renderRuleTreeLoadingPlaceholder(
            container,
            options.reason ?? 'visible'
        );
    }

    return result;
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {string} query
 * @param {boolean} force
 */
function rerenderRuleTree(si, gi, ri, query, force) {
    const ruleKeyValue = ruleKey(si, gi, ri);
    const container = document.getElementById('tree-' + ruleKeyValue);
    if (!container) {
        clearRuleTreePending(si, gi, ri);
        return;
    }
    clearRuleTreePending(si, gi, ri);

    const diffSide = diffSideForRule(si, gi, ri);
    if (diffSide) {
        renderDiffRuleTree({ si: si, gi: gi, ri: ri }, diffSide, activeDiffResultForRender());
        return;
    }

    if (!force && !plainRuleTreeRenderNeeded(si, gi, ri, query)) {
        return;
    }

    renderPlainRuleTree({ si: si, gi: gi, ri: ri }, query);
}

/** @param {RuleRef} ref */
function onRulePayloadSettled(ref) {
    requestRuleTreeRenderIfVisible(ref.si, ref.gi, ref.ri, currentSearchQuery(), false);
    requestRuleInfoRenderIfVisible(ref.si, ref.gi, ref.ri);
    rerenderFullscreenRuleIfActive(ref.si, ref.gi, ref.ri);
    scheduleSearchRefresh();
}

export {
    RULE_SCROLL_INLINE_RENDER_BUDGET_MS,
    cancelLazyRenderFrames,
    ensureVisibleExpandedRuleBody,
    onRulePayloadSettled,
    renderRuleTreeImmediatelyIfMounted,
    renderVisibleEmptyRuleTreeImmediately,
    requestRuleTreeRenderIfVisible,
    requestVisibleRuleRenders,
    scheduleRuleVisibilityCheck,
    scheduleStageRuleVisibilityChecks,
    scheduleVisibleRuleRenderScan,
    showVisibleRuleTreePendingIfEmpty
};
