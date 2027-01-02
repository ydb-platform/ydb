import { TraceStore } from './02_trace_store.js';
import { htmlEscape } from './04_core_services.js';
import {
    currentTraceStore,
    effectiveRuleOpen,
    effectiveStageOpen,
    ruleDisplayName,
    ruleKey
} from './12_trace_access.js';
import { effectiveRuleFeature, pinnedFieldRenderSignature } from './12_trace_field_preferences.js';
import { treeMaterializerForContainer } from './17_tree_runtime.js';
import { planGraphViewForContainer } from './17_plan_runtime.js';
import { disposePlanViewsInSubtree } from './17_plan_view.js';
import { planViewMode } from './17_plan_view_state.js';
import { ruleRenderSignature } from './18_rule_panel_projection.js';
import {
    activeDiffPairKey,
    activeDiffPendingWithoutResult,
    activeDiffResultForRender,
    diffSideForRule
} from './22_diff_state.js';

/** @import { RuleBodyBucket, RuleBodyRenderState } from './types/details' */
/** @import { RuleHandle, RuleRef } from './types/model' */
/** @import { TracePayloadBucket, TracePayloadViewState } from './types/runtime' */

/* Mounted render status and freshness checks, independent of scheduling. */

const LAZY_RENDER_MARGIN = 180;

/**
 * @param {string} id
 * @param {string} prefix
 * @returns {RuleRef | null}
 */
function parseRuleKeyId(id, prefix) {
    if (!id.startsWith(prefix)) return null;
    const parts = id.substring(prefix.length).split('-');
    if (parts.length !== 3) return null;

    const si = Number(parts[0]);
    const gi = Number(parts[1]);
    const ri = Number(parts[2]);
    if (!Number.isInteger(si) || !Number.isInteger(gi) || !Number.isInteger(ri)) {
        return null;
    }
    return { si, gi, ri };
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {boolean}
 */
function isRuleExpandedInLayout(si, gi, ri) {
    return effectiveStageOpen(si) &&
           effectiveRuleOpen(si, gi, ri);
}

/**
 * @param {DOMRect} rect
 * @returns {boolean}
 */
function lazyViewportRectHasBox(rect) {
    if (rect.width > 0 || rect.height > 0) return true;
    return rect.left !== rect.right || rect.top !== rect.bottom;
}

/* The trace viewport, not the window, bounds inline rule visibility. */
/** @returns {DOMRect | null} */
function lazyViewportRect() {
    const trace = document.getElementById('trace-root');
    if (trace === null) return null;
    const rect = trace.getBoundingClientRect();
    return lazyViewportRectHasBox(rect) ? rect : null;
}

/**
 * @param {Element | null} el
 * @param {DOMRect | null} [viewport]
 * @returns {boolean}
 */
function elementIntersectsLazyViewport(
    el,
    viewport = lazyViewportRect()
) {
    if (el === null || viewport === null) return false;
    const rect = el.getBoundingClientRect();
    if (!lazyViewportRectHasBox(rect)) return false;
    return rect.bottom >= viewport.top - LAZY_RENDER_MARGIN &&
           rect.top <= viewport.bottom + LAZY_RENDER_MARGIN &&
           rect.right >= viewport.left - LAZY_RENDER_MARGIN &&
           rect.left <= viewport.right + LAZY_RENDER_MARGIN;
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {boolean}
 */
function mountedRuleTreeIsEmpty(si, gi, ri) {
    const container = document.getElementById('tree-' + ruleKey(si, gi, ri));
    const state = ruleBodyRenderState(container);
    return state === 'empty' ||
        state === 'render-queued' ||
        state === 'payload-pending';
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {TracePayloadViewState['state']}
 */
function currentRulePayloadState(si, gi, ri) {
    const store = currentTraceStore();
    const rule = TraceStore.rule(store, si, gi, ri);
    /** @type {RuleBodyBucket} */
    const bucket = rule.type === 'text' ? 'text' : 'trees';
    return TraceStore.payloadState(store, bucket, rule.handle).state;
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {string} query
 * @returns {boolean}
 */
function plainRuleTreeRenderNeeded(si, gi, ri, query) {
    const container = document.getElementById('tree-' + ruleKey(si, gi, ri));
    const prev = ruleRenderSignature(container);
    if (!prev) return true;
    if (mountedRuleTreeIsEmpty(si, gi, ri)) return true;
    if (treeSessionRenderNeeded(container, { si, gi, ri })) return true;
    if (prev.kind !== 'plain-tree') return true;

    return prev.query !== query ||
           prev.showFields !== effectiveRuleFeature(si, gi, ri, 'fields') ||
           prev.showPinned !== effectiveRuleFeature(si, gi, ri, 'pinned') ||
           prev.pinnedFields !== pinnedFieldRenderSignature() ||
           prev.payloadState !== currentRulePayloadState(si, gi, ri);
}

/**
 * @param {HTMLElement | null} container
 * @param {RuleRef} ref
 * @returns {boolean}
 */
function treeSessionRenderNeeded(container, ref) {
    const mode = planViewMode(ref);
    if (container?.dataset.planMode !== undefined && container.dataset.planMode !== mode) return true;
    const graph = planGraphViewForContainer(container);
    if (graph) return mode !== 'graph';
    const state = treeMaterializerForContainer(container)?.state;
    return state !== undefined && (mode !== 'tree' || state.rowModel.sessionVersion !== state.session.version);
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {string} query
 * @param {boolean} force
 * @returns {boolean}
 */
function ruleTreeRenderNeeded(si, gi, ri, query, force) {
    if (force) return true;

    const container = document.getElementById('tree-' + ruleKey(si, gi, ri));
    const prev = ruleRenderSignature(container);
    if (!prev) return true;
    if (mountedRuleTreeIsEmpty(si, gi, ri)) return true;
    if (treeSessionRenderNeeded(container, { si, gi, ri })) return true;

    const showFields = effectiveRuleFeature(si, gi, ri, 'fields');
    const showPinned = effectiveRuleFeature(si, gi, ri, 'pinned');

    const diffSide = diffSideForRule(si, gi, ri);
    if (diffSide && activeDiffPendingWithoutResult()) {
        return plainRuleTreeRenderNeeded(si, gi, ri, query);
    }
    if (diffSide) {
        return prev.kind !== 'diff-tree' ||
               prev.query !== query ||
               prev.diffSide !== diffSide ||
               prev.diffPair !== activeDiffPairKey() ||
               prev.diffResult !== activeDiffResultForRender() ||
               prev.showFields !== showFields ||
               prev.showPinned !== showPinned ||
               prev.pinnedFields !== pinnedFieldRenderSignature();
    }

    if (prev.kind !== 'plain-tree') return true;
    return prev.query !== query ||
           prev.showFields !== showFields ||
           prev.showPinned !== showPinned ||
           prev.pinnedFields !== pinnedFieldRenderSignature() ||
           prev.payloadState !== currentRulePayloadState(si, gi, ri);
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 */
function clearRuleTreePending(si, gi, ri) {
    const key = ruleKey(si, gi, ri);
    const container = document.getElementById('tree-' + key);
    if (!container) return;
    container.classList.remove('render-pending');
}

/**
 * @param {HTMLElement} container
 * @param {string} reason
 * @returns {boolean}
 */
function renderRuleTreeLoadingPlaceholder(container, reason) {
    if (ruleBodyContainerHasContent(container)) return false;
    container.classList.add('render-pending');
    container.innerHTML =
        '<div class="tree-loading" data-render-state="queued"' +
        ' data-render-reason="' + htmlEscape(reason) + '"' +
        ' aria-hidden="true"></div>';
    return true;
}

/**
 * @param {HTMLElement} container
 * @returns {boolean}
 */
function ruleBodyContainerHasContent(container) {
    return container.firstChild !== null;
}

/**
 * @param {HTMLElement | null} container
 * @returns {RuleBodyRenderState}
 */
function ruleBodyRenderState(container) {
    if (!container || !ruleBodyContainerHasContent(container)) return 'empty';

    if (container.querySelector('.payload-error[data-payload-state="failed"]')) {
        return 'payload-failed';
    }
    if (container.querySelector('.tree-loading[data-payload-state="pending"]')) {
        return 'payload-pending';
    }
    if (container.querySelector('.tree-loading[data-render-state="queued"]')) {
        return 'render-queued';
    }

    return 'rendered';
}

/**
 * @param {HTMLElement} container
 * @param {RuleHandle} ruleHandle
 */
function renderPayloadPending(container, ruleHandle) {
    // Replacing a mounted plan view must release its listeners and registry entry.
    disposePlanViewsInSubtree(container);
    container.classList.add('render-pending');
    container.innerHTML =
        '<div class="tree-loading" data-payload-state="pending"' +
        ' data-rule-handle="' + htmlEscape(ruleHandle) + '"' +
        ' aria-hidden="true"></div>';
}

/**
 * @param {TracePayloadBucket} bucket
 * @returns {string}
 */
function payloadHandleKeyForBucket(bucket) {
    return bucket === 'trees' ? 'tree' : bucket;
}

/**
 * @param {HTMLElement} container
 * @param {RuleRef} ref
 * @param {TracePayloadBucket} bucket
 * @param {RuleHandle} ruleHandle
 * @param {Error} error
 */
function renderPayloadFailure(container, ref, bucket, ruleHandle, error) {
    const payloadHandle = ruleHandle + '/' + payloadHandleKeyForBucket(bucket);
    disposePlanViewsInSubtree(container);
    container.classList.remove('render-pending');
    container.innerHTML =
        '<div class="payload-error" role="alert" data-payload-state="failed"' +
        ' data-rule-handle="' + htmlEscape(ruleHandle) + '"' +
        ' data-payload-handle="' + htmlEscape(payloadHandle) + '">' +
        '<div class="payload-error-title">Unable to render payload</div>' +
        '<div class="payload-error-rule">' + htmlEscape(ruleDisplayName(ref)) + '</div>' +
        '<div class="payload-error-detail">' + htmlEscape(error.message) + '</div>' +
        '<div class="payload-error-context">' + htmlEscape(payloadHandle) + '</div>' +
        '</div>';
}

export {
    clearRuleTreePending,
    currentRulePayloadState,
    elementIntersectsLazyViewport,
    lazyViewportRect,
    isRuleExpandedInLayout,
    mountedRuleTreeIsEmpty,
    parseRuleKeyId,
    plainRuleTreeRenderNeeded,
    renderPayloadFailure,
    renderPayloadPending,
    renderRuleTreeLoadingPlaceholder,
    ruleBodyRenderState,
    ruleTreeRenderNeeded
};
