import {
    traceBrowserStorage,
    traceStorageGet,
    traceStorageSet,
    tryReleasePointerCapture,
    trySetPointerCapture
} from './04_core_services.js';
import { InfoTargetController } from './09_info_target_controller.js';
import { claimPointerDrag, pointerDragActive } from './11_pointer_drag.js';
import { createFrameSlot, createRuntimeOwner } from './12_runtime_jobs.js';
import { activeTraceRuntime } from './12_runtime.js';
import { ViewSessionStore } from './12_view_sessions.js';
import { ruleKey } from './12_trace_access.js';
import {
    clampRuleWidthForLayout,
    preferredRuleWidth,
    RULE_WIDTH_DEFAULT,
    RULE_WIDTH_MIN,
    RULE_WIDTH_STORAGE_KEY,
    setPreferredRuleWidth
} from './12_trace_field_preferences.js';
import {
    clampRuleWidth,
    COMPACT_RULE_MIN,
    RULE_GAP_WIDTH,
    STAGE_GAP_WIDTH,
    STAGE_ROW_FRAME_WIDTH,
    VIEWPORT_ANCHOR_EPSILON
} from './12_trace_geometry.js';
import { rebuildTraceLayoutModel, ruleLayoutInterval } from './13_layout_model.js';
import { invalidateTraceLayout } from './13_layout_updates.js';
import {
    syncTraceCanvasWidth,
    traceRestorableMaxScrollLeft,
    traceScrollLeftValue,
    updateVirtualRangeForScrollLeft
} from './14_virtual_scroll_projection.js';
import { refreshVirtualRowsNow, setTraceScrollLeft } from './14_virtual_update.js';
import {
    cancelTraceWheelGlide,
    viewportPointFromScreenInterval,
    viewportPointScrollLeft,
    withLayoutViewportStability
} from './15_trace_viewport_anchor.js';
import { refreshVisiblePlanViews } from './17_plan_view.js';
import { scheduleVisibleRuleRenderScan } from './18_rule_render_scheduler.js';
import { parseRuleKeyId } from './18_rule_render_status.js';
import { scheduleDiffMoveArrows } from './22_diff_view_arrows.js';
import { refreshTraceScrollbarGeometry } from './26_trace_scrollbar.js';

/** @import { TraceLayoutModel } from './types/layout' */
/** @import { RuleResizeAnchorContext, RuleResizeDrag, RuleResizeLogicalAnchor } from './types/runtime' */
/** @import { RuleResizeRuntimeState, RuleResizeTarget, ViewSessionScopePolicy } from './types/runtime' */

/* ═════════════════════════════════════════════════════════════
   Rule width preference projection and rule-resize drag
   ═════════════════════════════════════════════════════════════ */

const RuleResizeRuntime = createRuntimeOwner(
    /** @returns {RuleResizeRuntimeState} */ () => ({ ruleResizeDrag: null })
);
const ruleResizeFrame = createFrameSlot('rule-resize-frame');

/** @returns {RuleResizeRuntimeState} */
function ruleResizeRuntime() {
    return RuleResizeRuntime.read();
}

/** @returns {number} */
function loadPreferredRuleWidth() {
    const saved = traceStorageGet(
        traceBrowserStorage('localStorage'),
        RULE_WIDTH_STORAGE_KEY
    );
    if (saved === null || saved.trim() === '') return RULE_WIDTH_DEFAULT;
    const width = Number(saved);
    return Number.isFinite(width)
        ? clampRuleWidthForLayout(width)
        : RULE_WIDTH_DEFAULT;
}

// A review can suggest how many examples to show at once. Keep the hint
// local to that entry and defer to a reader's explicit column resize.
const reviewWidths = ViewSessionStore.createTraceScope('review-columns', /** @type {ViewSessionScopePolicy<{ columns: number }>} */ ({
    clone: value => ({ ...value })
}));

/** @param {number} columns */
function seedReviewColumns(columns) {
    reviewWidths.set(activeTraceRuntime().traceIds, { columns });
}

/**
 * @param {HTMLElement} traceEl
 * @returns {number}
 */
function projectedRuleWidth(traceEl) {
    const preferred = preferredRuleWidth();
    const active = activeTraceRuntime();
    // A standalone plan or comparison can use the whole row. Size for
    // both steps even when one is folded, so opening it never moves its peer.
    if (active.kind === 'loaded') {
        const { stages, ruleLocations } = active.store;
        const count = ruleLocations.length;
        const requested = count > 1 && preferred === RULE_WIDTH_DEFAULT ? reviewWidths.get(active.traceIds)?.columns : undefined;
        if (requested) {
            const inset = parseFloat(window.getComputedStyle(traceEl).getPropertyValue('--trace-inline-padding')) || 0;
            const available = traceEl.clientWidth - inset * (count === requested ? 2 : 1);
            // Budget a separate stage for every visible column. A shared
            // heading costs a few pixels less, even when scrolled midway.
            const frame = 2 * STAGE_ROW_FRAME_WIDTH + STAGE_GAP_WIDTH;
            const capacity = Math.floor(available / (RULE_WIDTH_MIN + frame));
            const columns = Math.max(1, Math.min(requested, capacity));
            return clampRuleWidth(Math.floor(available / columns) - frame, traceEl);
        }
        if ((count === 1 || (count === 2 && preferred === RULE_WIDTH_DEFAULT)) &&
                stages.length <= count && stages.every(stage => stage.groups.length)) {
            const inset = parseFloat(window.getComputedStyle(traceEl).getPropertyValue('--trace-inline-padding')) || 0;
            const chrome = 2 * inset + stages.length * (2 * STAGE_ROW_FRAME_WIDTH + STAGE_GAP_WIDTH) +
                (count - stages.length) * RULE_GAP_WIDTH;
            const fit = Math.floor((traceEl.clientWidth - chrome) / count);
            // A single plan has no neighbour to resize against. The stored
            // preference and drag limits only apply to multi-step timelines.
            if (count === 1) return Math.max(COMPACT_RULE_MIN, fit);
            return clampRuleWidth(Math.max(preferred, fit), traceEl);
        }
    }
    return clampRuleWidth(preferred, traceEl);
}

/**
 * @param {HTMLElement} traceEl
 * @returns {number}
 */
function applyPreferredRuleWidth(traceEl) {
    const width = projectedRuleWidth(traceEl);
    const active = activeTraceRuntime();
    traceEl.classList.toggle('single-plan', active.kind === 'loaded' &&
        active.store.ruleLocations.length === 1 && active.store.stages.length === 1);
    invalidateTraceLayout();
    document.documentElement.style.setProperty('--rule-width', width + 'px');
    return width;
}

/** @param {number} width */
function saveRuleWidth(width) {
    traceStorageSet(
        traceBrowserStorage('localStorage'),
        RULE_WIDTH_STORAGE_KEY,
        String(width)
    );
}

/**
 * @param {EventTarget | null} target
 * @returns {RuleResizeTarget | null}
 */
function ruleResizeTarget(target) {
    if (target === null) return null;

    const handle = /** @type {HTMLElement | null} */ ((/** @type {Element} */ (target)).closest('.rule-resize-handle'));
    if (handle === null) return null;

    const cell = /** @type {HTMLElement | null} */ (handle.closest('.rule-cell.expanded'));
    if (cell === null || cell.classList.contains('fullscreen-rule')) return null;

    const traceEl = /** @type {HTMLElement | null} */ (cell.closest('.trace'));
    if (traceEl === null) {
        throw new Error('Expanded rule resize handle is outside the trace viewport');
    }

    const ref = parseRuleKeyId(cell.id, 'rule-');
    if (ref === null) {
        throw new Error('Expanded rule resize cell has an invalid generated ID');
    }
    const interval = ruleLayoutInterval(ref.si, ref.gi, ref.ri);
    if (interval === null) {
        throw new Error('Expanded resize rule is absent from the trace layout');
    }
    return { handle, cell, traceEl, ref, interval };
}

/*
 * Measure the rule's live cell, never the drag's own element: virtualization or
 * reconciliation may have detached that before the drag commits. An unmounted
 * rule falls back to the generic viewport anchor.
 */

/**
 * @param {RuleResizeAnchorContext} context
 * @returns {RuleResizeLogicalAnchor | null}
 */
function captureRuleResizeLogicalAnchor(context) {
    const ref = context.ref;
    const cell = document.getElementById('rule-' + ruleKey(ref.si, ref.gi, ref.ri));
    if (cell === null || !context.traceEl.contains(cell)) return null;
    const cellRect = cell.getBoundingClientRect();
    if (cellRect.width <= VIEWPORT_ANCHOR_EPSILON) return null;
    return {
        si: ref.si,
        gi: ref.gi,
        ri: ref.ri,
        ...viewportPointFromScreenInterval(
            cellRect.left - context.traceEl.getBoundingClientRect().left,
            cellRect.width
        )
    };
}

/**
 * @param {RuleResizeLogicalAnchor} anchor
 * @param {TraceLayoutModel} model
 * @param {HTMLElement} traceEl
 * @returns {number}
 */
function ruleResizeAnchorScrollLeft(anchor, model, traceEl) {
    const interval = model.rules.get(ruleKey(anchor.si, anchor.gi, anchor.ri));
    if (interval === undefined) {
        throw new Error('Resized rule is absent from the rebuilt trace layout');
    }

    const desired = viewportPointScrollLeft(anchor, interval);
    return Math.max(
        0,
        Math.min(traceRestorableMaxScrollLeft(model, traceEl), desired)
    );
}

/**
 * @param {RuleResizeLogicalAnchor} anchor
 * @param {TraceLayoutModel} model
 * @param {HTMLElement} traceEl
 * @returns {number}
 */
function refineRuleResizeAnchorFromDom(anchor, model, traceEl) {
    const domEl = document.getElementById(
        'rule-' + ruleKey(anchor.si, anchor.gi, anchor.ri)
    );
    if (domEl === null) {
        throw new Error('Resized rule was not mounted at its restored viewport position');
    }

    const traceRect = traceEl.getBoundingClientRect();
    const rect = domEl.getBoundingClientRect();
    if (rect.width <= VIEWPORT_ANCHOR_EPSILON) {
        throw new Error('Mounted resized rule has no measurable width');
    }
    const actualPointX =
        rect.left - traceRect.left + anchor.pointRatio * rect.width;
    const desired = Math.max(
        0,
        Math.min(
            traceRestorableMaxScrollLeft(model, traceEl),
            traceScrollLeftValue(traceEl) + actualPointX - anchor.viewportX
        )
    );

    setTraceScrollLeft(
        traceEl,
        desired,
        traceRestorableMaxScrollLeft(model, traceEl),
        'position'
    );
    const restored = traceScrollLeftValue(traceEl);
    updateVirtualRangeForScrollLeft(traceEl, restored);
    return restored;
}

/** @returns {{ readonly guideEl: HTMLDivElement; readonly guideLabelEl: HTMLSpanElement }} */
function createRuleResizeGuide() {
    const guideEl = document.createElement('div');
    guideEl.className = 'rule-resize-guide';
    guideEl.setAttribute('aria-hidden', 'true');

    const guideLabelEl = document.createElement('span');
    guideLabelEl.className = 'rule-resize-guide-label';
    guideEl.appendChild(guideLabelEl);
    document.body.appendChild(guideEl);
    return { guideEl, guideLabelEl };
}

/**
 * @param {RuleResizeDrag} drag
 * @param {number} width
 */
function updateRuleResizeGuide(drag, width) {
    const left = drag.anchorClientLeft + width;
    drag.guideEl.style.top = Math.max(0, drag.guideTop) + 'px';
    drag.guideEl.style.height = Math.max(24, drag.guideHeight) + 'px';
    drag.guideEl.style.transform =
        'translate3d(' + (Math.round(left * 10) / 10) + 'px, 0, 0)';
    drag.guideLabelEl.textContent = Math.round(width) + 'px';
}

/**
 * @param {RuleResizeDrag} drag
 * @param {number} width
 */
function scheduleRuleResizeFrame(drag, width) {
    drag.pendingWidth = clampRuleWidth(width, drag.traceEl);
    ruleResizeFrame.schedule(function runScheduledRuleResizeFrame() {
        if (ruleResizeRuntime().ruleResizeDrag === drag) {
            updateRuleResizeGuide(drag, drag.pendingWidth);
        }
    });
}

function removeRuleResizeListeners() {
    window.removeEventListener('pointermove', updateRuleResize);
    window.removeEventListener('pointerup', finishRuleResize);
    window.removeEventListener('pointercancel', cancelRuleResize);
    window.removeEventListener('lostpointercapture', cancelRuleResize);
}

/**
 * @param {number} [pointerId]
 * @returns {RuleResizeDrag | null}
 */
function takeRuleResizeDrag(pointerId) {
    const runtime = ruleResizeRuntime();
    const drag = runtime.ruleResizeDrag;
    if (drag === null || (pointerId !== undefined && pointerId !== drag.pointerId)) {
        return null;
    }

    runtime.ruleResizeDrag = null;
    drag.release();
    ruleResizeFrame.cancel();
    removeRuleResizeListeners();
    tryReleasePointerCapture(drag.handle, drag.pointerId);
    drag.guideEl.remove();
    document.body.classList.remove('rule-resizing');
    return drag;
}

/** @param {PointerEvent} ev */
function startRuleResize(ev) {
    if (ev.button !== 0) return;
    if (pointerDragActive()) return;

    const target = ruleResizeTarget(ev.target);
    if (target === null) return;

    ev.preventDefault();
    ev.stopPropagation();
    cancelTraceWheelGlide();

    const cellRect = target.cell.getBoundingClientRect();
    const traceRect = target.traceEl.getBoundingClientRect();
    const guide = createRuleResizeGuide();
    /** @type {RuleResizeDrag} */
    const drag = {
        ...claimPointerDrag('rule-resize', () => { takeRuleResizeDrag(); }),
        ...target,
        pointerId: ev.pointerId,
        startX: ev.clientX,
        startWidth: cellRect.width,
        pendingWidth: clampRuleWidth(cellRect.width, target.traceEl),
        anchorClientLeft: cellRect.left,
        guideEl: guide.guideEl,
        guideLabelEl: guide.guideLabelEl,
        guideTop: traceRect.top,
        guideHeight: traceRect.height
    };
    ruleResizeRuntime().ruleResizeDrag = drag;

    document.body.classList.add('rule-resizing');
    updateRuleResizeGuide(drag, drag.pendingWidth);
    trySetPointerCapture(target.handle, ev.pointerId);

    window.addEventListener('pointermove', updateRuleResize);
    window.addEventListener('pointerup', finishRuleResize);
    window.addEventListener('pointercancel', cancelRuleResize);
    // Capture loss on an evicted handle is delivered to the document.
    window.addEventListener('lostpointercapture', cancelRuleResize);
}

/** @param {PointerEvent} ev */
function updateRuleResize(ev) {
    const drag = ruleResizeRuntime().ruleResizeDrag;
    if (drag === null || ev.pointerId !== drag.pointerId) return;

    ev.preventDefault();
    scheduleRuleResizeFrame(drag, drag.startWidth + ev.clientX - drag.startX);
}

/**
 * @param {RuleResizeAnchorContext} context
 * @param {number} requestedWidth
 */
function commitRuleResizeWidth(context, requestedWidth) {
    cancelTraceWheelGlide();
    const anchor = captureRuleResizeLogicalAnchor(context);
    if (anchor === null) {
        withLayoutViewportStability(function() {
            setPreferredRuleWidth(requestedWidth);
            applyPreferredRuleWidth(context.traceEl);
        });
        saveRuleWidth(preferredRuleWidth());
    } else {
        setPreferredRuleWidth(requestedWidth);
        applyPreferredRuleWidth(context.traceEl);

        const model = rebuildTraceLayoutModel();
        syncTraceCanvasWidth(model);
        const desiredScrollLeft = ruleResizeAnchorScrollLeft(anchor, model, context.traceEl);
        saveRuleWidth(preferredRuleWidth());

        refreshVirtualRowsNow({ desiredScrollLeft });
        const refinedScrollLeft = refineRuleResizeAnchorFromDom(
            anchor,
            model,
            context.traceEl
        );
        if (Math.abs(refinedScrollLeft - desiredScrollLeft) > VIEWPORT_ANCHOR_EPSILON) {
            refreshVirtualRowsNow({ desiredScrollLeft: refinedScrollLeft });
        }
    }

    refreshTraceScrollbarGeometry();
    scheduleVisibleRuleRenderScan();
    refreshVisiblePlanViews();
    InfoTargetController.syncInfoControls(context.traceEl);
    scheduleDiffMoveArrows();
}

/** @param {PointerEvent} ev */
function finishRuleResize(ev) {
    const drag = takeRuleResizeDrag(ev.pointerId);
    if (drag === null || !drag.traceEl.isConnected) return;
    commitRuleResizeWidth(drag, drag.pendingWidth);
}

/** @param {PointerEvent} ev */
function cancelRuleResize(ev) {
    takeRuleResizeDrag(ev.pointerId);
}

/** @param {MouseEvent} ev */
function resetRuleWidth(ev) {
    const target = ruleResizeTarget(ev.target);
    if (target === null) return;

    ev.preventDefault();
    ev.stopPropagation();
    takeRuleResizeDrag();
    commitRuleResizeWidth(target, RULE_WIDTH_DEFAULT);
}

/**
 * @param {Document} target
 * @param {HTMLElement} traceEl
 * @returns {() => void}
 */
function bindRuleResizeEvents(target, traceEl) {
    setPreferredRuleWidth(loadPreferredRuleWidth());
    applyPreferredRuleWidth(traceEl);
    target.addEventListener('pointerdown', startRuleResize);
    target.addEventListener('dblclick', resetRuleWidth);

    return function disposeRuleResizeEvents() {
        target.removeEventListener('pointerdown', startRuleResize);
        target.removeEventListener('dblclick', resetRuleWidth);
        takeRuleResizeDrag();
    };
}

export {
    RuleResizeRuntime,
    applyPreferredRuleWidth,
    bindRuleResizeEvents,
    projectedRuleWidth,
    seedReviewColumns,
    takeRuleResizeDrag
};
