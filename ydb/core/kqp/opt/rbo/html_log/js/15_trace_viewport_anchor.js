import { ruleKey } from './12_trace_access.js';
import { VIEWPORT_ANCHOR_EPSILON } from './12_trace_geometry.js';
import { getTraceLayoutModel, rebuildTraceLayoutModel, ruleLayoutInterval } from './13_layout_model.js';
import { captureMountedRulePanes } from './14_rule_session_panes.js';
import { traceRestorableMaxScrollLeft } from './14_virtual_scroll_projection.js';
import { refreshVirtualRowsNow, setTraceScrollLeft } from './14_virtual_update.js';
import { requiredShellElement } from './16_html_shell.js';
import { scheduleVisibleRuleRenderScan } from './18_rule_render_scheduler.js';
import { diffRuntime } from './22_diff_runtime.js';
import { resetWheelScrollRuntime } from './26_scroll_state.js';
import { updateTraceScrollbar } from './26_trace_scrollbar.js';

/** @import { ActiveDiffRules, DiffCenterPlacement, RuleViewportAnchor, TraceAnchorCandidate } from './types/layout' */
/** @import { TraceAnchorGeometry, TraceAnchorInterval, TraceAnchorRef, TraceLayoutModel } from './types/layout' */
/** @import { TraceLayoutRange, TraceLayoutRow, TraceRuleAnchorInterval } from './types/layout' */
/** @import { TraceStageAnchorInterval, TraceViewportAnchor, TraceViewportPoint } from './types/layout' */
/** @import { RuleRef } from './types/model' */
/** @import { TraceViewportState } from './types/services' */

/* Horizontal viewport positioning across layout transitions. */

/** @returns {HTMLElement} */
function traceViewportElement() {
    return /** @type {HTMLElement} */ (requiredShellElement('trace-root'));
}

/** @returns {TraceViewportState} */
function saveTraceViewport() {
    const trace = traceViewportElement();
    return {
        traceLeft: trace.scrollLeft,
        traceTop: trace.scrollTop,
        windowX: window.pageXOffset,
        windowY: window.pageYOffset
    };
}

/** @param {TraceViewportState} state */
function restoreTraceViewport(state) {
    const trace = traceViewportElement();
    trace.scrollTop = state.traceTop;
    setTraceScrollLeft(trace, state.traceLeft, traceRestorableMaxScrollLeft(rebuildTraceLayoutModel(), trace), 'refresh');
    scheduleVisibleRuleRenderScan();
    window.scrollTo(state.windowX, state.windowY);
}

/**
 * @param {TraceLayoutModel} model
 * @param {number} si
 * @returns {TraceStageAnchorInterval | null}
 */
function stageAnchorInterval(model, si) {
    const stage = model.stages[si];
    if (stage.hidden) return null;
    return {
        kind: 'stage',
        si,
        left: stage.left,
        right: stage.left + stage.width,
        width: stage.width
    };
}

/**
 * @param {TraceLayoutModel} model
 * @param {RuleRef} ref
 * @returns {TraceRuleAnchorInterval | null}
 */
function exactRuleAnchorInterval(model, ref) {
    const rule = model.rules.get(ruleKey(ref.si, ref.gi, ref.ri));
    if (rule === undefined) return null;
    return {
        kind: 'rule',
        si: rule.si,
        gi: rule.gi,
        ri: rule.ri,
        left: rule.left,
        right: rule.right,
        width: rule.width
    };
}

/**
 * @param {TraceLayoutModel} model
 * @param {RuleRef} ref
 * @returns {TraceRuleAnchorInterval}
 */
function requiredRuleAnchorInterval(model, ref) {
    const interval = exactRuleAnchorInterval(model, ref);
    if (interval === null) {
        throw new Error(
            'Visible rule is missing from the layout model: ' +
            ruleKey(ref.si, ref.gi, ref.ri)
        );
    }
    return interval;
}

/*
 * A captured rule may become collapsed before restoration. In that case its
 * stage supplies the visual anchor.
 */

/**
 * @param {TraceLayoutModel} model
 * @param {RuleRef} ref
 * @returns {TraceAnchorInterval | null}
 */
function resolvedRuleAnchorInterval(model, ref) {
    return exactRuleAnchorInterval(model, ref) ??
        stageAnchorInterval(model, ref.si);
}

/**
 * @param {TraceLayoutModel} model
 * @param {TraceAnchorRef} anchor
 * @returns {TraceAnchorInterval | null}
 */
function anchorIntervalForRef(model, anchor) {
    switch (anchor.kind) {
        case 'stage':
            return stageAnchorInterval(model, anchor.si);
        case 'rule':
            return resolvedRuleAnchorInterval(model, anchor);
    }
}

function cancelTraceWheelGlide() {
    /*
     * Pending coarse-wheel glide is denominated in pre-transition pixels.
     * Applying it after restoration would move the viewport off its anchor.
     */
    resetWheelScrollRuntime();
}

/** @param {number} target */
function commitAnchorScrollLeft(target) {
    cancelTraceWheelGlide();
    refreshVirtualRowsNow({ desiredScrollLeft: target });
}

/**
 * @param {number} screenLeft
 * @param {number} width
 * @returns {TraceViewportPoint}
 */
function viewportPointFromScreenInterval(screenLeft, width) {
    if (!Number.isFinite(screenLeft) || !Number.isFinite(width)) {
        throw new Error('Viewport anchor interval is not finite');
    }
    const local = Math.max(
        0,
        Math.min(width, -screenLeft)
    );
    return {
        // A degenerate interval anchors its start rather than producing 0/0.
        pointRatio: width > 0 ? local / width : 0,
        viewportX: screenLeft + local
    };
}

/**
 * @param {TraceAnchorGeometry} interval
 * @param {number} scrollLeft
 * @returns {TraceViewportPoint}
 */
function captureViewportPoint(interval, scrollLeft) {
    return viewportPointFromScreenInterval(
        interval.left - scrollLeft,
        interval.width
    );
}

/**
 * @param {TraceViewportPoint} anchor
 * @param {Pick<TraceAnchorGeometry, 'left' | 'width'>} interval
 * @returns {number}
 */
function viewportPointScrollLeft(anchor, interval) {
    return interval.left + anchor.pointRatio * interval.width - anchor.viewportX;
}

/**
 * @param {RuleRef} ref
 * @param {HTMLElement} trace
 * @param {TraceLayoutModel} model
 * @returns {number | null}
 */
function scrollTargetForRule(ref, trace, model) {
    const interval = exactRuleAnchorInterval(model, ref);
    if (interval === null) return null;

    const target = interval.left + interval.width / 2 - trace.clientWidth / 2;
    return Math.max(
        0,
        Math.min(traceRestorableMaxScrollLeft(model, trace), target)
    );
}

/**
 * @param {RuleRef} ref
 * @returns {boolean}
 */
function scrollRuleIntoView(ref) {
    const trace = traceViewportElement();
    const model = getTraceLayoutModel();
    const target = scrollTargetForRule(ref, trace, model);
    if (target === null) return false;

    setTraceScrollLeft(
        trace,
        target,
        traceRestorableMaxScrollLeft(model, trace),
        'refresh'
    );
    return true;
}

/**
 * @param {RuleRef} ref
 * @returns {RuleViewportAnchor}
 */
function captureRuleViewportAnchor(ref) {
    // Public navigation may start with an unmounted rule inside a collapsed
    // stage. Its visible ancestor supplies the expansion anchor.
    const interval = resolvedRuleAnchorInterval(getTraceLayoutModel(), ref);
    if (interval === null) {
        throw new Error(
            'Cannot capture a viewport anchor for a hidden rule: ' +
            ruleKey(ref.si, ref.gi, ref.ri)
        );
    }
    return {
        si: ref.si,
        gi: ref.gi,
        ri: ref.ri,
        ...captureViewportPoint(interval, traceViewportElement().scrollLeft)
    };
}

/** @param {RuleViewportAnchor} anchor */
function restoreRuleViewportAnchor(anchor) {
    const model = rebuildTraceLayoutModel();
    const interval = requiredRuleAnchorInterval(model, anchor);
    commitAnchorScrollLeft(viewportPointScrollLeft(anchor, interval));
}

/**
 * @param {RuleViewportAnchor} anchor
 * @returns {boolean}
 */
function restoreRuleViewport(anchor) {
    const model = rebuildTraceLayoutModel();
    const interval = exactRuleAnchorInterval(model, anchor);
    if (interval === null) return false;

    commitAnchorScrollLeft(viewportPointScrollLeft(anchor, interval));
    if (ruleFullyVisibleInTrace(anchor)) return true;
    return scrollRuleIntoView(anchor);
}

/**
 * @param {TraceAnchorGeometry} interval
 * @param {number} scrollLeft
 * @param {number} viewport
 * @returns {boolean}
 */
function ruleIntervalFullyVisibleAtScrollLeft(interval, scrollLeft, viewport) {
    const right = scrollLeft + viewport;
    return interval.left >= scrollLeft - VIEWPORT_ANCHOR_EPSILON &&
           interval.right <= right + VIEWPORT_ANCHOR_EPSILON;
}

/**
 * @param {RuleRef} ref
 * @returns {boolean}
 */
function ruleFullyVisibleInTrace(ref) {
    const interval = ruleLayoutInterval(ref.si, ref.gi, ref.ri);
    if (interval === null) return false;

    const trace = traceViewportElement();
    return ruleIntervalFullyVisibleAtScrollLeft(
        interval,
        trace.scrollLeft,
        trace.clientWidth
    );
}

/**
 * @param {RuleRef} ref
 * @returns {boolean}
 */
function ruleVisibleEnoughForNavigation(ref) {
    const interval = ruleLayoutInterval(ref.si, ref.gi, ref.ri);
    if (interval === null) return false;

    const trace = traceViewportElement();
    const viewport = trace.clientWidth;
    const left = trace.scrollLeft;
    if (interval.width <= viewport + VIEWPORT_ANCHOR_EPSILON) {
        return ruleIntervalFullyVisibleAtScrollLeft(interval, left, viewport);
    }

    const right = left + viewport;
    const visible = Math.min(interval.right, right) - Math.max(interval.left, left);
    return visible >= viewport * 0.85 - VIEWPORT_ANCHOR_EPSILON;
}

/** @returns {ActiveDiffRules} */
function requiredActiveDiffRules() {
    const runtime = diffRuntime();
    if (runtime.diffA === null || runtime.diffB === null) {
        throw new Error('Diff viewport positioning requires both selected rules');
    }
    return { a: runtime.diffA, b: runtime.diffB };
}

/** @returns {boolean} */
function diffPairFullyVisibleInTrace() {
    const pair = requiredActiveDiffRules();
    return ruleFullyVisibleInTrace(pair.a) && ruleFullyVisibleInTrace(pair.b);
}

/** @returns {DiffCenterPlacement | null} */
function diffCenterPlacement() {
    const trace = traceViewportElement();
    const model = rebuildTraceLayoutModel();
    const pair = requiredActiveDiffRules();
    // Both sides are available in fullscreen even if the user folded a
    // stage in the trace. In that case return to the focused side alone.
    const a = exactRuleAnchorInterval(model, pair.a);
    const b = exactRuleAnchorInterval(model, pair.b);
    if (!a || !b) return null;
    const viewport = trace.clientWidth;
    const center = (
        Math.min(a.left, b.left) + Math.max(a.right, b.right)
    ) / 2;
    const target = Math.max(
        0,
        Math.min(
            traceRestorableMaxScrollLeft(model, trace),
            center - viewport / 2
        )
    );
    return { trace, model, viewport, target, a, b };
}

/** @returns {boolean} */
function centerDiffPairInTraceIfFullyVisible() {
    const placement = diffCenterPlacement();
    if (!placement || !ruleIntervalFullyVisibleAtScrollLeft(
            placement.a,
            placement.target,
            placement.viewport
        ) ||
        !ruleIntervalFullyVisibleAtScrollLeft(
            placement.b,
            placement.target,
            placement.viewport
        )) {
        return false;
    }

    setTraceScrollLeft(
        placement.trace,
        placement.target,
        traceRestorableMaxScrollLeft(placement.model, placement.trace),
        'refresh'
    );
    return true;
}

function revealDiffPairInTrace() {
    if (diffPairFullyVisibleInTrace() || centerDiffPairInTraceIfFullyVisible()) return;
    const { a, b } = requiredActiveDiffRules();
    if (!ruleVisibleEnoughForNavigation(a) && !ruleVisibleEnoughForNavigation(b)) scrollRuleIntoView(b);
}

/** @param {RuleViewportAnchor} anchor */
function restoreDiffActivationViewport(anchor) {
    restoreRuleViewportAnchor(anchor);
    if (!diffPairFullyVisibleInTrace()) centerDiffPairInTraceIfFullyVisible();
}

/* First index whose interval reaches `left`; layout intervals are ordered and disjoint. */

/**
 * @template T
 * @param {readonly T[]} items
 * @param {number} left
 * @param {(item: T) => number} rightOf
 * @returns {number}
 */
function firstIntervalReaching(items, left, rightOf) {
    let lo = 0;
    let hi = items.length;
    while (lo < hi) {
        const mid = (lo + hi) >> 1;
        if (rightOf(items[mid]) >= left) hi = mid;
        else lo = mid + 1;
    }
    return lo;
}

/*
 * Children lie within their stage, so only intervals intersecting
 * [left, right) are visited: O(log n + visible) rather than every rule.
 */

/**
 * @param {TraceLayoutRow} row
 * @param {number} left
 * @param {number} right
 * @param {TraceAnchorCandidate[]} out
 */
function collectRowAnchorCandidates(row, left, right, out) {
    const items = row.items;
    for (let i = firstIntervalReaching(items, left, item => item.globalLeft + item.width);
        i < items.length && items[i].globalLeft < right; i++) {
        const item = items[i];
        const geometry = {
            si: item.si,
            gi: item.gi,
            left: item.globalLeft,
            right: item.globalLeft + item.width,
            width: item.width
        };
        out.push({ kind: 'rule', ri: item.ri, ...geometry, priority: 1 });
    }
}

/**
 * @param {TraceLayoutModel} model
 * @param {number} left
 * @param {number} right
 * @returns {TraceAnchorCandidate[]}
 */
function traceModelViewportAnchorCandidates(model, left, right) {
    /** @type {TraceAnchorCandidate[]} */
    const candidates = [];
    const stages = model.visibleStages;
    for (let i = firstIntervalReaching(stages, left, stage => stage.left + stage.width);
        i < stages.length && stages[i].left < right; i++) {
        const stage = stages[i];
        candidates.push({
            kind: 'stage',
            si: stage.si,
            left: stage.left,
            right: stage.left + stage.width,
            width: stage.width,
            priority: 3
        });
        if (stage.row !== null) collectRowAnchorCandidates(stage.row, left, right, candidates);
    }
    return candidates;
}

/**
 * @param {TraceAnchorCandidate} candidate
 * @param {TraceAnchorCandidate | null} best
 * @returns {TraceAnchorCandidate}
 */
function betterAnchorCandidate(candidate, best) {
    if (best === null) return candidate;
    if (candidate.left < best.left - VIEWPORT_ANCHOR_EPSILON) return candidate;
    if (candidate.left > best.left + VIEWPORT_ANCHOR_EPSILON) return best;
    if (candidate.priority > best.priority) return candidate;
    if (candidate.priority < best.priority) return best;
    return candidate.right < best.right ? candidate : best;
}

/**
 * @param {readonly TraceAnchorCandidate[]} candidates
 * @param {number} left
 * @param {number} right
 * @returns {TraceAnchorCandidate | null}
 */
function firstVisibleBeginning(candidates, left, right) {
    /** @type {TraceAnchorCandidate | null} */
    let best = null;
    for (const candidate of candidates) {
        if (candidate.left < left - VIEWPORT_ANCHOR_EPSILON ||
                candidate.left >= right) {
            continue;
        }
        best = betterAnchorCandidate(candidate, best);
    }
    return best;
}

/**
 * @param {readonly TraceAnchorCandidate[]} candidates
 * @param {number} left
 * @returns {TraceAnchorCandidate | null}
 */
function firstContainingViewportStart(candidates, left) {
    /** @type {TraceAnchorCandidate | null} */
    let best = null;
    for (const candidate of candidates) {
        if (candidate.left > left || candidate.right <= left) continue;
        if (best === null ||
            candidate.left > best.left + VIEWPORT_ANCHOR_EPSILON ||
            (Math.abs(candidate.left - best.left) <= VIEWPORT_ANCHOR_EPSILON &&
             candidate.priority > best.priority)) {
            best = candidate;
        }
    }
    return best;
}

/**
 * @param {TraceAnchorCandidate} candidate
 * @param {number} scrollLeft
 * @returns {TraceViewportAnchor}
 */
function viewportAnchorFromCandidate(candidate, scrollLeft) {
    const point = captureViewportPoint(candidate, scrollLeft);
    switch (candidate.kind) {
        case 'stage':
            return { kind: 'stage', si: candidate.si, ...point };
        case 'rule':
            return {
                kind: 'rule',
                si: candidate.si,
                gi: candidate.gi,
                ri: candidate.ri,
                ...point
            };
    }
}

/**
 * @param {TraceLayoutRange} [previous]
 * @returns {TraceViewportAnchor | null}
 */
function captureTraceViewportAnchor(previous) {
    if (previous) return viewportAnchorForRange(getTraceLayoutModel(), previous.left, previous.right);
    const trace = traceViewportElement();
    // Capture the geometry being displayed, before a resize/font/layout change
    // is measured and committed. Remeasuring here would lose the old anchor.
    const left = trace.scrollLeft;
    return viewportAnchorForRange(getTraceLayoutModel(), left, left + trace.clientWidth);
}

/**
 * @param {TraceLayoutModel} model
 * @param {number} left
 * @param {number} right
 * @returns {TraceViewportAnchor | null}
 */
function viewportAnchorForRange(model, left, right) {
    const candidates = traceModelViewportAnchorCandidates(
        model,
        left - VIEWPORT_ANCHOR_EPSILON,
        right
    );
    const anchor =
        firstVisibleBeginning(candidates, left, right) ??
        firstContainingViewportStart(candidates, left);
    return anchor === null ? null : viewportAnchorFromCandidate(anchor, left);
}

/** @param {TraceViewportAnchor} anchor */
function restoreTraceViewportAnchor(anchor) {
    const model = rebuildTraceLayoutModel();
    // A temporary empty stage may disappear when clearing a search. Its
    // zero-width interval still locates the gap between its neighbors.
    const interval = anchorIntervalForRef(model, anchor) ?? model.stages[anchor.si];
    commitAnchorScrollLeft(viewportPointScrollLeft(anchor, interval));
}

/** @param {number} scrollLeft */
function positionExactTraceScrollLeft(scrollLeft) {
    const trace = traceViewportElement();
    const model = getTraceLayoutModel();
    setTraceScrollLeft(
        trace,
        scrollLeft,
        traceRestorableMaxScrollLeft(model, trace),
        'position'
    );
    updateTraceScrollbar(false);
}

/** @param {number} scrollLeft */
function refreshExactTraceScrollLeft(scrollLeft) {
    const trace = traceViewportElement();
    const model = getTraceLayoutModel();
    setTraceScrollLeft(
        trace,
        scrollLeft,
        traceRestorableMaxScrollLeft(model, trace),
        'refresh'
    );
    updateTraceScrollbar(false);
}

/**
 * @template T
 * @param {() => T} callback
 * @param {TraceLayoutRange} [previous]
 * @returns {T}
 */
function withLayoutViewportStability(callback, previous) {
    captureMountedRulePanes();
    const anchor = captureTraceViewportAnchor(previous);
    cancelTraceWheelGlide();
    try {
        return callback();
    } finally {
        if (anchor !== null) {
            restoreTraceViewportAnchor(anchor);
        }
    }
}

/**
 * @template T
 * @param {() => T} callback
 * @returns {T}
 */
function withRuleLocalViewportStability(callback) {
    captureMountedRulePanes();
    const scrollLeft = traceViewportElement().scrollLeft;
    cancelTraceWheelGlide();
    try {
        return callback();
    } finally {
        positionExactTraceScrollLeft(scrollLeft);
    }
}

/* Keeps the timeline where it was, unless the toggled item (its post-change
 * interval) would then lie entirely left of the viewport: collapsing a rule
 * the user clicked must not hide it. */

/**
 * @template T
 * @param {() => T} callback
 * @param {() => TraceLayoutRange | null} [keepVisible]
 * @returns {T}
 */
function withTraceHorizontalScrollLock(callback, keepVisible) {
    captureMountedRulePanes();
    const scrollLeft = traceViewportElement().scrollLeft;
    cancelTraceWheelGlide();
    try {
        return callback();
    } finally {
        const item = keepVisible?.() ?? null;
        refreshExactTraceScrollLeft(item !== null && item.right <= scrollLeft
            ? Math.max(0, Math.min(scrollLeft, item.left - 8))
            : scrollLeft);
    }
}

export {
    cancelTraceWheelGlide,
    captureRuleViewportAnchor,
    centerDiffPairInTraceIfFullyVisible,
    revealDiffPairInTrace,
    restoreDiffActivationViewport,
    restoreRuleViewport,
    restoreTraceViewport,
    ruleVisibleEnoughForNavigation,
    saveTraceViewport,
    scrollRuleIntoView,
    viewportPointFromScreenInterval,
    viewportPointScrollLeft,
    withLayoutViewportStability,
    withRuleLocalViewportStability,
    withTraceHorizontalScrollLock
};
