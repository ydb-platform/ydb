import { ruleKey } from './12_trace_access.js';
import {
    STAGE_COLLAPSED_WIDTH,
    STAGE_GAP_WIDTH,
    STAGE_SHELL_MAX_MOUNTED,
    STAGE_SHELL_OVERSCAN_SCREENS
} from './12_trace_geometry.js';
import { currentRuleWidthPx, itemIntersectsRange } from './13_layout_model.js';
import {
    shouldVirtualizeStageShells,
    shouldVirtualizeStageShellsForCurrentTrace,
    stageModelIntersectsRange,
    VIRTUAL_OVERSCAN_SCREENS,
    forcedRuleRefs,
    virtualRuntime
} from './14_projection_state.js';
import { firstRowItemIntersectingRange } from './14_rule_row_projection.js';
import { requiredShellElement } from './16_html_shell.js';

/** @import { StageProjectionCandidate, StageViewportRange, TraceLayoutModel } from './types/layout' */
/** @import { TraceLayoutRange, TraceLayoutRow, TraceRuleLayoutInterval } from './types/layout' */
/** @import { TraceVisibleStageLayout, VirtualProjection } from './types/layout' */

/* Trace scrolling, viewport ranges, and stage projection selection. */

function updateVirtualRange() {
    const traceEl = /** @type {HTMLElement} */ (requiredShellElement('trace-root'));
    updateVirtualRangeForScrollLeft(traceEl, traceScrollLeftValue(traceEl));
}

/**
 * @param {HTMLElement} traceEl
 * @returns {number}
 */
function traceScrollLeftValue(traceEl) {
    return Math.max(0, traceEl.scrollLeft);
}

/**
 * @param {HTMLElement} traceEl
 * @returns {number}
 */
function traceScrollWidthValue(traceEl) {

    const cache = virtualRuntime().traceScrollWidthCache;
    const canvasGeneration = currentTraceCanvasDomGeneration();
    const clientWidth = traceEl.clientWidth;
    if (cache &&
            cache.target === traceEl &&
            cache.traceCanvasDomGeneration === canvasGeneration &&
            cache.clientWidth === clientWidth) {
        return cache.scrollWidth;
    }

    const scrollWidth = traceEl.scrollWidth;
    virtualRuntime().traceScrollWidthCache = {
        target: traceEl,
        traceCanvasDomGeneration: canvasGeneration,
        clientWidth: clientWidth,
        scrollWidth: scrollWidth
    };
    return scrollWidth;
}

// Two screens of expanded plans are cheap. In a timeline of narrow folded
// titles the same pixel budget would mount hundreds of extra controls.

/**
 * @param {number} width
 * @returns {number}
 */
function ruleOverscanPx(width) {
    const model = virtualRuntime().traceLayoutModel;
    const dense = model && model.rules.size * 80 > model.totalWidth;
    if (dense) return Math.max(256, Math.min(384, width / 4));
    return Math.max(width * VIRTUAL_OVERSCAN_SCREENS, currentRuleWidthPx());
}

/**
 * @param {HTMLElement} traceEl
 * @param {number} scrollLeft
 */
function updateVirtualRangeForScrollLeft(traceEl, scrollLeft) {
    const width = traceEl.clientWidth;
    const overscan = ruleOverscanPx(width);
    scrollLeft = Math.max(0, scrollLeft);
    const nextRange = {
        left: Math.max(0, scrollLeft - overscan),
        right: scrollLeft + width + overscan
    };
    virtualRuntime().virtualRange = nextRange;
}

/**
 * @param {HTMLElement} traceEl
 * @returns {number}
 */
function traceScrollViewportWidth(traceEl) {
    return traceEl.clientWidth;
}

/**
 * @param {TraceLayoutModel} model
 * @param {HTMLElement} traceEl
 * @returns {number}
 */
function traceLogicalMaxScrollLeft(model, traceEl) {
    return Math.max(0, model.totalWidth - traceScrollViewportWidth(traceEl));
}

/**
 * @param {HTMLElement} traceEl
 * @returns {number}
 */
function tracePhysicalMaxScrollLeft(traceEl) {
    return Math.max(0, traceScrollWidthValue(traceEl) - traceScrollViewportWidth(traceEl));
}

/**
 * @param {TraceLayoutModel} model
 * @param {HTMLElement} traceEl
 * @returns {number}
 */
function traceRestorableMaxScrollLeft(model, traceEl) {
    return traceLogicalMaxScrollLeft(model, traceEl);
}

/**
 * @param {number} target
 * @param {number} maxScrollLeft
 * @returns {number}
 */
function traceScrollTransactionTarget(target, maxScrollLeft) {
    return Math.max(0, Math.min(maxScrollLeft, target));
}

/** @returns {number} */
function virtualScrollClock() {
    return performance.now();
}

function recordTraceViewportInteraction() {
    virtualRuntime().lastTraceViewportInteractionAt = virtualScrollClock();
}

const TRACE_SCROLL_INTERACTION_ACTIVE_MS = 150;

/** @returns {boolean} */
function traceViewportInteractionActive() {
    const last = virtualRuntime().lastTraceViewportInteractionAt;
    if (last === 0) return false;
    const elapsed = virtualScrollClock() - last;
    return elapsed >= 0 && elapsed <= TRACE_SCROLL_INTERACTION_ACTIVE_MS;
}

/** @param {HTMLElement} traceEl */
function markVirtualRefreshComplete(traceEl) {
    virtualRuntime().lastVirtualRefresh = {
        scrollLeft: traceScrollLeftValue(traceEl)
    };
}

/**
 * @param {HTMLElement} traceEl
 * @returns {number}
 */
function virtualScrollRefreshSlackPx(traceEl) {
    const width = traceEl.clientWidth;

    let slack = ruleOverscanPx(width);
    if (shouldVirtualizeStageShellsForCurrentTrace()) {
        slack = Math.min(
            slack,
            Math.max(width * STAGE_SHELL_OVERSCAN_SCREENS, currentRuleWidthPx())
        );
    }
    // Half the effective overscan: the cells/shells mounted by the last
    // refresh still cover the viewport with at least the other half spare.
    return slack / 2;
}

/**
 * @param {HTMLElement} traceEl
 * @returns {boolean}
 */
function virtualScrollWithinRefreshSlack(traceEl) {
    if (virtualRuntime().traceLayoutModel === null) return false;

    const last = virtualRuntime().lastVirtualRefresh;
    if (last === null) return false;

    const slack = virtualScrollRefreshSlackPx(traceEl);
    if (Math.abs(traceScrollLeftValue(traceEl) - last.scrollLeft) > slack) return false;
    if (!shouldVirtualizeStageShellsForCurrentTrace()) return true;

    // The shell count cap may trim the nominal overscan on wide viewports.
    // Never mistake that requested overscan for actual mounted coverage.
    const runtime = virtualRuntime();
    const model = runtime.traceLayoutModel;
    if (model === null) return false;
    const range = stageShellViewportRange(traceEl, traceScrollLeftValue(traceEl));
    const stages = model.visibleStages;
    const start = firstVisibleStageIntersectingRange(stages, range);
    for (let i = start; i < stages.length && stages[i].left < range.right; i++) {
        if (!runtime.mountedStageKeys.has(stages[i].si)) return false;
    }
    return true;
}

/** @returns {number} */
function currentTraceCanvasDomGeneration() {
    return virtualRuntime().traceCanvasDomGeneration;
}

/** @returns {number} */
function bumpTraceCanvasDomGeneration() {
    virtualRuntime().traceCanvasDomGeneration = currentTraceCanvasDomGeneration() + 1;
    return virtualRuntime().traceCanvasDomGeneration;
}

/** @returns {HTMLElement} */
function traceCanvasElement() {
    return /** @type {HTMLElement} */ (requiredShellElement('trace-canvas'));
}

/**
 * @param {TraceLayoutModel} model
 * @returns {number}
 */
function traceCanvasWidthForModel(model) {
    return Math.max(0, model.totalWidth);
}

/** @param {TraceLayoutModel} model */
function syncTraceCanvasWidth(model) {
    const canvas = traceCanvasElement();

    const px = traceCanvasWidthForModel(model) + 'px';
    const changed = canvas.style.flexBasis !== px ||
        canvas.style.width !== px ||
        canvas.style.minWidth !== px ||
        canvas.style.maxWidth !== px;
    canvas.style.flexBasis = px;
    canvas.style.width = px;
    canvas.style.minWidth = px;
    canvas.style.maxWidth = px;
    if (changed) bumpTraceCanvasDomGeneration();
}

/**
 * @param {HTMLElement} traceEl
 * @param {number} scrollLeft
 * @returns {StageViewportRange}
 */
function stageShellViewportRange(traceEl, scrollLeft) {
    const width = traceEl.clientWidth;
    const left = scrollLeft;
    return {
        left,
        right: left + width,
        width
    };
}

/**
 * @param {HTMLElement} traceEl
 * @param {number} scrollLeft
 * @returns {StageViewportRange}
 */
function stageShellProjectionRange(traceEl, scrollLeft) {
    const viewport = stageShellViewportRange(traceEl, scrollLeft);
    const overscan = Math.max(
        viewport.width * STAGE_SHELL_OVERSCAN_SCREENS,
        currentRuleWidthPx()
    );
    return {
        left: Math.max(0, viewport.left - overscan),
        right: viewport.right + overscan,
        width: viewport.width
    };
}

/**
 * @param {readonly TraceVisibleStageLayout[]} stages
 * @param {TraceLayoutRange} range
 * @returns {number}
 */
function firstVisibleStageIntersectingRange(stages, range) {
    let lo = 0;
    let hi = stages.length;
    while (lo < hi) {
        const mid = (lo + hi) >> 1;
        const stage = stages[mid];
        const right = stage.left + stage.width;
        if (right > range.left) hi = mid;
        else lo = mid + 1;
    }
    return lo;
}

/**
 * @param {TraceVisibleStageLayout} stage
 * @param {TraceLayoutRange} range
 * @returns {number}
 */
function stageDistanceToRange(stage, range) {
    const left = stage.left;
    const right = stage.left + stage.width;
    if (right > range.left && left < range.right) return 0;
    return right <= range.left ? range.left - right : left - range.right;
}

/**
 * @param {HTMLElement} traceEl
 * @returns {number}
 */
function maxProjectedStageShells(traceEl) {
    const collapsedOuterWidth = STAGE_COLLAPSED_WIDTH + STAGE_GAP_WIDTH;
    const visibleCapacity = Math.ceil(traceEl.clientWidth / collapsedOuterWidth) + 8;
    return Math.max(STAGE_SHELL_MAX_MOUNTED, visibleCapacity);
}

/**
 * @param {TraceLayoutModel} model
 * @param {HTMLElement} traceEl
 * @param {number} scrollLeft
 * @param {ReadonlySet<number>} forced
 * @returns {TraceVisibleStageLayout[]}
 */
function projectedStageModels(model, traceEl, scrollLeft, forced) {
    const visibleStages = model.visibleStages;
    const projectionRange = stageShellProjectionRange(traceEl, scrollLeft);
    const viewportRange = stageShellViewportRange(traceEl, scrollLeft);
    /** @type {Map<number, StageProjectionCandidate>} */
    const candidates = new Map();

    /**
     * @param {TraceVisibleStageLayout} stage
     * @param {boolean} isForced
     */
    function pushCandidate(stage, isForced) {
        const existing = candidates.get(stage.si);
        if (existing !== undefined) {
            if (isForced) existing.forced = true;
            return;
        }
        candidates.set(stage.si, {
            stage,
            forced: isForced,
            distance: stageDistanceToRange(stage, viewportRange)
        });
    }

    const start = firstVisibleStageIntersectingRange(visibleStages, projectionRange);
    for (let i = start; i < visibleStages.length; i++) {
        const stage = visibleStages[i];
        if (stage.left >= projectionRange.right) break;
        pushCandidate(stage, forced.has(stage.si));
    }

    for (const si of forced) {
        const forcedStage = model.stages[si];
        if (forcedStage.hidden) {
            throw new Error('A forced rule belongs to a hidden stage');
        }
        pushCandidate(forcedStage, true);
    }

    let ordered = [...candidates.values()];
    const limit = maxProjectedStageShells(traceEl);
    if (ordered.length > limit) {
        ordered.sort(function(a, b) {
            if (a.forced !== b.forced) return a.forced ? -1 : 1;
            if (a.distance !== b.distance) return a.distance - b.distance;
            return a.stage.si - b.stage.si;
        });
        ordered = ordered.slice(0, limit);
    }

    ordered.sort(function(a, b) {
        return a.stage.si - b.stage.si;
    });
    return ordered.map(function(candidate) { return candidate.stage; });
}

/**
 * @param {readonly TraceVisibleStageLayout[]} stages
 * @returns {Set<number>}
 */
function projectedStageKeys(stages) {
    return new Set(stages.map(function(stage) { return stage.si; }));
}

/**
 * @param {TraceLayoutModel} model
 * @param {HTMLElement} traceEl
 * @returns {VirtualProjection}
 */
function createVirtualProjection(
    model,
    traceEl,
    scrollLeft = traceScrollLeftValue(traceEl)
) {
    const forcedRefs = forcedRuleRefs();
    const range = virtualRuntime().virtualRange;
    const stages = shouldVirtualizeStageShells(model)
        ? projectedStageModels(
            model,
            traceEl,
            scrollLeft,
            new Set(forcedRefs.map(function(ref) { return ref.si; }))
        )
        : model.visibleStages;
    const stageKeys = projectedStageKeys(stages);
    /** @type {TraceRuleLayoutInterval[]} */
    const forcedRules = [];
    // A user can collapse a compared stage. Pin its rule again
    // when it re-enters the timeline; the comparison itself stays active.
    for (const ref of forcedRefs) {
        const interval = model.rules.get(ruleKey(ref.si, ref.gi, ref.ri));
        if (interval) forcedRules.push(interval);
    }
    return {
        stages,
        stageKeys,
        ruleKeys: mountedRulesForModel(stages, range, forcedRules),
        row: { range, forcedRules }
    };
}

/**
 * @param {TraceLayoutRow} row
 * @param {TraceLayoutRange} range
 * @param {Set<string>} next
 */
function collectMountedRulesFromRowRange(row, range, next) {
    const start = firstRowItemIntersectingRange(row, range);
    for (let i = start; i < row.items.length; i++) {
        const item = row.items[i];
        if (item.globalLeft > range.right) break;

        if (itemIntersectsRange(item, range)) next.add(item.key);
    }
}

/**
 * @param {readonly TraceVisibleStageLayout[]} stages
 * @param {TraceLayoutRange} range
 * @param {readonly TraceRuleLayoutInterval[]} forcedRules
 * @returns {Set<string>}
 */
function mountedRulesForModel(stages, range, forcedRules) {
    /** @type {Set<string>} */
    const next = new Set();
    for (const stage of stages) {
        if (stage.row === null) continue;
        if (!stageModelIntersectsRange(stage, range)) continue;
        collectMountedRulesFromRowRange(stage.row, range, next);
    }
    for (const ref of forcedRules) next.add(ruleKey(ref.si, ref.gi, ref.ri));
    return next;
}

export {
    bumpTraceCanvasDomGeneration,
    createVirtualProjection,
    firstVisibleStageIntersectingRange,
    markVirtualRefreshComplete,
    recordTraceViewportInteraction,
    syncTraceCanvasWidth,
    traceCanvasElement,
    tracePhysicalMaxScrollLeft,
    traceRestorableMaxScrollLeft,
    traceScrollLeftValue,
    traceScrollTransactionTarget,
    traceScrollWidthValue,
    traceViewportInteractionActive,
    updateVirtualRange,
    updateVirtualRangeForScrollLeft,
    virtualScrollWithinRefreshSlack
};
