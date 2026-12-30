import { createRuntimeOwner } from './12_runtime_jobs.js';
import { currentStageCount, fullscreenCurrentRule } from './12_trace_access.js';
import { stageVisible } from './12_trace_field_preferences.js';
import { STAGE_SHELL_VIRTUALIZATION_THRESHOLD } from './12_trace_geometry.js';
import { diffRuntime } from './22_diff_runtime.js';
import { isDiffActive } from './22_diff_state.js';

/** @import { StageShellRun, TraceLayoutModel, TraceLayoutRange, TraceVisibleStageLayout } from './types/layout' */
/** @import { VirtualRowRun, VirtualizationRuntimeState } from './types/layout' */
/** @import { RuleRef } from './types/model' */

/* Virtual projection contracts and ownership state. */

const VIRTUAL_OVERSCAN_SCREENS = 2;

const VirtualizationRuntime = createRuntimeOwner(/** @returns {VirtualizationRuntimeState} */ function createState() {
    return {
        traceLayoutModel: null,
        virtualRange: { left: 0, right: Infinity },
        mountedStageKeys: /** @type {Set<number>} */ (new Set()),
        mountedRuleKeys: /** @type {Set<string>} */ (new Set()),
        lastTraceViewportInteractionAt: 0,
        traceCanvasDomGeneration: 0,
        traceScrollWidthCache: null,
        lastVirtualRefresh: null,
    };
});

/** @returns {VirtualizationRuntimeState} */
function virtualRuntime() {
    return VirtualizationRuntime.read();
}

const VirtualProjectionOwnership = (function() {
    /** @type {WeakMap<Element, VirtualRowRun>} */
    const rowRuns = new WeakMap();
    /** @type {WeakMap<Element, StageShellRun>} */
    const stageRuns = new WeakMap();
    /** @type {WeakMap<HTMLElement, string>} */
    const stageSignatures = new WeakMap();

    /**
     * @param {Element} element
     * @returns {VirtualRowRun | undefined}
     */
    function rowRun(element) {
        return rowRuns.get(element);
    }

    /**
     * @param {Element} element
     * @param {VirtualRowRun} run
     */
    function setRowRun(element, run) {
        rowRuns.set(element, run);
    }

    /**
     * @param {Element} element
     * @returns {StageShellRun | undefined}
     */
    function stageRun(element) {
        return stageRuns.get(element);
    }

    /**
     * @param {Element} element
     * @param {StageShellRun} run
     */
    function setStageRun(element, run) {
        stageRuns.set(element, run);
    }

    /**
     * @param {HTMLElement} element
     * @returns {string | undefined}
     */
    function stageSignature(element) {
        return stageSignatures.get(element);
    }

    /**
     * @param {HTMLElement} element
     * @param {string} signature
     */
    function setStageSignature(element, signature) {
        stageSignatures.set(element, signature);
    }

    return Object.freeze({
        rowRun,
        setRowRun,
        setStageRun,
        setStageSignature,
        stageRun,
        stageSignature
    });
})();

/** @returns {RuleRef[]} */
function forcedRuleRefs() {
    /** @type {RuleRef[]} */
    const refs = [];
    if (isDiffActive()) {
        const runtime = diffRuntime();
        if (runtime.diffA === null || runtime.diffB === null) {
            throw new Error('Active diff is missing an endpoint');
        }
        refs.push(runtime.diffA, runtime.diffB);
    }
    const fullscreen = fullscreenCurrentRule();
    if (fullscreen !== null) refs.push(fullscreen);
    return refs;
}

/**
 * @param {number} width
 * @param {number} marginRight
 * @returns {string}
 */
function virtualStyle(width, marginRight) {
    let style = 'flex:0 0 ' + width + 'px;width:' + width +
                'px;min-width:' + width + 'px;max-width:' + width + 'px;';
    if (marginRight) style += 'margin-right:' + marginRight + 'px;';
    return style;
}

/**
 * @param {number} width
 * @param {number} marginRight
 * @returns {string}
 */
function virtualStyleAttr(width, marginRight) {
    return ' style="' + virtualStyle(width, marginRight) + '"';
}

/**
 * @param {TraceVisibleStageLayout} stage
 * @param {TraceLayoutRange} range
 * @returns {boolean}
 */
function stageModelIntersectsRange(stage, range) {
    return stage.left + stage.width >= range.left &&
           stage.left <= range.right;
}

/**
 * @param {HTMLElement} el
 * @param {string} name
 * @param {string} value
 */
function setVirtualCssCustomProperty(el, name, value) {
    el.style.setProperty(name, value);
}

/**
 * @param {string} key
 * @returns {RuleRef}
 */
function ownedRuleRef(key) {
    const parts = key.split('-');
    return { si: Number(parts[0]), gi: Number(parts[1]), ri: Number(parts[2]) };
}

/**
 * @param {TraceLayoutModel} model
 * @returns {boolean}
 */
function shouldVirtualizeStageShells(model) {
    return model.visibleStages.length > STAGE_SHELL_VIRTUALIZATION_THRESHOLD;
}

/** @returns {boolean} */
function shouldVirtualizeStageShellsForCurrentTrace() {
    const model = virtualRuntime().traceLayoutModel;
    if (model !== null) return shouldVirtualizeStageShells(model);

    let count = 0;
    for (let si = 0; si < currentStageCount(); si++) {
        if (stageVisible(si) && ++count > STAGE_SHELL_VIRTUALIZATION_THRESHOLD) {
            return true;
        }
    }
    return false;
}

export {
    forcedRuleRefs,
    setVirtualCssCustomProperty,
    stageModelIntersectsRange,
    VIRTUAL_OVERSCAN_SCREENS,
    VirtualizationRuntime,
    VirtualProjectionOwnership,
    virtualRuntime,
    virtualStyle,
    virtualStyleAttr,
    ownedRuleRef,
    shouldVirtualizeStageShells,
    shouldVirtualizeStageShellsForCurrentTrace
};
