import { InfoTargetController } from './09_info_target_controller.js';
import { TraceActionHover } from './11_action_hover.js';
import { currentStageCount, ruleKey, stageHasRules } from './12_trace_access.js';
import { stageVisible } from './12_trace_field_preferences.js';
import { STAGE_GAP_WIDTH } from './12_trace_geometry.js';
import { rebuildTraceLayoutModel } from './13_layout_model.js';
import {
    ownedRuleRef,
    setVirtualCssCustomProperty,
    shouldVirtualizeStageShells,
    shouldVirtualizeStageShellsForCurrentTrace,
    VirtualProjectionOwnership,
    virtualRuntime,
    virtualStyle
} from './14_projection_state.js';
import { renderRuleCellHtml, spacerHtml, virtualRowRuns } from './14_rule_row_projection.js';
import { captureMountedRulePanes, captureMountedRulePaneScroll } from './14_rule_session_panes.js';
import {
    bumpTraceCanvasDomGeneration,
    createVirtualProjection,
    syncTraceCanvasWidth,
    traceCanvasElement,
    updateVirtualRange
} from './14_virtual_scroll_projection.js';
import { emptyTraceCardHtml, requiredShellElement, stageShellHtml } from './16_html_shell.js';
import { disposePlanViewsInSubtree, saveVisiblePlanViewAnchors } from './17_plan_view.js';
import { clearRuleRenderSignatures } from './18_rule_panel_projection.js';
import { clearRuleTreePending, ruleTreeRenderNeeded } from './18_rule_render_status.js';
import { infoPanelNeedsRender } from './18_rule_ui_info.js';
import { currentSearchQuery } from './21_runtime_search.js';

/** @import { StageShellRun, TraceLayoutModel, TraceLayoutRow, TraceVisibleStageLayout } from './types/layout' */
/** @import { VirtualProjection, VirtualRowProjection, VirtualRowRun } from './types/layout' */
/** @import { RuleRef } from './types/model' */

/*
 * Virtual DOM commit: reconcile stage shells and rule rows against a
 * projection chosen by 14_virtual_scroll_projection. Every retiring rule is
 * captured before disposal. Only 14_virtual_update calls into this module.
 */

/* Rule row reconciliation and mounted-rule ownership. */

/**
 * @param {VirtualRowRun} run
 * @returns {string}
 */
function virtualRunHtml(run) {
    if (run.kind === 'spacer') return spacerHtml(run.width);
    return renderRuleCellHtml(run.item);
}

/**
 * @param {VirtualRowRun} run
 * @returns {string}
 */
function virtualRunDomKey(run) {
    if (run.kind === 'rule') return 'rule-' + run.item.key;
    return 'spacer';
}

/**
 * @param {Element} el
 * @param {VirtualRowRun} run
 * @returns {boolean}
 */
function virtualRunElementMatches(el, run) {
    const owned = VirtualProjectionOwnership.rowRun(el);
    return owned !== undefined &&
        virtualRunDomKey(owned) === virtualRunDomKey(run) &&
        owned.signature === run.signature;
}

/**
 * @param {Element | null} element
 * @param {string} message
 * @returns {HTMLElement}
 */
function requiredHtmlElement(element, message) {
    if (!(element instanceof window.HTMLElement)) throw new Error(message);
    return element;
}

/**
 * @param {HTMLElement} rowEl
 * @param {readonly VirtualRowRun[]} runs
 * @returns {boolean}
 */
function virtualRowDomMatchesRuns(rowEl, runs) {
    if (rowEl.children.length !== runs.length) return false;
    for (let i = 0; i < runs.length; i++) {
        if (!virtualRunElementMatches(rowEl.children[i], runs[i])) return false;
    }
    return true;
}

/**
 * @param {HTMLElement} el
 * @param {number} width
 */
function setVirtualBoxWidth(el, width) {
    const px = width + 'px';
    el.style.flexBasis = px;
    el.style.width = px;
    el.style.minWidth = px;
    el.style.maxWidth = px;
}

/**
 * @param {HTMLElement} el
 * @param {number} marginRight
 */
function setVirtualMargin(el, marginRight) {
    el.style.marginRight = marginRight ? marginRight + 'px' : '';
}

/**
 * @param {HTMLElement} el
 * @param {VirtualRowRun} run
 */
function syncVirtualRunElement(
    el,
    run,
) {
    VirtualProjectionOwnership.setRowRun(el, run);
    setVirtualBoxWidth(el, run.width);
    if (run.kind === 'spacer') return;

    setVirtualMargin(el, run.marginRight);

}

/**
 * @param {VirtualRowRun} run
 * @returns {HTMLElement}
 */
function createVirtualRunElement(run) {
    const wrapper = document.createElement('div');
    wrapper.innerHTML = virtualRunHtml(run);
    const htmlElement = requiredHtmlElement(
        wrapper.firstElementChild,
        'Virtual row renderer did not create an HTML element'
    );
    VirtualProjectionOwnership.setRowRun(htmlElement, run);
    return htmlElement;
}

/** @param {RuleRef} ref */
function clearRuleRenderState(ref) {
    clearRuleRenderSignatures(ref.si, ref.gi, ref.ri);
    clearRuleTreePending(ref.si, ref.gi, ref.ri);
}

/*
 * The single removal path: capture every retiring rule's panes while it still
 * owns its unique ID (reads first, one layout), then dispose and remove.
 */

/**
 * @param {HTMLElement} rowEl
 * @param {readonly HTMLElement[]} elements
 */
function retireVirtualRunElements(rowEl, elements) {
    /** @type {RuleRef[]} */
    const rules = [];
    for (const el of elements) {
        const run = VirtualProjectionOwnership.rowRun(el);
        if (run === undefined) throw new Error('Removing an unowned virtual row element');
        if (run.kind === 'rule') rules.push(run.item);
    }
    for (const ref of rules) captureMountedRulePaneScroll(ref.si, ref.gi, ref.ri);
    disposePlanViewsInSubtree(...elements);
    for (const ref of rules) clearRuleRenderState(ref);
    for (const el of elements) rowEl.removeChild(el);
}

/**
 * @param {HTMLElement} rowEl
 * @param {VirtualRowRun} run
 * @param {number} index
 * @param {ReadonlyMap<string, HTMLElement>} kept
 * @param {HTMLElement[]} created
 * @returns {HTMLElement}
 */
function ensureVirtualRunElement(rowEl, run, index, kept, created) {
    const child = rowEl.children.item(index);
    if (child !== null && virtualRunElementMatches(child, run)) {
        return requiredHtmlElement(child, 'Virtual row contains a non-HTML child');
    }

    let el = kept.get(virtualRunDomKey(run)) ?? null;
    if (el !== null && !virtualRunElementMatches(el, run)) {
        // Retire a stale cell before its replacement exists, so no two
        // elements share a rule ID and capture reads the retiring panes.
        retireVirtualRunElements(rowEl, [el]);
        el = null;
    }
    if (el === null) {
        el = createVirtualRunElement(run);
        created.push(el);
    }
    const at = rowEl.children.item(index);
    if (el !== at) rowEl.insertBefore(el, at);
    return el;
}

/**
 * @param {HTMLElement} rowEl
 * @param {number} index
 * @returns {HTMLElement}
 */
function requiredVirtualChild(rowEl, index) {
    return requiredHtmlElement(
        rowEl.children.item(index),
        'Virtual row reconciliation is missing an HTML child'
    );
}

/**
 * @param {HTMLElement} rowEl
 * @param {readonly VirtualRowRun[]} runs
 * @param {HTMLElement[]} created
 */
function reconcileVirtualRowElement(rowEl, runs, created) {
    // Retire leaving cells first. Kept cells then stay in place: moving one
    // detaches it, dropping focus and nested scroll, and ordered windows
    // never need a move. Keyed lookup keeps the pass linear.
    const keys = new Set(runs.map(virtualRunDomKey));
    /** @type {Map<string, HTMLElement>} */
    const kept = new Map();
    /** @type {HTMLElement[]} */
    const leaving = [];
    for (let i = 0; i < rowEl.children.length; i++) {
        const el = requiredVirtualChild(rowEl, i);
        const run = VirtualProjectionOwnership.rowRun(el);
        const key = run === undefined ? '' : virtualRunDomKey(run);
        if (key !== 'spacer' && keys.has(key)) kept.set(key, el);
        // A leading spacer can disappear as the window reaches its origin.
        // Leaving it in place moves every surviving cell ahead of it, which
        // resets the scroll position of nested trees on DOM reattachment.
        else leaving.push(el);
    }
    retireVirtualRunElements(rowEl, leaving);

    for (let i = 0; i < runs.length; i++) {
        syncVirtualRunElement(
            ensureVirtualRunElement(rowEl, runs[i], i, kept, created),
            runs[i]
        );
    }

    /** @type {HTMLElement[]} */
    const extras = [];
    for (let i = runs.length; i < rowEl.children.length; i++) {
        extras.push(requiredVirtualChild(rowEl, i));
    }
    retireVirtualRunElements(rowEl, extras);
}

/* Newly created elements are appended to `created` for post-commit projection. */

/**
 * @param {TraceLayoutRow} row
 * @param {HTMLElement} rowEl
 * @param {VirtualRowProjection} projection
 * @param {HTMLElement[]} created
 */
function syncVirtualRowElement(row, rowEl, projection, created) {
    const runs = virtualRowRuns(row, projection);

    if (!virtualRowDomMatchesRuns(rowEl, runs)) {
        reconcileVirtualRowElement(rowEl, runs, created);
        return;
    }

    for (let i = 0; i < runs.length; i++) {
        syncVirtualRunElement(requiredVirtualChild(rowEl, i), runs[i]);
    }
}

/** @param {ReadonlySet<string>} nextMounted */
function clearUnmountedRuleRenderState(nextMounted) {
    /** @type {RuleRef[]} */
    const evicted = [];
    for (const key of virtualRuntime().mountedRuleKeys) {
        if (!nextMounted.has(key)) evicted.push(ownedRuleRef(key));
    }
    // Capture all before clearing any, so eviction costs one layout.
    for (const ref of evicted) captureMountedRulePaneScroll(ref.si, ref.gi, ref.ri);
    for (const ref of evicted) clearRuleRenderState(ref);
}

/* DOM-state freshness only; the caller supplies viewport visibility. */

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {boolean}
 */
function mountedRuleNeedsRender(si, gi, ri) {
    if (ruleTreeRenderNeeded(
        si,
        gi,
        ri,
        currentSearchQuery(),
        false
    )) return true;

    const key = ruleKey(si, gi, ri);
    const infoPanel = document.getElementById('info-' + key);
    const infoContent = document.getElementById('info-content-' + key);
    return infoPanel !== null &&
        infoContent !== null &&
        infoPanel.classList.contains('visible') &&
        infoPanelNeedsRender(infoContent);
}

/* Stage-shell HTML and reconciliation. */

/**
 * @param {number} width
 * @returns {string}
 */
function stageSpacerHtml(width) {
    if (width <= 0) return '';
    return '<div class="stage-virtual-spacer" aria-hidden="true"' +
           ' style="' + virtualStyle(width, 0) + '"></div>';
}

/**
 * @param {TraceLayoutModel} model
 * @param {readonly TraceVisibleStageLayout[]} stages
 * @returns {string}
 */
function virtualStageProjectionSignature(model, stages) {
    /** @type {string[]} */
    const parts = [];
    for (const stage of stages) {
        parts.push(
            stage.si + ':' +
            Math.round((stage.left - model.paddingLeft) * 100) / 100 + ':' +
            Math.round(stage.width * 100) / 100 + ':' +
            (stage.open ? 'o' : 'c') + ':' +
            (stageHasRules(stage.si) ? 'r' : 'e')
        );
    }
    return parts.join('|');
}

/**
 * @param {TraceVisibleStageLayout} stage
 * @returns {string}
 */
function virtualStageShellStructureSignature(stage) {
    return [
        stage.si,
        stageHasRules(stage.si) ? 'r' : 'e'
    ].join(':');
}

/**
 * @param {TraceLayoutModel} model
 * @param {readonly TraceVisibleStageLayout[]} stages
 * @returns {StageShellRun[]}
 */
function stageShellRunsForProjection(model, stages) {
    /** @type {StageShellRun[]} */
    const runs = [];
    let cursor = 0;

    for (const stage of stages) {
        const localLeft = Math.max(0, stage.left - model.paddingLeft);
        const spacerWidth = localLeft - cursor;
        if (spacerWidth > 0) runs.push({ kind: 'spacer', width: spacerWidth });
        runs.push({
            kind: 'stage',
            si: stage.si,
            width: stage.width,
            open: stage.open,
            signature: virtualStageShellStructureSignature(stage)
        });
        cursor = localLeft + stage.width + STAGE_GAP_WIDTH;
    }
    return runs;
}

/**
 * @param {StageShellRun} run
 * @returns {string}
 */
function stageShellRunHtml(run) {
    if (run.kind === 'spacer') return stageSpacerHtml(run.width);
    return stageShellHtml(run.si, run.width);
}

/** @param {TraceLayoutModel} model */
function syncEagerStageShellsFromModel(model) {
    for (const stage of model.visibleStages) {
        const si = stage.si;
        const colEl = document.getElementById('stage-col-' + si);
        const expEl = document.getElementById('stage-exp-' + si);
        if (colEl === null || expEl === null) {
            throw new Error('Eager stage shell is missing from the generated trace');
        }
        const open = stage.open;
        setVirtualCssCustomProperty(colEl, 'display', open ? 'none' : 'flex');
        setVirtualCssCustomProperty(expEl, 'display', open ? 'flex' : 'none');
        setVirtualBoxWidth(expEl, stage.width);
        setVirtualCssCustomProperty(expEl, '--stage-width', stage.width + 'px');
    }
}

/**
 * @param {StageShellRun} run
 * @returns {string}
 */
function stageShellRunDomKey(run) {
    return run.kind === 'spacer' ? 'spacer' : 'stage-' + run.si;
}

/**
 * @param {Element} el
 * @param {StageShellRun} run
 * @returns {boolean}
 */
function stageShellElementMatches(el, run) {
    const owned = VirtualProjectionOwnership.stageRun(el);
    if (owned === undefined || stageShellRunDomKey(owned) !== stageShellRunDomKey(run)) {
        return false;
    }
    return owned.kind === 'spacer' ||
        (run.kind === 'stage' && owned.signature === run.signature);
}

/**
 * @param {Element} el
 * @returns {StageShellRun}
 */
function ownedStageShellRun(el) {
    const run = VirtualProjectionOwnership.stageRun(el);
    if (run === undefined) throw new Error('Virtual canvas contains an unowned stage shell');
    return run;
}

/**
 * @param {HTMLElement} canvas
 * @param {HTMLElement} el
 */
function removeStageShellElement(canvas, el) {
    disposePlanViewsInSubtree(el);
    canvas.removeChild(el);
}

/**
 * @param {StageShellRun} run
 * @returns {HTMLElement}
 */
function createStageShellRunElement(run) {
    const wrapper = document.createElement('div');
    wrapper.innerHTML = stageShellRunHtml(run);
    const htmlElement = requiredHtmlElement(
        wrapper.firstElementChild,
        'Stage shell renderer did not create an HTML element'
    );
    VirtualProjectionOwnership.setStageRun(htmlElement, run);
    return htmlElement;
}

/**
 * @param {HTMLElement} canvas
 * @param {string} key
 * @param {number} startIndex
 * @param {StageShellRun} run
 * @returns {HTMLElement | null}
 */
function findReusableStageShellElement(canvas, key, startIndex, run) {
    if (key === 'spacer') return null;
    for (let i = startIndex; i < canvas.children.length; i++) {
        const el = requiredHtmlElement(
            canvas.children.item(i),
            'Virtual canvas contains a non-HTML child'
        );
        if (stageShellElementMatches(el, run)) {
            return el;
        }
    }
    return null;
}

/**
 * @param {HTMLElement} el
 * @param {StageShellRun} run
 */
function syncStageShellRunElement(el, run) {
    VirtualProjectionOwnership.setStageRun(el, run);
    setVirtualBoxWidth(el, run.width);
    if (run.kind === 'spacer') return;

    const exp = /** @type {HTMLElement | null} */ (el.querySelector('.stage-exp'));
    if (exp === null) throw new Error('Mounted stage shell is missing its expanded body');
    const col = /** @type {HTMLElement | null} */ (el.querySelector('.stage-col'));
    if (col === null) throw new Error('Mounted stage shell is missing its collapsed body');
    col.style.display = run.open ? 'none' : 'flex';
    exp.style.display = run.open ? 'flex' : 'none';
    setVirtualBoxWidth(exp, run.width);
    setVirtualCssCustomProperty(exp, '--stage-width', run.width + 'px');
}

/**
 * @param {HTMLElement} canvas
 * @param {number} index
 * @returns {HTMLElement}
 */
function requiredStageShellChild(canvas, index) {
    return requiredHtmlElement(
        canvas.children.item(index),
        'Stage shell reconciliation is missing an HTML child'
    );
}

/**
 * @param {HTMLElement} canvas
 * @param {readonly StageShellRun[]} runs
 * @returns {boolean}
 */
function reconcileVirtualStageShells(canvas, runs) {
    let structural = false;
    const expectedKeys = new Set(runs.map(stageShellRunDomKey));

    for (let i = 0; i < runs.length; i++) {
        const run = runs[i];
        const key = stageShellRunDomKey(run);
        let child = canvas.children.item(i);
        let current = child === null
            ? null
            : requiredHtmlElement(child, 'Virtual canvas contains a non-HTML child');

        while (current) {
            const currentRun = ownedStageShellRun(current);
            const currentKey = stageShellRunDomKey(currentRun);
            if (currentKey === 'spacer' ? key === 'spacer' : expectedKeys.has(currentKey)) break;
            removeStageShellElement(canvas, requiredStageShellChild(canvas, i));
            structural = true;
            child = canvas.children.item(i);
            current = child === null
                ? null
                : requiredHtmlElement(child, 'Virtual canvas contains a non-HTML child');
        }

        /** @type {HTMLElement} */
        let el;
        if (current !== null &&
                stageShellRunDomKey(ownedStageShellRun(current)) === key) {
            if (stageShellElementMatches(current, run)) {
                el = current;
            } else {
                el = createStageShellRunElement(run);
                canvas.insertBefore(el, current);
                removeStageShellElement(canvas, current);
                structural = true;
            }
        } else {
            el = findReusableStageShellElement(canvas, key, i + 1, run) ||
                createStageShellRunElement(run);
            canvas.insertBefore(el, current);
            structural = true;
        }
        syncStageShellRunElement(el, run);
    }

    while (canvas.children.length > runs.length) {
        removeStageShellElement(canvas, requiredStageShellChild(canvas, runs.length));
        structural = true;
    }
    return structural;
}

/**
 * @param {TraceLayoutModel} model
 * @param {VirtualProjection} projection
 * @returns {boolean}
 */
function syncVirtualStageShells(model, projection) {
    const canvas = traceCanvasElement();

    if (!shouldVirtualizeStageShells(model)) {
        syncEagerStageShellsFromModel(model);
        virtualRuntime().mountedStageKeys = projection.stageKeys;
        return true;
    }

    const stages = projection.stages;
    virtualRuntime().mountedStageKeys = projection.stageKeys;
    const signature = virtualStageProjectionSignature(model, stages);
    if (VirtualProjectionOwnership.stageSignature(canvas) === signature) return false;

    const runs = stageShellRunsForProjection(model, stages);
    const structural = reconcileVirtualStageShells(canvas, runs);

    if (structural) bumpTraceCanvasDomGeneration();
    VirtualProjectionOwnership.setStageSignature(canvas, signature);
    return true;
}

function clearRenderedTraceShellCaches() {
    virtualRuntime().mountedStageKeys.clear();
    virtualRuntime().mountedRuleKeys.clear();
}

/** @returns {string} */
function renderedStageShellsHtml() {
    let html = '';
    for (let si = 0; si < currentStageCount(); si++) {
        if (stageVisible(si)) html += stageShellHtml(si);
    }
    return html;
}

/** @returns {HTMLElement} */
function renderTraceShellProjection() {
    const root = /** @type {HTMLElement} */ (requiredShellElement('trace-root'));

    TraceActionHover.hideTimelineHints();
    InfoTargetController.reset();
    captureMountedRulePanes();
    saveVisiblePlanViewAnchors();
    disposePlanViewsInSubtree(root);

    const virtualized = shouldVirtualizeStageShellsForCurrentTrace();
    const content = currentStageCount() === 0
        ? emptyTraceCardHtml()
        : virtualized ? '' : renderedStageShellsHtml();
    root.innerHTML = '<div class="trace-canvas" id="trace-canvas">' + content + '</div>';
    bumpTraceCanvasDomGeneration();
    clearRenderedTraceShellCaches();

    if (virtualized) {
        const model = rebuildTraceLayoutModel();
        updateVirtualRange();
        syncTraceCanvasWidth(model);
        const projection = createVirtualProjection(model, root);
        syncVirtualStageShells(model, projection);
    }

    return root;
}

export {
    clearUnmountedRuleRenderState,
    mountedRuleNeedsRender,
    renderTraceShellProjection,
    syncVirtualRowElement,
    syncVirtualStageShells
};
