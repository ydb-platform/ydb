import { htmlEscape } from './04_core_services.js';
import { traceIconSvg } from './06_icons.js';
import { TraceActionBoundary } from './11_action_contracts.js';
import { ruleHasPlanText } from './12_trace_access.js';
import { isActiveDiffRule } from './22_diff_state.js';
import { planViewMode } from './17_plan_view_state.js';

/** @import { RuleRef } from './types/model' */

/**
 * @param {RuleRef} ref
 * @returns {string}
 */
function fullscreenCloseButtonHtml(ref) {
    return '<button class="tbtn fullscreen tree-fullscreen tree-fullscreen-close" ' +
        TraceActionBoundary.actionAttr('close-rule-fullscreen-to-rule', ref.si, ref.gi, ref.ri) +
        ' title="Exit fullscreen" aria-label="Exit fullscreen">' + traceIconSvg('exit-fullscreen') + '</button>';
}

/**
 * @param {RuleRef} ref
 * @returns {string}
 */
function graphCameraControlsHtml(ref) {
    let html = '<div class="plan-graph-controls" role="group" aria-label="Graph camera">';
    for (const [command, label, title] of [['out', '−', 'Zoom out'], ['in', '+', 'Zoom in'], ['actual', '1:1', 'Actual size'], ['fit', 'Fit', 'Fit graph']]) {
        html += '<button type="button"' + TraceActionBoundary.actionAttr('graph-camera', ref.si, ref.gi, ref.ri) +
            ' data-graph-camera="' + command + '" title="' + title + '" aria-label="' + title + '">' + label + '</button>';
    }
    return html + '</div>';
}
/* The combined diff pane: always a graph, so no Tree/Graph switch or copy.
 * Diff-wide presentation lives in the diff bar, not in either pane. */

/**
 * @param {RuleRef} ref
 * @returns {string}
 */
function combinedDiffToolbarHtml(ref) {
    return '<div class="plan-tools"><div class="plan-toolbar" data-plan-mode="graph">' +
        '<div class="plan-actions">' + fullscreenCloseButtonHtml(ref) + '</div></div>' + graphCameraControlsHtml(ref) + '</div>';
}

/**
 * @param {RuleRef} ref
 * @param {string} key
 * @returns {string}
 */
function planToolbarHtml(ref, key, isPlan = true, fullscreenOnly = false) {
    const action = /** @param {Parameters<typeof TraceActionBoundary.actionAttr>[0]} name */ (name) =>
        TraceActionBoundary.actionAttr(name, ref.si, ref.gi, ref.ri);
    const mode = isPlan ? planViewMode(ref) : 'text';
    const copyLabel = mode === 'text' ? 'Copy text' : 'Copy plan as text';
    let html = '<div class="plan-tools"><div class="plan-toolbar" data-plan-mode="' + mode + '">';
    if (isPlan) {
        html += '<button type="button" class="tree-column-jump" hidden' + action('tree-column-jump') + '></button>' +
            '<div class="plan-view-switch" role="group" aria-label="Plan view">';
        const hasText = ruleHasPlanText(ref);
        for (const value of hasText ? ['text', 'tree', 'graph'] : ['tree', 'graph']) {
            html += '<button type="button"' + action('set-plan-view') + ' data-plan-mode="' + value +
                '" aria-pressed="' + (mode === value) + '"' +
                (value === 'text' && isActiveDiffRule(ref.si, ref.gi, ref.ri) ? ' hidden' : '') + '>' +
                value[0].toUpperCase() + value.slice(1) + '</button>';
        }
        html += '</div>';
    }
    html += '<div class="plan-actions"><button class="tbtn fullscreen tree-copy" id="copybtn-' + htmlEscape(key) + '"' +
        action('copy-rule-tree') + ' title="' + copyLabel + '" aria-label="' + copyLabel + '">' + traceIconSvg('copy') + '</button>';
    if (!fullscreenOnly) html += '<button class="tbtn fullscreen tree-fullscreen" id="fsbtn-' + htmlEscape(key) + '"' +
        action('toggle-rule-fullscreen') + ' title="Enter fullscreen" aria-label="Enter fullscreen">' +
        traceIconSvg('enter-fullscreen') + '</button>';
    return html + fullscreenCloseButtonHtml(ref) + '</div></div>' + (isPlan ? graphCameraControlsHtml(ref) : '') + '</div>';
}

/**
 * @param {HTMLElement} container
 * @param {RuleRef} ref
 */
function updatePlanToolbar(container, ref) {
    const toolbar = /** @type {HTMLElement | null | undefined} */ (container.parentElement?.querySelector(':scope > .plan-tools > .plan-toolbar'));
    if (!toolbar) return;
    const mode = planViewMode(ref);
    toolbar.dataset.planMode = mode;
    const copy = /** @type {HTMLElement | null} */ (toolbar.querySelector('.tree-copy'));
    if (copy && !copy.dataset.copyFeedbackToken) {
        copy.title = mode === 'text' ? 'Copy text' : 'Copy plan as text';
        copy.setAttribute('aria-label', copy.title);
    }
    for (const button of /** @type {NodeListOf<HTMLElement>} */ (toolbar.querySelectorAll('[data-trace-action="set-plan-view"]'))) {
        if (button.dataset.planMode === 'text') button.hidden = !ruleHasPlanText(ref) || isActiveDiffRule(ref.si, ref.gi, ref.ri);
        button.setAttribute('aria-pressed', String(button.dataset.planMode === mode));
    }
}

export { combinedDiffToolbarHtml, planToolbarHtml, updatePlanToolbar };
