import { RuleRefs } from './02_trace_store.js';
import { htmlEscape } from './04_core_services.js';
import { traceIconSvg } from './06_icons.js';
import { TraceActionBoundary } from './11_action_contracts.js';
import {
    effectiveRuleOpen,
    ruleDisplayName,
    ruleIsTextTile,
    ruleRef,
    ruleState,
    traceRuleStageOrdinal,
    traceRuleType,
    traceStageName
} from './12_trace_access.js';
import { virtualStyle, virtualStyleAttr } from './14_projection_state.js';
import { ruleFeatureButtonState, ruleFeatureButtonStateAttrs } from './17_tree_projection.js';
import { planToolbarHtml } from './17_plan_toolbar.js';
import { ruleHasFeature, ruleHasInfo, shouldShowRuleInfoPanelShell } from './18_rule_features.js';
import { infoPanelHeightHtmlAttributes, infoPanelResizerHtml } from './18_rule_panel_projection.js';
import { ruleInfoPanelPreferredHeight } from './18_rule_panel_state.js';
import { diffRuntime } from './22_diff_runtime.js';
import {
    activeDeltaPair,
    activeDiffPairKey,
    deltaButtonTitle,
    deltaPairForRule,
    diffSideButtonTitle,
    diffSideForRule,
    diffSideUnavailableReason
} from './22_diff_state.js';

/** @import { DiffSelectionSide, RuleDomScope, TraceLayoutRange, TraceLayoutRow } from './types/layout' */
/** @import { TraceRuleLayoutInterval, TraceRuleLayoutItem, VirtualRowProjection } from './types/layout' */
/** @import { VirtualRowRun } from './types/layout' */
/** @import { RuleRef } from './types/model' */
/** @import { RuleFeature } from './types/runtime' */

/* Rule HTML projection with virtual row-run modeling. */

/**
 * @param {number} width
 * @returns {string}
 */
function spacerHtml(width) {
    if (width <= 0) return '';
    return '<div class="rule-virtual-spacer" aria-hidden="true"' +
           ' style="' + virtualStyle(width, 0) + '"></div>';
}

/**
 * @param {string} prefix
 * @param {RuleRef} ref
 * @param {RuleDomScope} scope
 * @returns {string}
 */
function scopedRuleDomId(prefix, ref, scope) {
    const id = ref.si + '-' + ref.gi + '-' + ref.ri;
    return prefix + '-' + (scope === '' ? '' : scope + '-') + id;
}

/**
 * @param {RuleRef} ref
 * @param {RuleDomScope} scope
 * @returns {string}
 */
function scopedRuleKey(ref, scope) {
    return (scope === '' ? '' : scope + '-') +
        ref.si + '-' + ref.gi + '-' + ref.ri;
}

/**
 * @param {RuleRef} ref
 * @returns {string}
 */
function ruleInfoPanelIdentityHtmlAttributes(ref) {
    return ' data-rule-si="' + ref.si + '"' +
        ' data-rule-gi="' + ref.gi + '"' +
        ' data-rule-ri="' + ref.ri + '"';
}

const FEATURE_CONTROLS = /** @type {const} */ ({
    fields: { id: 'fieldbtn', title: 'Toggle fields', icon: 'info' },
    pinned: { id: 'pinbtn', title: 'Toggle pinned fields', icon: 'drawing-pin' },
    info: { id: 'infobtn', title: 'Toggle info', icon: 'file-text' }
});

// Only the single-rule controls own scoped ids. A comparison can contain
// the same rule twice, and a combined comparison always renders a graph.

/**
 * @param {RuleRef} ref
 * @param {RuleFeature} feature
 * @param {RuleDomScope | null} scope
 * @param {'a' | 'b'} [combinedSide]
 * @returns {string}
 */
function ruleFeatureButtonHtml(ref, feature, scope, combinedSide) {
    const control = FEATURE_CONTROLS[feature];
    const title = (combinedSide ? combinedSide.toUpperCase() + ': ' : '') + control.title;
    const available = ruleHasFeature(ref.si, ref.gi, ref.ri, feature);
    const state = ruleFeatureButtonStateAttrs(available &&
        ruleFeatureButtonState(feature, ref.si, ref.gi, ref.ri, combinedSide !== undefined));
    return '<button class="tbtn icon' + state.className + '"' +
           (scope === null ? '' : ' id="' + scopedRuleDomId(control.id, ref, scope) + '"') +
           (available ? '' : ' disabled') +
           TraceActionBoundary.actionAttr(
               TraceActionBoundary.ruleFeatureActionName(feature),
               ref.si,
               ref.gi,
               ref.ri
           ) +
           ' title="' + title + '" aria-label="' + title +
           '" aria-pressed="' + state.pressed + '">' +
           traceIconSvg(control.icon) + '</button>';
}

/**
 * @param {RuleRef} ref
 * @returns {boolean}
 */
function deltaButtonActive(ref) {
    return activeDeltaPair() !== null && RuleRefs.same(diffRuntime().diffB, ref.si, ref.gi, ref.ri);
}

/**
 * @param {RuleRef} ref
 * @returns {string}
 */
function deltaButtonHtml(ref) {
    const active = deltaButtonActive(ref);
    const title = deltaButtonTitle(ref);
    return '<button class="tbtn ab delta' + (active ? ' selected-delta' : '') + '"' +
           TraceActionBoundary.actionAttr('compare-previous-rule', ref.si, ref.gi, ref.ri) +
           (active || deltaPairForRule(ref) !== null ? '' : ' disabled') +
           ' title="' + htmlEscape(title) + '" aria-label="' + htmlEscape(title) +
           '" aria-pressed="' + active + '">&#x2206;</button>';
}

/** @returns {string} */
function diffSpinnerHtml() {
    return '<span class="diff-spinner" aria-hidden="true"></span>';
}

/**
 * @param {RuleRef} ref
 * @param {DiffSelectionSide} side
 * @returns {boolean}
 */
function diffButtonPendingForRef(ref, side) {
    const runtime = diffRuntime();
    const job = runtime.pendingDiffJob;
    const a = runtime.diffA;
    const b = runtime.diffB;
    if (job === null || a === null || b === null) return false;
    if (job.pairKey !== activeDiffPairKey()) return false;
    return side === 'a'
        ? RuleRefs.same(a, ref.si, ref.gi, ref.ri)
        : RuleRefs.same(b, ref.si, ref.gi, ref.ri);
}

/**
 * @param {RuleRef} ref
 * @param {DiffSelectionSide} side
 * @returns {string}
 */
function diffButtonContentHtml(ref, side) {
    return diffButtonPendingForRef(ref, side) ? diffSpinnerHtml() : side.toUpperCase();
}

/**
 * @param {RuleRef} ref
 * @param {DiffSelectionSide} side
 * @returns {string}
 */
function diffButtonPendingClass(ref, side) {
    return diffButtonPendingForRef(ref, side) ? ' diff-pending' : '';
}

/**
 * @param {RuleRef} ref
 * @param {DiffSelectionSide} side
 * @returns {string}
 */
function diffButtonAvailabilityHtmlAttributes(ref, side) {
    const unavailable = diffSideUnavailableReason(ref, side);
    const title = diffSideButtonTitle(ref, side);
    return (unavailable ? ' disabled' : '') +
        ' title="' + htmlEscape(title) + '" aria-label="' + htmlEscape(title) + '"';
}

function updateDiffSelectionButtonContent() {
    const buttons = /** @type {NodeListOf<HTMLButtonElement>} */ (document.querySelectorAll(
        '[data-trace-action="set-diff-a"], [data-trace-action="set-diff-b"]'
    ));
    for (const btn of buttons) {
        /** @type {DiffSelectionSide} */
        const side = btn.dataset.traceAction === 'set-diff-a'
            ? 'a'
            : 'b';
        const ref = ruleRef(
            Number(btn.dataset.si),
            Number(btn.dataset.gi),
            Number(btn.dataset.ri)
        );
        const pending = diffButtonPendingForRef(ref, side);
        const unavailable = diffSideUnavailableReason(ref, side);
        const title = diffSideButtonTitle(ref, side);
        btn.innerHTML = pending ? diffSpinnerHtml() : side.toUpperCase();
        btn.classList.toggle('diff-pending', pending);
        btn.disabled = unavailable !== '';
        btn.title = title;
        btn.setAttribute('aria-label', title);
    }
    for (const btn of /** @type {NodeListOf<HTMLButtonElement>} */ (document.querySelectorAll('[data-trace-action="compare-previous-rule"]'))) {
        const ref = ruleRef(Number(btn.dataset.si), Number(btn.dataset.gi), Number(btn.dataset.ri));
        const active = deltaButtonActive(ref);
        const title = deltaButtonTitle(ref);
        btn.classList.toggle('selected-delta', active);
        btn.setAttribute('aria-pressed', String(active));
        btn.disabled = !active && deltaPairForRule(ref) === null;
        btn.title = title;
        btn.setAttribute('aria-label', title);
    }
}

/**
 * @param {RuleRef} ref
 * @param {RuleDomScope} [scope]
 * @returns {string}
 */
function ruleTitleBarHtml(ref, scope = '') {
    const isPlan = !ruleIsTextTile(ref);
    let html = '<div class="rule-title-bar"' +
               TraceActionBoundary.actionAttr('toggle-rule', ref.si, ref.gi, ref.ri) + '>';
    html += '<div class="title-left">';
    const fold = scope === '' ? ' role="button" tabindex="0" aria-expanded="true"' : '';
    html += '<div class="rule-title"' + fold + '>' + ruleTitleHtml(ref, scope === 'fs') + '</div>';

    if (isPlan) {
        html += ruleFeatureButtonHtml(ref, 'fields', scope);
        html += ruleFeatureButtonHtml(ref, 'pinned', scope);
    }
    if (ruleHasInfo(ref)) {
        html += ruleFeatureButtonHtml(ref, 'info', scope);
    }

    html += '</div><div class="title-right">';
    if (isPlan) {
        html += deltaButtonHtml(ref);
        html += '<button class="tbtn ab' +
                (RuleRefs.same(diffRuntime().diffA, ref.si, ref.gi, ref.ri) ? ' selected-a' : '') +
                diffButtonPendingClass(ref, 'a') +
                '" id="' + scopedRuleDomId('abtn', ref, scope) + '"' +
                TraceActionBoundary.actionAttr('set-diff-a', ref.si, ref.gi, ref.ri) +
                diffButtonAvailabilityHtmlAttributes(ref, 'a') + '>' +
                diffButtonContentHtml(ref, 'a') + '</button>';
        html += '<button class="tbtn ab' +
                (RuleRefs.same(diffRuntime().diffB, ref.si, ref.gi, ref.ri) ? ' selected-b' : '') +
                diffButtonPendingClass(ref, 'b') +
                '" id="' + scopedRuleDomId('bbtn', ref, scope) + '"' +
                TraceActionBoundary.actionAttr('set-diff-b', ref.si, ref.gi, ref.ri) +
                diffButtonAvailabilityHtmlAttributes(ref, 'b') + '>' +
                diffButtonContentHtml(ref, 'b') + '</button>';
    }
    html += '</div></div>';
    return html;
}

/**
 * @param {RuleRef} ref
 * @param {RuleDomScope} [scope]
 * @returns {string}
 */
function ruleInfoPanelShellHtml(ref, scope = '') {
    if (!ruleHasInfo(ref)) return '';
    const key = scopedRuleKey(ref, scope);
    const visible = shouldShowRuleInfoPanelShell(ref.si, ref.gi, ref.ri);
    const savedHeight = ruleInfoPanelPreferredHeight(ref);
    const panelAttributes = visible
        ? infoPanelHeightHtmlAttributes(savedHeight ?? undefined)
        : '';
    return infoPanelResizerHtml(visible) +
           '<div class="rule-info-panel' + (visible ? ' visible' : '') +
           '" id="info-' + key + '"' +
           ruleInfoPanelIdentityHtmlAttributes(ref) + panelAttributes + '>' +
           '<div class="rule-info-content" id="info-content-' + key + '"></div></div>';
}

/**
 * @param {number} value
 * @returns {string}
 */
function formatCollapsedCount(value) {
    value = Math.max(0, Math.floor(value));
    if (value < 1000) return String(value);

    const units = [
        { suffix: 'm', value: 1000000 },
        { suffix: 'k', value: 1000 }
    ];
    for (const unit of units) {
        if (value < unit.value) continue;

        const compact = Math.floor(value / unit.value);
        if (compact < 100) return compact + unit.suffix;
        return '99' + unit.suffix + '+';
    }

    return String(value);
}

/**
 * @param {RuleRef} ref
 * @returns {string}
 */
function collapsedRuleNumberLabel(ref) {
    return formatCollapsedCount(traceRuleStageOrdinal(ref.si, ref.gi, ref.ri) + 1);
}

/**
 * @param {RuleRef} ref
 * @param {RuleDomScope} [scope]
 * @returns {string}
 */
function ruleCellBodyHtml(ref, scope = '') {
    const name = ruleDisplayName(ref);
    const num = traceRuleStageOrdinal(ref.si, ref.gi, ref.ri) + 1;
    if (!scope && !effectiveRuleOpen(ref.si, ref.gi, ref.ri)) {
        return '<div class="rule-col-wrap" role="button" tabindex="0" aria-expanded="false" aria-label="Rule ' + num + '. ' + htmlEscape(name) + '">' +
           '<div class="rule-col-num" title="Rule ' + num + '">' +
           collapsedRuleNumberLabel(ref) + '</div>' +
           '<div class="rule-col-text" data-search-kind="rule" data-search-label="' +
           htmlEscape(name) + '" data-search-si="' + ref.si + '" data-search-gi="' +
           ref.gi + '" data-search-ri="' + ref.ri + '">' + htmlEscape(name) + '</div>' +
           '</div>';
    }

    const key = scopedRuleKey(ref, scope);
    const isText = ruleIsTextTile(ref);
    return '<div class="rule-exp-wrap">' +
           ruleTitleBarHtml(ref, scope) +
           '<div class="rule-content">' +
           '<div class="rule-tree-pane">' +
           planToolbarHtml(ref, key, !isText, scope === 'fs') +
           '<div class="rule-tree-wrap" id="tree-' + key + '"></div>' +
           '</div>' +
           ruleInfoPanelShellHtml(ref, scope) +
           '</div>' +
           '</div>' +
           '<div class="rule-resize-handle" title="Drag to resize rule tiles; double-click to reset"></div>';
}

/**
 * @param {TraceRuleLayoutItem} item
 * @returns {string}
 */
function renderRuleCellHtml(item) {
    const ref = ruleRef(item.si, item.gi, item.ri);
    const state = ruleState(item.si, item.gi, item.ri);
    const classes = 'rule-cell ' + (state.open ? 'expanded' : 'collapsed') +
        (ruleIsTextTile(ref) ? ' text-rule' : '') +
        (diffSideForRule(item.si, item.gi, item.ri) ? ' diff-rule' : '');
    return '<div class="' + classes + '" id="rule-' + item.key +
               '"' + TraceActionBoundary.actionAttr('collapsed-rule-click', ref.si, ref.gi, ref.ri) +
               virtualStyleAttr(item.width, item.gapAfter) + '>' +
               ruleCellBodyHtml(ref) +
               '</div>';
}

/**
 * @param {TraceRuleLayoutItem} item
 * @returns {string}
 */
function ruleRunSignature(item) {
    const ref = ruleRef(item.si, item.gi, item.ri);
    return [
        'R',
        item.key,
        traceRuleType(item.si, item.gi, item.ri),
        effectiveRuleOpen(item.si, item.gi, item.ri) ? 'o' : 'c',
        // Its visibility changes in place: replacing the cell discards a
        // live graph (and starts another layout) on every panel toggle.
        ruleHasInfo(ref) ? 'info-shell' : '',
        diffSideForRule(item.si, item.gi, item.ri) || '',
        RuleRefs.same(diffRuntime().diffA, item.si, item.gi, item.ri) ? 'a' : '',
        RuleRefs.same(diffRuntime().diffB, item.si, item.gi, item.ri) ? 'b' : ''
    ].join(':');
}

/**
 * @param {TraceLayoutRow} row
 * @param {TraceLayoutRange} range
 * @returns {number}
 */
function firstRowItemIntersectingRange(row, range) {
    let lo = 0;
    let hi = row.items.length;
    while (lo < hi) {
        const mid = (lo + hi) >> 1;
        const item = row.items[mid];
        const right = item.globalLeft + item.width;
        if (right >= range.left) hi = mid;
        else lo = mid + 1;
    }
    return lo;
}

/**
 * @param {TraceLayoutRow} row
 * @param {TraceRuleLayoutInterval} interval
 * @returns {number | null}
 */
function forcedRowItemIndex(row, interval) {
    if (interval.right < row.globalLeft ||
            interval.left > row.globalLeft + row.width) return null;

    const index = firstRowItemIntersectingRange(row, interval);
    if (index === row.items.length) return null;
    const item = row.items[index];
    if (item.globalLeft > interval.left ||
            item.globalLeft + item.width < interval.right) return null;
    return index;
}

/**
 * @param {TraceLayoutRow} row
 * @param {VirtualRowProjection} projection
 * @returns {number[]}
 */
function projectedRowItemIndexes(row, projection) {
    /** @type {Set<number>} */
    const indexes = new Set();
    const start = firstRowItemIntersectingRange(row, projection.range);
    for (let index = start; index < row.items.length; index++) {
        const item = row.items[index];
        if (item.globalLeft > projection.range.right) break;
        indexes.add(index);
    }
    for (const interval of projection.forcedRules) {
        const index = forcedRowItemIndex(row, interval);
        if (index !== null) indexes.add(index);
    }
    return [...indexes].sort(function(a, b) { return a - b; });
}

/**
 * @param {TraceLayoutRow} row
 * @param {VirtualRowProjection} projection
 * @returns {VirtualRowRun[]}
 */
function virtualRowRuns(row, projection) {
    /** @type {VirtualRowRun[]} */
    const runs = [];
    let cursor = row.globalLeft;

    /** @param {number} width */
    function addSpacer(width) {
        if (width <= 0) return;
        runs.push({ kind: 'spacer', width, signature: 'spacer' });
    }

    for (const index of projectedRowItemIndexes(row, projection)) {
        const item = row.items[index];
        addSpacer(item.globalLeft - cursor);
        runs.push({
            kind: 'rule',
            item: item,
            width: item.width,
            marginRight: item.gapAfter,
            signature: ruleRunSignature(item)
        });
        cursor = item.globalLeft + item.width + item.gapAfter;
    }

    addSpacer(row.globalLeft + row.width - cursor);
    return runs;
}

/**
 * @param {RuleRef} ref
 * @param {boolean} showStage
 * @returns {string}
 */
function ruleTitleHtml(ref, showStage) {
    /** @type {string} */
    const name = ruleDisplayName(ref);
    /** @type {number} */
    const num = traceRuleStageOrdinal(ref.si, ref.gi, ref.ri) + 1;
    const stage = showStage ? htmlEscape(traceStageName(ref.si)) : '';
    const location = stage ? '<span class="diff-stage" title="' + stage + '">' + stage + '</span>' +
        '<span class="diff-separator" aria-hidden="true">›</span>' : '';
    return location + '<span class="rule-num">' + num + '.</span>' +
           '<span class="rule-title-name" title="' + htmlEscape(name) + '" data-search-kind="rule" ' +
           'data-search-si="' + ref.si + '" data-search-gi="' + ref.gi +
           '" data-search-ri="' + ref.ri + '" ' +
           'data-search-label="' + htmlEscape(name) + '">' +
           htmlEscape(name) + '</span>';
}

export {
    diffButtonAvailabilityHtmlAttributes,
    diffButtonContentHtml,
    diffButtonPendingClass,
    firstRowItemIntersectingRange,
    deltaButtonHtml,
    renderRuleCellHtml,
    ruleCellBodyHtml,
    ruleFeatureButtonHtml,
    ruleInfoPanelIdentityHtmlAttributes,
    ruleInfoPanelShellHtml,
    scopedRuleKey,
    spacerHtml,
    updateDiffSelectionButtonContent,
    virtualRowRuns,
    ruleTitleHtml
};
