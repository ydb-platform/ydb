import { TraceSearch, htmlEscape } from './04_core_services.js';
import { TraceActionBoundary } from './11_action_contracts.js';
import {
    currentTraceStore,
    forEachRule,
    ruleIsTextTile,
    ruleRef,
    traceHasEmptyStages,
    traceNodeFields,
    tracePinnedFieldPresets
} from './12_trace_access.js';
import {
    activePinnedFieldKeys,
    effectiveRuleFeature,
    pinnedFieldCount,
    showEmptyStages
} from './12_trace_field_preferences.js';
import { planViewMode, requestedPlanPositionStability } from './17_plan_view_state.js';
import { ruleFeatureButtonState, ruleFeatureButtonStateAttrs } from './17_tree_projection.js';
import { ruleHasFeature, shouldShowRuleInfoPanelShell } from './18_rule_features.js';
import { projectPreferredInfoPanelHeight } from './18_rule_panel_projection.js';
import { ruleInfoPanelPreferredHeight } from './18_rule_panel_state.js';
import { requestRuleInfoRenderIfVisible } from './18_rule_ui_info.js';

/** @import { FeatureBulkStatus } from './types/details' */
/** @import { TraceFieldDefinition, TraceFieldPreset } from './types/model' */
/** @import { RuleFeature } from './types/runtime' */

/* Rule feature and field-selection controls. */

/* Every copy of a rule's feature toggles (inline, fullscreen, comparison
 * headers and combined controls) shows the same state. */

/**
 * @param {RuleFeature} feature
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 */
function updateFeatureButton(feature, si, gi, ri) {
    const available = ruleHasFeature(si, gi, ri, feature);
    const selector = '[data-trace-action="' + TraceActionBoundary.ruleFeatureActionName(feature) +
        '"][data-si="' + si + '"][data-gi="' + gi + '"][data-ri="' + ri + '"]';
    for (const button of /** @type {NodeListOf<HTMLButtonElement>} */ (document.querySelectorAll(selector))) {
        const graph = button.closest('.combined-source-controls') !== null;
        const state = ruleFeatureButtonStateAttrs(available && ruleFeatureButtonState(feature, si, gi, ri, graph));
        button.disabled = !available;
        button.classList.toggle('active', state.className === ' active');
        button.classList.toggle('mixed', state.className === ' mixed');
        button.setAttribute('aria-pressed', state.pressed);
    }
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 */
function updateRuleFeatureButtons(si, gi, ri) {
    updateFeatureButton('fields', si, gi, ri);
    updateFeatureButton('pinned', si, gi, ri);
    updateRuleInfoDisplay(si, gi, ri);
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 */
function updateRuleInfoDisplay(si, gi, ri) {
    const panel = document.getElementById('info-' + si + '-' + gi + '-' + ri);
    const infoAvailable = ruleHasFeature(si, gi, ri, 'info');
    if (panel) {
        updateFeatureButton('info', si, gi, ri);
        const visible = shouldShowRuleInfoPanelShell(si, gi, ri);
        panel.classList.toggle('visible', visible);
        const previous = panel.previousElementSibling;
        if (previous?.classList.contains('info-panel-resizer')) {
            previous.classList.toggle('hidden', !visible);
        }
        if (visible) {
            const savedHeight = ruleInfoPanelPreferredHeight(ruleRef(si, gi, ri));
            projectPreferredInfoPanelHeight(panel, savedHeight);
            requestRuleInfoRenderIfVisible(si, gi, ri);
        }
        if (!infoAvailable) removeRuleInfoPanelShellElement(panel);
    }
}

/** @param {HTMLElement} panel */
function removeRuleInfoPanelShellElement(panel) {
    const previous = panel.previousElementSibling;
    if (previous?.classList.contains('info-panel-resizer')) previous.remove();
    panel.remove();
}

/**
 * @param {RuleFeature} feature
 * @returns {FeatureBulkStatus}
 */
function featureBulkStatus(feature) {
    let total = 0;
    let visible = 0;

    if (feature === 'pinned' && pinnedFieldCount() === 0) {
        return { total: 0, visible: 0 };
    }

    forEachRule(/** @param {number} si @param {number} gi @param {number} ri */ function(si, gi, ri) {
        if (!ruleHasFeature(si, gi, ri, feature)) return;
        total++;
        if (effectiveRuleFeature(si, gi, ri, feature)) visible++;
    });

    return { total: total, visible: visible };
}

/* Tree/Graph is active when every plan tile already uses that view. */
/** @returns {boolean} */
function updatePlanViewBulkControls() {
    const counts = { text: 0, tree: 0, graph: 0 };
    forEachRule(/** @param {number} si @param {number} gi @param {number} ri */ function(si, gi, ri) {
        const ref = ruleRef(si, gi, ri);
        if (!ruleIsTextTile(ref)) counts[planViewMode(ref)]++;
    });
    const total = counts.text + counts.tree + counts.graph;
    const row = /** @type {HTMLElement | null} */ (document.querySelector('[data-plan-view-row]'));
    if (row) row.hidden = total === 0;
    const positionRow = /** @type {HTMLElement | null} */ (document.querySelector('[data-plan-position-row]'));
    if (positionRow) positionRow.hidden = total === 0;
    for (const button of /** @type {NodeListOf<HTMLButtonElement>} */ (document.querySelectorAll('[data-plan-position-row] button[data-visible]'))) {
        const active = requestedPlanPositionStability() === (button.dataset.visible === 'true');
        button.disabled = total === 0;
        button.setAttribute('aria-pressed', String(active));
        button.classList.toggle('active', active);
    }
    for (const button of /** @type {NodeListOf<HTMLButtonElement>} */ (document.querySelectorAll('[data-trace-action="set-all-plan-views"]'))) {
        const active = total > 0 && counts[button.dataset.planMode === 'graph' ? 'graph' : 'tree'] === total;
        button.disabled = total === 0;
        button.classList.toggle('active', active);
        button.setAttribute('aria-pressed', active ? 'true' : 'false');
    }
    return total > 0;
}

function updateBulkDetailControls() {
    /** @type {readonly RuleFeature[]} */
    const features = ['fields', 'pinned', 'info'];
    let visibleRows = 0;

    for (const feature of features) {
        const status = featureBulkStatus(feature);
        const row = /** @type {HTMLElement | null} */ (document.querySelector(
            '[data-detail-row="' + feature + '"]'
        ));
        const showBtn = /** @type {HTMLButtonElement | null} */ (document.querySelector(
            '[data-detail-feature="' + feature + '"][data-detail-action="show"]'
        ));
        const hideBtn = /** @type {HTMLButtonElement | null} */ (document.querySelector(
            '[data-detail-feature="' + feature + '"][data-detail-action="hide"]'
        ));
        const disabled = status.total === 0;
        const showActive = !disabled && status.visible === status.total;
        const hideActive = !disabled && status.visible === 0;

        if (!disabled) visibleRows++;
        if (row) row.hidden = disabled;
        if (showBtn) {
            showBtn.disabled = disabled;
            showBtn.classList.toggle('active', showActive);
            showBtn.setAttribute('aria-pressed', showActive ? 'true' : 'false');
        }
        if (hideBtn) {
            hideBtn.disabled = disabled;
            hideBtn.classList.toggle('active', hideActive);
            hideBtn.setAttribute('aria-pressed', hideActive ? 'true' : 'false');
        }
    }

    if (updatePlanViewBulkControls()) visibleRows++;
    if (updateEmptyStageControls()) visibleRows++;
    updatePinnedFieldControls();

    const detailSection = /** @type {HTMLElement | null} */ (document.querySelector(
        '[data-settings-section="details"]'
    ));
    if (detailSection) detailSection.hidden = visibleRows === 0;
}

const PINNED_FIELDS_FILTER_MIN_FIELDS = 9;

/**
 * @param {TraceFieldDefinition} field
 * @param {boolean} checked
 * @returns {string}
 */
function fieldSelectionRowHtml(
    field,
    checked,
) {
    const soloTitle = htmlEscape('Pin only ' + field.label);
    return '<div class="pinned-field-row"><label>' +
           '<input type="checkbox" data-trace-action="toggle-pinned-field" ' +
           'data-pinned-field-key="' + htmlEscape(field.key) + '"' +
           (checked ? ' checked' : '') + '>' +
           '<span class="pinned-field-label">' + htmlEscape(field.label) + '</span></label>' +
           '<button type="button" class="pinned-field-only" ' +
           'data-trace-action="solo-pinned-field" ' +
           'data-pinned-field-key="' + htmlEscape(field.key) + '" ' +
           'title="' + soloTitle + '" aria-label="' + soloTitle + '">only</button></div>';
}

// Field definitions are shared by every projection of the current trace store.
// Keep the controls mounted when only their selection changes.
/** @type {WeakMap<HTMLElement, readonly TraceFieldDefinition[]>} */
const renderedFieldLists = new WeakMap();

/**
 * @param {HTMLElement} list
 * @param {readonly TraceFieldDefinition[]} fields
 * @param {Set<string>} active
 */
function updateFieldList(list, fields, active) {
    if (renderedFieldLists.get(list) !== fields) {
        list.innerHTML = fields.map(field => fieldSelectionRowHtml(field, active.has(field.key))).join('');
        renderedFieldLists.set(list, fields);
        return;
    }
    for (const [index, input] of list.querySelectorAll('input').entries()) {
        input.checked = active.has(fields[index].key);
    }
}

/**
 * @param {TraceFieldPreset} preset
 * @param {number} index
 * @returns {string}
 */
function fieldPresetButtonHtml(
    preset,
    index,
) {
    return '<button type="button" class="pinned-fields-action pinned-fields-preset" ' +
           'data-trace-action="apply-pinned-field-preset" data-pinned-field-preset-index="' + index + '" ' +
           'title="' + htmlEscape('Pin ' + preset.label) + '">' +
           htmlEscape(preset.label) + '</button>';
}

/**
 * @param {string} inputId
 * @param {string} listId
 */
function applyFieldControlFilter(inputId, listId) {
    const input = /** @type {HTMLInputElement | null} */ (document.querySelector('#' + inputId));
    const list = document.getElementById(listId);
    if (!list) return;
    filterFieldControlRows(list, input && !input.hidden ? input.value.trim() : '');
}

/**
 * @param {HTMLElement} list
 * @param {string} query
 */
function filterFieldControlRows(list, query) {
    const rows = /** @type {NodeListOf<HTMLElement>} */ (list.querySelectorAll('.pinned-field-row'));
    let matches = 0;
    for (const row of rows) {
        const label = /** @type {HTMLElement | null} */ (row.querySelector('.pinned-field-label'));
        if (!label) throw new Error('Field control row is missing its label');
        row.hidden = query.length > 0 &&
            TraceSearch.countOccurrences(label.textContent, query) === 0;
        if (!row.hidden) matches++;
    }
    const empty = /** @type {HTMLElement | null | undefined} */ (list.parentElement?.querySelector('.field-filter-empty'));
    if (empty) empty.hidden = query.length === 0 || matches > 0;
}

function applyPinnedFieldsFilter() {
    applyFieldControlFilter('pinned-fields-filter', 'pinned-fields-list');
}

function updatePinnedFieldControls() {
    const section = /** @type {HTMLElement | null} */ (document.querySelector(
        '[data-settings-section="pinned-fields"]'
    ));
    const list = document.getElementById('pinned-fields-list');
    const menu = document.getElementById('pinned-fields-menu');
    const button = /** @type {HTMLButtonElement | null} */ (document.querySelector('#pinned-fields-button'));
    const summary = document.getElementById('pinned-fields-summary');
    if (!section || !list) return;

    /** @type {TraceFieldDefinition[]} */
    const fields = traceNodeFields();
    const hasFields = fields.length > 0 && !currentTraceStore().comparisonFields;
    section.hidden = !hasFields;
    if (!hasFields) {
        list.innerHTML = '';
        renderedFieldLists.delete(list);
        if (menu) menu.hidden = true;
        if (button) {
            button.classList.remove('active');
            button.setAttribute('aria-expanded', 'false');
        }
        if (summary) summary.textContent = 'Default';
        return;
    }

    /** @type {string[]} */
    const active = activePinnedFieldKeys();
    const activeSet = new Set(active);

    updateFieldList(list, fields, activeSet);

    const filter = /** @type {HTMLInputElement | null} */ (document.querySelector('#pinned-fields-filter'));
    if (filter) {
        const filterVisible = fields.length >= PINNED_FIELDS_FILTER_MIN_FIELDS;
        filter.hidden = !filterVisible;
        if (!filterVisible) filter.value = '';
    }
    applyPinnedFieldsFilter();

    if (summary) {
        const preset = tracePinnedFieldPresets().find(p => p.keys.length === active.length &&
            p.keys.every((key, index) => key === active[index]));
        summary.textContent = preset?.label ?? active.length + ' / ' + fields.length;
    }

    /** @type {TraceFieldPreset[]} */
    const presets = tracePinnedFieldPresets();
    const actions = /** @type {HTMLElement | null} */ (section.querySelector('.pinned-fields-actions'));
    if (actions) {
        let actionHtml = '';
        for (let index = 0; index < presets.length; index++) {
            actionHtml += fieldPresetButtonHtml(presets[index], index);
        }
        updateFieldActions(actions, actionHtml);
    }
}

const FIELD_CONTROL_IDENTITY_ATTRIBUTES = /** @type {const} */ ([
    'data-trace-action', 'data-pinned-field-preset-index', 'data-visible'
]);

/**
 * @param {Element} element
 * @returns {string}
 */
function fieldControlIdentity(element) {
    return FIELD_CONTROL_IDENTITY_ATTRIBUTES.map(name => element.getAttribute(name) ?? '').join('\u0000');
}

/** @type {WeakMap<HTMLElement, string>} */
const renderedFieldActions = new WeakMap();

/**
 * @param {HTMLElement} panel
 * @param {string} html
 */
function updateFieldActions(panel, html) {
    if (renderedFieldActions.get(panel) === html) return;
    const active = document.activeElement;
    const identity = active && panel.contains(active) ? fieldControlIdentity(active) : null;
    panel.innerHTML = html;
    panel.hidden = !html;
    renderedFieldActions.set(panel, html);
    if (identity !== null) {
        const buttons = Array.from(panel.querySelectorAll('button'));
        const next = buttons.find(button => fieldControlIdentity(button) === identity) ?? buttons.at(0);
        next?.focus({ preventScroll: true });
    }
}

/** @returns {boolean} */
function updateEmptyStageControls() {
    const row = /** @type {HTMLElement | null} */ (document.querySelector('[data-empty-stages-row]'));
    const showBtn = /** @type {HTMLButtonElement | null} */ (document.querySelector(
        '[data-empty-stages-action="show"]'
    ));
    const hideBtn = /** @type {HTMLButtonElement | null} */ (document.querySelector(
        '[data-empty-stages-action="hide"]'
    ));
    const hasEmpty = traceHasEmptyStages();
    const visible = showEmptyStages();

    if (row) row.hidden = !hasEmpty;
    if (showBtn) {
        showBtn.disabled = !hasEmpty;
        showBtn.classList.toggle('active', hasEmpty && visible);
        showBtn.setAttribute('aria-pressed', hasEmpty && visible ? 'true' : 'false');
    }
    if (hideBtn) {
        hideBtn.disabled = !hasEmpty;
        hideBtn.classList.toggle('active', hasEmpty && !visible);
        hideBtn.setAttribute('aria-pressed', hasEmpty && !visible ? 'true' : 'false');
    }

    return hasEmpty;
}

export {
    applyPinnedFieldsFilter,
    updateBulkDetailControls,
    updateEmptyStageControls,
    updateRuleFeatureButtons,
    updateRuleInfoDisplay
};
