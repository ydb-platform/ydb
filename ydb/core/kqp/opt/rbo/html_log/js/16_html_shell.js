import { TraceDocuments, traceDataRoot, traceDataTraces } from './01_trace_document.js';
import { htmlEscape } from './04_core_services.js';
import { traceIconSvg } from './06_icons.js';
import { TraceActionBoundary } from './11_action_contracts.js';
import { effectiveStageOpen, stageHasRules, traceStageName, traceStageRuleCount } from './12_trace_access.js';
import { activeTraceSelection, traceSelectionTitle } from './12_trace_selection.js';
import { virtualStyle } from './14_projection_state.js';

/** @import { RuleFeature } from './types/runtime' */

/* ══════════════════════════════════════════════════════════════
   Application shell
   ══════════════════════════════════════════════════════════════ */

const cycleLabels = /** @type {const} */ ([
    'Collapse All',
    'Expand Stages',
    'Expand All'
]);

/* Previous/next change of the active comparison; the top bar and the
 * fullscreen comparison bar each carry one. */
// Allow large change positions to wrap between the two numbers in compact bars.
/** @returns {string} */
function diffCountHtml(count = '') {
    return htmlEscape(count).replace('/', '/<wbr>');
}

/** @returns {string} */
function diffChangeStepperHtml() {
    const step = /** @param {-1 | 1} direction @param {string} label @param {string} glyph */ (direction, label, glyph) =>
        '<button class="diff-chip-btn" data-trace-action="diff-change-step" data-direction="' + direction +
        '" title="' + label + '" aria-label="' + label + '" disabled>' + glyph + '</button>';
    const shift = /** @param {-1 | 1} direction @param {string} title @param {string} glyph */ (direction, title, glyph) =>
        '<button class="diff-chip-btn" data-trace-action="diff-pair-step" data-direction="' + direction +
        '" title="' + title + '" aria-label="' + title + '" disabled>' + glyph + '</button>';
    return '<span class="diff-pair-nav" role="group" aria-label="Compare adjacent steps" hidden>' +
        shift(-1, 'Previous comparison', '&larr;') + '<span aria-hidden="true">Δ</span>' +
        shift(1, 'Next comparison', '&rarr;') + '</span>' +
        '<span class="diff-change-nav" hidden>' + step(-1, 'Previous change', '&#8249;') +
        '<span class="diff-change-count" aria-live="polite"></span>' +
        step(1, 'Next change', '&#8250;') + '</span>';
}

/**
 * @template {HTMLElement} TElement
 * @param {string} id
 * @returns {TElement}
 */
function requiredShellElement(id) {
    const element = document.getElementById(id);
    if (element === null) {
        throw new Error('Required application-shell element #' + id + ' is missing');
    }
    return /** @type {TElement} */ (element);
}

/**
 * @param {RuleFeature} feature
 * @param {string} label
 * @param {string} titleName
 * @returns {string}
 */
function detailBulkRowHtml(feature, label, titleName) {
    return '<div class="detail-bulk-row" data-detail-row="' + feature + '">' +
           '<span class="detail-bulk-label">' + label + '</span>' +
           '<span class="segmented-control detail-bulk-actions">' +
           '<button type="button" data-detail-feature="' + feature + '" data-detail-action="hide" ' +
           'data-trace-action="set-all-rule-feature" ' +
           'title="Hide ' + titleName + ' in all tiles">Hide</button>' +
           '<button type="button" data-detail-feature="' + feature + '" data-detail-action="show" ' +
           'data-trace-action="set-all-rule-feature" ' +
           'title="Show ' + titleName + ' in all tiles">Show</button>' +
           '</span></div>';
}

/** @returns {string} */
function planViewBulkRowHtml() {
    return '<div class="detail-bulk-row" data-plan-view-row>' +
           '<span class="detail-bulk-label">Plan view</span>' +
           '<span class="segmented-control detail-bulk-actions">' +
           '<button type="button" data-plan-mode="tree" data-trace-action="set-all-plan-views" ' +
           'title="Show every plan as a tree">Tree</button>' +
           '<button type="button" data-plan-mode="graph" data-trace-action="set-all-plan-views" ' +
           'title="Show every plan as a graph">Graph</button>' +
           '</span></div>';
}

/** @returns {string} */
function planGraphPreferencesHtml() {
    return '<div class="detail-bulk-row" data-plan-position-row ' +
           'title="Align related graphs and link their pan and zoom">' +
           '<span class="detail-bulk-label">Stable positions</span>' +
           '<span class="segmented-control detail-bulk-actions" role="group" aria-label="Stable positions">' +
           '<button type="button" data-trace-action="set-plan-keep-positions" data-visible="true">On</button>' +
           '<button type="button" data-trace-action="set-plan-keep-positions" data-visible="false">Off</button>' +
           '</span></div>';
}

/** @returns {string} */
function emptyStagesRowHtml() {
    return '<div class="detail-bulk-row empty-stages-row" data-empty-stages-row>' +
           '<span class="detail-bulk-label">Empty stages</span>' +
           '<span class="segmented-control detail-bulk-actions">' +
           '<button type="button" data-empty-stages-action="hide" ' +
           'data-trace-action="set-empty-stages-visible" ' +
           'title="Hide empty stages">Hide</button>' +
           '<button type="button" data-empty-stages-action="show" ' +
           'data-trace-action="set-empty-stages-visible" ' +
           'title="Show empty stages">Show</button>' +
           '</span></div>';
}

/** @returns {string} */
function pinnedFieldsSectionHtml() {
    return '<div class="settings-section pinned-fields-section" ' +
           'data-settings-section="pinned-fields" hidden>' +
           '<button type="button" class="settings-overflow-row pinned-fields-menu-button" ' +
           'id="pinned-fields-button" data-trace-action="toggle-pinned-fields-menu" ' +
           'aria-expanded="false" aria-controls="pinned-fields-menu" title="Pin columns and compare their values">' +
           '<span class="settings-overflow-label">Columns</span>' +
           '<span class="settings-overflow-value" id="pinned-fields-summary">Default</span>' +
           '<span class="settings-overflow-caret" aria-hidden="true"></span></button>' +
           '<div class="pinned-fields-menu" id="pinned-fields-menu" hidden>' +
           '<input type="search" class="pinned-fields-filter" id="pinned-fields-filter" ' +
           'data-trace-action="pinned-fields-filter" placeholder="Filter fields" ' +
           'autocomplete="off" spellcheck="false" aria-label="Filter fields" hidden>' +
           '<div class="pinned-fields-list" id="pinned-fields-list"></div>' +
           '<p class="field-filter-empty" role="status" hidden>No matching fields</p>' +
           '<div class="pinned-fields-actions" hidden></div></div></div>';
}

/**
 * @param {'column-names' | 'fullscreen-column-names'} id
 * @returns {string}
 */
function columnNamesControlHtml(id) {
    const compact = id === 'fullscreen-column-names';
    return '<label class="appearance-row column-names-row" for="' + id + '">' +
        '<span class="appearance-label">Column names</span>' +
        '<select class="theme-select-native" id="' + id + '" data-trace-action="column-names" aria-label="Column names" title="Column names">' +
        '<option value="explain">' + (compact ? 'EXPLAIN' : 'EXPLAIN names') + '</option>' +
        '<option value="ids">IDs (%1)</option>' +
        '<option value="debug">' + (compact ? '%1[name]' : 'Debug (%1[name])') + '</option></select></label>';
}

/** @returns {string} */
function optimizerTraceAppShellHtml() {
    return '<div class="top-bar" role="banner"><div class="controls">' +
           '<div class="left-controls">' +
           '<h1 class="trace-title" id="trace-title">RBO Trace</h1>' +
           '<span class="trace-picker-wrap" id="trace-picker-wrap" hidden>' +
           '<button type="button" class="trace-picker" id="trace-picker-button" ' +
           'data-trace-action="toggle-trace-picker-menu" aria-expanded="false" ' +
           'aria-controls="trace-picker-menu" hidden></button>' +
           '<div class="trace-picker-menu" id="trace-picker-menu" hidden></div>' +
           '</span>' +
           '<div class="expansion-controls">' +
           '<button class="ctrl-btn cycle-btn" id="cycle-button" ' +
           'data-trace-action="cycle-global-state" ' +
           'title="' + cycleLabels[2] + '" aria-label="' + cycleLabels[2] + '">' +
           '<span class="cycle-measure" aria-hidden="true">' +
           cycleLabels.map(function(label) {
               return '<span data-label="' + label + '"></span>';
           }).join('') + '</span>' +
           '<span class="cycle-label" id="cycle-label">' + cycleLabels[2] + '</span>' +
           '<span id="cycle-number" hidden>2</span>' +
           '</button>' +
           '<span class="expansion-menu"><select class="ctrl-btn" id="expansion-level" ' +
           'title="Choose expansion level" aria-label="Expansion level" data-trace-action="expansion-level">' +
           '<option value="" selected disabled hidden></option>' +
           '<option value="0">Collapse all</option><option value="1">Stages only</option>' +
           '<option value="2">Expand all</option></select></span></div></div>' +
           '<div class="center-controls">' +
           '<button class="search-icon-btn" id="search-icon-button" ' +
           'data-trace-action="open-mobile-search" title="Search" ' +
           'aria-label="Open search">' + traceIconSvg('search') + '</button>' +
           '<div class="search-wrap">' +
           '<input class="search-box" id="search-box" aria-keyshortcuts="/" type="search" ' +
           'placeholder="Search" autocomplete="off" aria-label="Search plans" ' +
           'data-trace-action="search-box">' +
           '<kbd class="search-shortcut" aria-hidden="true">/</kbd>' +
           '<span class="search-info" id="search-info" aria-live="polite" aria-atomic="true"></span>' +
           '<span class="search-action-group">' +
           '<button class="search-nav-btn" id="search-prev-button" ' +
           'data-trace-action="search-nav" data-direction="-1" ' +
           'title="Previous match (Shift+Enter)" aria-label="Previous match" disabled>' +
           traceIconSvg('arrow-up') + '</button>' +
           '<button class="search-nav-btn" id="search-next-button" ' +
           'data-trace-action="search-nav" data-direction="1" ' +
           'title="Next match (Enter)" aria-label="Next match" disabled>' +
           traceIconSvg('arrow-down') + '</button>' +
           '<button class="search-clear-btn" id="search-clear-button" ' +
           'data-trace-action="clear-search-input" title="Clear search (Esc)" aria-keyshortcuts="Escape" ' +
           'aria-label="Clear search" disabled>' +
           traceIconSvg('cross') + '</button>' +
           '</span>' +
           '</div>' +
           '<button class="search-close-btn" id="search-close-button" ' +
           'data-trace-action="close-mobile-search" title="Close search" ' +
           'aria-label="Close search">&larr;</button>' +
           '</div>' +
           '<div class="right-controls">' +
           '<div class="diff-chip" id="diff-chip" role="group" aria-label="Comparison" hidden>' +
           '<span class="diff-chip-pair" id="diff-chip-pair"></span>' +
           diffChangeStepperHtml() +
           '<button class="diff-chip-btn" id="diff-combined" data-trace-action="diff-open-combined" ' +
           'title="Open combined graph" aria-label="Open combined graph" hidden>' + traceIconSvg('merge') + '</button>' +
           '<button class="diff-chip-btn" id="diff-button" data-trace-action="on-diff-button-click" ' +
           'title="Clear A/B selection" aria-label="Clear A/B selection">' + traceIconSvg('cross') + '</button>' +
           '</div>' +
           '<div class="settings-wrap">' +
           '<button class="ctrl-btn icon-btn" id="settings-button" ' +
           'data-trace-action="toggle-settings-popover" title="Settings" aria-label="Settings" ' +
           'aria-expanded="false" aria-controls="settings-popover">' +
           traceIconSvg('mixer-horizontal') + '</button>' +
           '<div class="settings-popover" id="settings-popover" hidden>' +
           '<div class="settings-section" data-settings-section="details">' +
           '<div class="settings-menu-title">Details</div>' +
           emptyStagesRowHtml() +
           detailBulkRowHtml('fields', 'Fields', 'fields') +
           detailBulkRowHtml('pinned', 'Pinned fields', 'pinned fields') +
           detailBulkRowHtml('info', 'Information', 'information') +
           planViewBulkRowHtml() +
           planGraphPreferencesHtml() +
           '</div>' +
           pinnedFieldsSectionHtml() +
           '<div class="settings-section" id="column-names-section" hidden>' +
           columnNamesControlHtml('column-names') + '</div>' +
           '<div class="settings-section">' +
           '<div class="settings-menu-title">Appearance</div>' +
           '<div class="appearance-row">' +
           '<label class="appearance-label" for="theme-select">Theme</label>' +
           '<select class="theme-select-native" id="theme-select" data-trace-action="theme-select">' +
           '<option value="stone" selected>Stone</option>' +
           '<option value="slate">Slate</option>' +
           '<option value="monokai">Monokai</option>' +
           '<option value="modus">Modus</option>' +
           '</select></div>' +
           '<div class="appearance-row">' +
           '<span class="appearance-label">Mode</span>' +
           '<span class="segmented-control theme-mode-switch" role="group" aria-label="Theme mode">' +
           '<button type="button" id="theme-light-button" ' +
           'data-trace-action="set-theme-dark-mode" data-dark-mode="false">Light</button>' +
           '<button type="button" id="theme-dark-button" ' +
           'data-trace-action="set-theme-dark-mode" data-dark-mode="true">Dark</button>' +
           '</span></div></div>' +
           '<div class="settings-section settings-reset">' +
           '<button type="button" class="settings-reset-btn" data-trace-action="recenter-graphs" ' +
           'title="Recenter all graphs at their opening scale">Reset scale</button>' +
           '<button type="button" class="settings-reset-btn" data-trace-action="reset-view" ' +
           'title="Forget graph cameras, tree expansion and scroll, info tabs and plan view choices. ' +
           'Layout, search, comparison and preferences stay.">Reset view</button>' +
           '<button type="button" class="settings-reset-btn" id="reset-all-button" data-trace-action="reset-all" ' +
           'title="Also restore the default layout, column names, field choices and widths, and close search and comparison. ' +
           'The theme stays.">Reset all</button></div>' +
           '</div></div></div></div></div>' +
           '<div class="trace-document-status" id="trace-document-status" ' +
           'role="status" hidden></div>' +
           '<div class="trace-viewport" role="main" aria-labelledby="trace-title"><div class="trace" id="trace-root"></div>' +
           traceScrollbarHtml() +
           '</div>';
}

function renderOptimizerTraceAppShell() {
    const mount = /** @type {HTMLElement} */ (requiredShellElement('optimizer-trace-app'));
    mount.innerHTML = optimizerTraceAppShellHtml();
}

function clearOptimizerTraceAppShell() {
    /** @type {HTMLElement} */ (requiredShellElement('optimizer-trace-app')).replaceChildren();
}

function syncTraceDocumentStatus() {
    const status = /** @type {HTMLElement} */ (requiredShellElement('trace-document-status'));
    const complete = traceDataRoot().complete;
    status.hidden = complete;
    const archive = TraceDocuments.archiveSelection();
    const notices = [...(archive?.errors ?? [])];
    if (archive ? archive.hasPartialEntry : !complete) {
        notices.push('Incomplete trace — showing the last complete records. ' +
            'Reload this page after the writer has finished to see the complete trace.');
    }
    status.textContent = notices.join(' ');
}

/** @param {unknown} error */
function renderOptimizerTraceLoadError(error) {
    const mount = document.getElementById('optimizer-trace-app');
    if (mount === null) return;
    const panel = document.createElement('section');
    panel.id = 'optimizer-trace-load-error';
    panel.className = 'trace-load-error';
    panel.setAttribute('role', 'alert');
    panel.setAttribute('aria-labelledby', 'trace-load-error-title');
    const title = document.createElement('h1');
    title.id = 'trace-load-error-title';
    title.textContent = 'Unable to open trace';
    const details = document.createElement('p');
    details.className = 'trace-load-error-details';
    details.textContent = error instanceof Error ? error.message : String(error);
    const help = document.createElement('p');
    help.textContent = 'Reopen a valid trace file, or reload this page after correcting the file.';
    panel.append(title, details, help);
    mount.replaceChildren(panel);
}

function clearOptimizerTraceLoadError() {
    const panel = document.getElementById('optimizer-trace-load-error');
    if (panel?.parentElement?.id === 'optimizer-trace-app') panel.remove();
}

/** @returns {string} */
function emptyStageCardHtml() {
    return '<div class="empty-stage-card">' +
           '<span class="empty-stage-dot" aria-hidden="true"></span>' +
           '<div class="empty-stage-copy">' +
           '<div class="empty-stage-title">No rules in this stage</div>' +
           '<div class="empty-stage-subtitle">Optimizer did not apply rules here</div>' +
           '</div></div>';
}

/** @returns {string} */
function emptyTraceCardHtml() {
    if (TraceDocuments.archiveSelection()?.errors.length && traceDataTraces().length === 0) return '';
    return '<div class="empty-stage-card trace-empty-card">' +
           '<span class="empty-stage-dot" aria-hidden="true"></span>' +
           '<div class="empty-stage-copy">' +
           '<div class="empty-stage-title">No optimizer stages to display</div>' +
           '<div class="empty-stage-subtitle">The trace document is empty</div>' +
           '</div></div>';
}

/**
 * @param {number} si
 * @returns {string}
 */
function stageHeaderHtml(si) {
    const name = traceStageName(si);
    const description = name + ' (' + traceStageRuleCount(si) + ')';
    let html = '<div class="stage-header-bar"' + TraceActionBoundary.actionAttr('toggle-stage', si) +
        '><div class="stage-heading">';
    if (stageHasRules(si)) {
        html += '<button class="stage-toggle-btn"' +
                TraceActionBoundary.actionAttr('toggle-stage-rules', si) +
                ' aria-label="Toggle stage rules">' + traceIconSvg('stack') + '</button>';
    }
    return html + '<div class="stage-hdr" role="button" tabindex="0" aria-expanded="true" title="' +
            htmlEscape(description) + '" aria-label="' + htmlEscape(description) + '">' +
            '<span class="stage-hdr-arrow">' + traceIconSvg('triangle-down') + '</span>' +
            '<span class="stage-hdr-name" data-search-kind="stage" data-search-label="' +
            htmlEscape(name) + '" data-search-si="' + si + '">' + htmlEscape(name) + '</span>' +
            '<span class="stage-hdr-count">(' + traceStageRuleCount(si) + ')</span></div></div></div>';
}

/**
 * @param {number} si
 * @param {number} [width]
 * @returns {string}
 */
function stageShellHtml(si, width) {
    const name = traceStageName(si);
    const count = traceStageRuleCount(si);
    const empty = !stageHasRules(si);
    const open = effectiveStageOpen(si);
    const wrapStyle = width === undefined ? '' : ' style="' + virtualStyle(width, 0) + '"';
    const stageWidthStyle = width === undefined
        ? ''
        : ';--stage-width:' + width + 'px;' + virtualStyle(width, 0);
    let html = '<div class="stage-wrap' + (empty ? ' stage-empty' : '') + '"' + wrapStyle +
               ' data-stage-si="' + si + '">';

    html += '<div class="stage-col" id="stage-col-' + si +
            '" role="button" tabindex="0" aria-expanded="false" style="display:' +
            (open ? 'none' : 'flex') + '"' + TraceActionBoundary.actionAttr('toggle-stage', si) + '>' +
            '<div class="stage-col-arrow">' + traceIconSvg('triangle-right') + '</div>' +
            '<div class="stage-col-text" data-search-kind="stage" data-search-label="' +
            htmlEscape(name) + '" data-search-si="' + si + '">' + htmlEscape(name) + '</div>' +
            '<div class="stage-col-count">(' + count + ')</div>' +
            '</div>';

    html += '<div class="stage-exp" id="stage-exp-' + si + '" style="display:' +
            (open ? 'flex' : 'none') + stageWidthStyle + '">';
    html += stageHeaderHtml(si);

    html += '<div class="rules-row' + (empty ? ' empty-rules-row' : '') +
            '" data-virtual-row="stage-' + si + '"' +
            (empty ? ' role="button" tabindex="0"' + TraceActionBoundary.actionAttr('toggle-stage', si) : '') + '>';
    if (empty) html += emptyStageCardHtml();
    return html + '</div></div></div>';
}

/**
 * @param {readonly string[]} titles
 * @returns {string}
 */
function tracePickerMenuHtml(titles) {
    let html = '<input type="search" class="archive-query-filter" placeholder="Find query…" ' +
        'aria-label="Find query" autocomplete="off" spellcheck="false">' +
        '<div class="trace-picker-list" tabindex="-1">';
    for (let i = 0; i < titles.length; i++) {
        html += '<div class="trace-picker-option">' +
            '<button type="button" class="trace-picker-option-title" ' +
            'data-trace-action="set-active-trace-only" data-trace-index="' + i + '" ' +
            'aria-keyshortcuts="Shift+Enter" title="Open this trace · Shift-click to combine">' +
            htmlEscape(titles[i]) + '</button>' +
            '<button type="button" class="trace-picker-order" ' +
            'data-trace-action="toggle-trace-selection" data-trace-index="' + i + '"></button>' +
            '</div>';
    }
    return html + '<p class="archive-query-empty" hidden>No matching queries</p></div>' +
        '<ol class="trace-picker-selection" aria-label="Open traces"></ol>';
}

/**
 * @param {HTMLElement} menu
 * @param {readonly string[]} titles
 * @param {readonly number[]} selection
 */
function syncTracePickerSelection(menu, titles, selection) {
    // Preserve the filter, scroll container, and focused control across edits.
    const positions = new Map(selection.map((index, i) => [index, i + 1]));
    /** @type {NodeListOf<HTMLButtonElement>} */ (menu.querySelectorAll('.trace-picker-order')).forEach((order, i) => {
        const position = positions.get(i);
        const selected = position !== undefined;
        const single = selected && selection.length === 1;
        if (order.getAttribute('aria-pressed') === String(selected) &&
                order.hasAttribute('aria-disabled') === single && order.textContent === String(position ?? '')) return;
        const row = order.parentElement;
        const title = /** @type {HTMLButtonElement | null | undefined} */ (row?.querySelector('.trace-picker-option-title'));
        if (!row || !title) throw new Error('Missing trace picker option');
        row.classList.toggle('selected', selected);
        if (selected) title.setAttribute('aria-current', 'true');
        else title.removeAttribute('aria-current');
        order.classList.toggle('selected', selected);
        order.setAttribute('aria-pressed', String(selected));
        order.setAttribute('aria-label', (selected ? 'Hide trace ' : 'Show trace ') + titles[i]);
        order.title = single ? 'Keep at least one trace open' : selected ? 'Remove from selection' : 'Add to selection';
        if (single) order.setAttribute('aria-disabled', 'true');
        else order.removeAttribute('aria-disabled');
        order.innerHTML = (position ?? '') + '<span class="trace-picker-check">' +
            (selected ? traceIconSvg('check') : '') + '</span>';
    });
    const summary = /** @type {HTMLElement | null} */ (menu.querySelector('.trace-picker-selection'));
    if (summary) summary.innerHTML = selection.map(index => '<li>' + htmlEscape(titles[index]) + '</li>').join('');
}

/**
 * @param {HTMLButtonElement} picker
 * @param {readonly string[]} titles
 * @returns {number}
 */
function tracePickerPreferredWidth(picker, titles) {
    const minWidth = 144;
    const chromeReserve = 6;
    const style = window.getComputedStyle(picker);
    const context = document.createElement('canvas').getContext('2d');
    if (context === null) throw new Error('Canvas 2D is required to measure the trace picker');

    // With non-default font features the computed font shorthand can be
    // empty. Assigning it to a canvas silently leaves the 10px default.
    context.font = [style.fontStyle, style.fontWeight, style.fontSize, style.fontFamily].join(' ');
    let maxTextWidth = 0;
    for (const title of titles) {
        maxTextWidth = Math.max(maxTextWidth, context.measureText(title).width);
    }

    const padding = parseFloat(style.paddingLeft) + parseFloat(style.paddingRight);
    const border = parseFloat(style.borderLeftWidth) + parseFloat(style.borderRightWidth);
    return Math.ceil(Math.max(minWidth, maxTextWidth + padding + border + chromeReserve));
}

function refreshTracePickerWidth() {
    const wrap = /** @type {HTMLElement} */ (requiredShellElement('trace-picker-wrap'));
    if (wrap.hidden) {
        wrap.style.removeProperty('--trace-picker-width');
        return;
    }
    const picker = /** @type {HTMLButtonElement} */ (requiredShellElement('trace-picker-button'));
    const titles = TraceDocuments.archiveSelection()?.titles ?? traceDataTraces().map(trace => trace.title);
    wrap.style.setProperty('--trace-picker-width', tracePickerPreferredWidth(picker, titles) + 'px');
}

function syncTracePicker() {
    requiredShellElement('column-names-section').hidden = !TraceDocuments.hasColumnNames();
    /** @type {HTMLSelectElement} */ (requiredShellElement('column-names')).value = TraceDocuments.columnMode();
    const button = /** @type {HTMLButtonElement} */ (requiredShellElement('trace-picker-button'));
    const menu = /** @type {HTMLElement} */ (requiredShellElement('trace-picker-menu'));
    const wrap = /** @type {HTMLElement} */ (requiredShellElement('trace-picker-wrap'));
    const controls = wrap.parentElement;
    if (controls === null) throw new Error('Trace-picker controls container is missing');

    const traces = traceDataTraces();
    const archive = TraceDocuments.archiveSelection();
    const selection = archive?.indexes ?? activeTraceSelection();
    const titles = archive?.titles ?? traces.map(trace => trace.title);
    const visible = titles.length > 1;
    wrap.hidden = !visible;
    controls.classList.toggle('trace-picker-active', visible);
    button.hidden = !visible;
    const summary = traceSelectionTitle(selection, titles);
    // A standalone review or PNG has no picker. Keep its title in the
    // same space so readers can identify the query from the image alone.
    const heading = requiredShellElement('trace-title');
    heading.textContent = visible ? 'RBO Trace · ' + summary : summary || 'RBO Trace';
    heading.title = visible ? '' : summary;
    button.textContent = summary;
    if (selection.length > 1) {
        const count = selection.length + ' traces';
        button.textContent = count;
        const names = document.createElement('span');
        names.className = 'trace-picker-names';
        names.textContent = summary.slice(count.length);
        button.appendChild(names);
    }
    button.title = summary;
    wrap.classList.toggle('multiple', selection.length > 1);
    if (menu.hidden) {
        menu.innerHTML = visible ? tracePickerMenuHtml(titles) : '';
        refreshTracePickerWidth();
    } else if (selection.length > 1) {
        // History can restore a combination while the single-query menu is open.
        menu.classList.add('multi-select');
    }
    if (visible) syncTracePickerSelection(menu, titles, selection);
}

/** @returns {string} */
function traceScrollbarHtml() {
    return '<div class="trace-scrollbar" role="scrollbar" tabindex="0" hidden ' +
           'aria-label="Horizontal trace scroll" aria-orientation="horizontal" ' +
           'aria-controls="trace-root" aria-valuemin="0" aria-valuemax="0" aria-valuenow="0">' +
           '<div class="trace-scrollbar-thumb"></div>' +
           '</div>';
}

export {
    diffCountHtml,
    diffChangeStepperHtml,
    clearOptimizerTraceAppShell,
    clearOptimizerTraceLoadError,
    cycleLabels,
    emptyTraceCardHtml,
    refreshTracePickerWidth,
    renderOptimizerTraceAppShell,
    renderOptimizerTraceLoadError,
    requiredShellElement,
    stageHeaderHtml,
    stageShellHtml,
    columnNamesControlHtml,
    syncTracePicker,
    syncTraceDocumentStatus
};
