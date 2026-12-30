import { RuleRefs, TraceStore } from './02_trace_store.js';
import {
    currentTraceStore,
    fullscreenCurrentRule,
    isFullscreenOpen,
    ruleDisplayName,
    ruleIsTextTile,
    ruleKey
} from './12_trace_access.js';
import { InfoTargetController } from './09_info_target_controller.js';
import { effectiveRuleFeature } from './12_trace_field_preferences.js';
import { ruleCellBodyHtml } from './14_rule_row_projection.js';
import { TraceDocuments } from './01_trace_document.js';
import { columnNamesControlHtml, requiredShellElement } from './16_html_shell.js';
import { revealGraphNode } from './17_plan_runtime.js';
import { disposePlanViewsInSubtree } from './17_plan_view.js';
import { clearFullscreenViews } from './17_plan_view_state.js';
import { ruleHasInfo } from './18_rule_features.js';
import {
    capturePanePosition,
    infoContentElement,
    infoScrollPaneForContent,
    moveInfoSelection,
    restorePanePosition
} from './18_rule_panel_projection.js';
import { renderPlainRuleTreeInto } from './18_rule_payload_render.js';
import { startRulePayloadForRender } from './18_rule_payloads.js';
import { renderPayloadFailure } from './18_rule_render_status.js';
import { renderInfoPanel, renderRuleInfoLoading } from './18_rule_ui_info.js';
import { activeSearchMatch, currentSearchQuery } from './21_runtime_search.js';
import { reactivateActiveSearchMatchForRule } from './21_search_projection.js';
import { scheduleSearchRefresh, updateSearchLabelHighlights, updateSearchScope } from './21_search_results.js';
import {
    activeDiffPendingWithoutResult,
    activeDiffResultForRender,
    isActiveDiffRule,
    isFullscreenDiff
} from './22_diff_state.js';
import { diffRuntime } from './22_diff_runtime.js';
import { renderFullscreenDiffPair, syncDiffPresentationBar } from './22_diff_view_projection.js';

/** @import { RulePaneScrollPosition } from './types/layout' */
/** @import { RuleRef } from './types/model' */

/* ══════════════════════════════════════════════════════════════
   Fullscreen overlay portal
   ══════════════════════════════════════════════════════════════ */

/** @returns {HTMLElement | null} */
function fullscreenOverlayRoot() {
    return document.getElementById('fullscreen-root');
}

/** @returns {HTMLElement} */
function ensureFullscreenOverlayRoot() {
    let root = fullscreenOverlayRoot();
    if (root === null) {
        root = document.createElement('div');
        root.id = 'fullscreen-root';
        root.className = 'fullscreen-root';
        document.body.appendChild(root);
    }
    return root;
}

function removeFullscreenOverlay(returnToTimeline = false) {
    clearFullscreenViews();
    const root = fullscreenOverlayRoot();
    if (root === null) return;
    if (returnToTimeline) transferInfoPins(root, 'out');
    restoreSearchControlsToHeader();
    disposePlanViewsInSubtree(root);
    root.remove();
}

// Keep a single query/control set when the application behind the dialog is
// inert. Moving it preserves the input value, selection and delegated actions.
function restoreSearchControlsToHeader() {
    const wrap = /** @type {HTMLElement | null} */ (document.querySelector('#fullscreen-root .search-wrap'));
    if (wrap !== null) document.getElementById('search-close-button')?.before(wrap);
}

/**
 * @param {RuleRef} ref
 * @returns {string}
 */
function fullscreenRuleRenderKey(ref) {
    return 'fs-' + ruleKey(ref.si, ref.gi, ref.ri);
}

/**
 * @param {RuleRef} ref
 * @returns {HTMLElement | null}
 */
function fullscreenInfoContentElement(ref) {
    return document.getElementById('info-content-' + fullscreenRuleRenderKey(ref));
}

// Scoped tab ids include the source and rule. Rebuilding one control must
// not reset the other pane or transfer its scroll to a newly selected tab.

/**
 * @param {HTMLElement} content
 * @returns {string}
 */
function fullscreenInfoKey(content) {
    return content.querySelector('.info-tab[aria-selected="true"]')?.id ?? content.id;
}

/**
 * @param {HTMLElement} root
 * @param {'in' | 'out'} direction
 */
function transferInfoPins(root, direction) {
    const activeTab = '.info-tab[aria-selected="true"]';
    const tabs = /** @type {NodeListOf<HTMLElement>} */ (root.querySelectorAll('.rule-info-panel.visible ' + activeTab));
    // A self-comparison has just one inline projection, for side B.
    /** @type {Set<HTMLElement>} */
    const handled = new Set();
    for (const tab of Array.from(tabs).reverse()) {
        const { si, gi, ri, tabKey } = tab.dataset;
        const inline = infoContentElement(Number(si), Number(gi), Number(ri));
        if (!inline || handled.has(inline)) continue;
        handled.add(inline);
        if (/** @type {HTMLElement | null} */ (inline.querySelector(activeTab))?.dataset.tabKey !== tabKey) continue;
        const overlay = /** @type {HTMLElement | null} */ (tab.closest('.rule-info-content'));
        if (!overlay) continue;
        if (direction === 'in') moveInfoSelection(inline, overlay);
        else moveInfoSelection(overlay, inline);
    }
}

// A change of column names reopens the dialog before its payloads and the
// comparison are ready. Keep each offset and pin until that exact tab mounts.
/** @type {WeakMap<HTMLElement, Map<string, RulePaneScrollPosition>>} */
const pendingInfoScroll = new WeakMap();

/**
 * @param {HTMLElement} root
 * @returns {Map<string, RulePaneScrollPosition>}
 */
function captureFullscreenInfoScroll(root) {
    const snapshots = new Map(pendingInfoScroll.get(root));
    for (const content of /** @type {NodeListOf<HTMLElement>} */ (root.querySelectorAll('.rule-info-panel.visible .rule-info-content'))) {
        const pane = infoScrollPaneForContent(content);
        const snapshot = pane && capturePanePosition(pane, true);
        if (snapshot) snapshots.set(fullscreenInfoKey(content), snapshot);
    }
    return snapshots;
}

/** @returns {() => void} */
function preserveFullscreenInfoScroll() {
    const root = fullscreenOverlayRoot();
    const saved = root && captureFullscreenInfoScroll(root);
    return () => {
        if (saved?.size) pendingInfoScroll.set(ensureFullscreenOverlayRoot(), saved);
    };
}

/**
 * @param {RuleRef} ref
 * @returns {boolean}
 */
function fullscreenRuleHasVisibleInfo(ref) {
    return effectiveRuleFeature(ref.si, ref.gi, ref.ri, 'info') && ruleHasInfo(ref);
}

/**
 * @param {HTMLElement} content
 * @param {RuleRef} ref
 */
function renderFullscreenInfoContent(content, ref) {
    const store = currentTraceStore();
    const rule = TraceStore.ruleForRef(store, ref);
    const load = startRulePayloadForRender(store, ref, rule.payload);
    switch (load.state) {
        case 'loading':
            renderRuleInfoLoading(content);
            return;
        case 'failed':
            renderPayloadFailure(content, ref, 'info', rule.handle, load.error);
            return;
        case 'decoded':
            renderInfoPanel(
                content,
                load.value.info,
                ref.si,
                ref.gi,
                ref.ri,
                { idScope: 'fs' }
            );
    }
}

/** @param {RuleRef} ref */
function renderFullscreenInfoPanel(ref) {
    if (!fullscreenRuleHasVisibleInfo(ref)) return;
    const content = fullscreenInfoContentElement(ref);
    if (content === null) throw new Error('Fullscreen info content is missing');
    renderFullscreenInfoContent(content, ref);
}

function focusFullscreenDialog() {
    const dialog = document.getElementById('fullscreen-rule');
    if (dialog === null) throw new Error('Fullscreen dialog is missing');
    dialog.focus();
}

/** Re-render the fullscreen info panel after the rule's tab/switcher session
    changed, keeping the overlay in sync with the shared session state. */

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 */
function rerenderFullscreenInfoPanel(si, gi, ri) {
    const ref = fullscreenCurrentRule();
    if (ref === null) return;
    if (isFullscreenDiff()) {
        if (isActiveDiffRule(si, gi, ri)) syncFullscreenOverlay();
        return;
    }
    if (!RuleRefs.same(ref, si, gi, ri)) return;
    if (!fullscreenRuleHasVisibleInfo(ref)) {
        syncFullscreenOverlay();
        return;
    }
    const content = fullscreenInfoContentElement(ref);
    if (content === null) {
        syncFullscreenOverlay();
        return;
    }
    const panel = content.closest('.rule-info-panel');
    if (panel === null) throw new Error('Fullscreen info panel is missing');
    if (!panel.classList.contains('visible')) {
        syncFullscreenOverlay();
        return;
    }
    renderFullscreenInfoContent(content, ref);
    focusFullscreenDialog();
}

// A toolbar action can rebuild both panes. Match the control by its function
// and owner, including the two source groups inside a combined graph.

/**
 * @param {HTMLButtonElement} button
 * @returns {string}
 */
function toolbarFocusKey(button) {
    const side = /** @type {HTMLElement | null} */ (button.closest('.fullscreen-diff-side'))?.dataset.side ??
        /** @type {HTMLElement | null} */ (button.closest('.combined-source-controls'))?.dataset.diffSource;
    const { traceAction, planMode, direction, graphCamera, diffPresentation } = button.dataset;
    return [side, traceAction, planMode, direction, graphCamera, diffPresentation].join('/');
}

/**
 * @param {RuleRef} ref
 * @param {string} query
 * @param {'search' | 'plan'} [refresh]
 */
function renderFullscreenOverlayContents(ref, query, refresh) {
    const root = ensureFullscreenOverlayRoot();
    const searchControls = /** @type {HTMLElement | null} */ (document.querySelector('.search-wrap'));
    if (searchControls === null) throw new Error('Search controls are missing');
    const active = document.activeElement;
    const keptFocus = active instanceof window.HTMLElement && (root.contains(active) || searchControls.contains(active))
        ? active : null;
    const toolbarButtons = ':is(.plan-tools, .rule-title-bar, .diff-presentation-bar) button';
    const focusKey = keptFocus instanceof window.HTMLButtonElement && keptFocus.matches(toolbarButtons)
        ? toolbarFocusKey(keptFocus) : null;
    const key = ruleKey(ref.si, ref.gi, ref.ri);
    const renderKey = fullscreenRuleRenderKey(ref);
    const diffMode = isFullscreenDiff();
    const diffResult = diffMode ? activeDiffResultForRender() : null;
    let dialog = /** @type {HTMLElement | null} */ (root.querySelector('#fullscreen-rule'));
    // Keep the last complete pair on screen while the next pair is prepared.
    // The stepper stays interactive, but a click must never act on stale panes.
    if (diffMode && activeDiffPendingWithoutResult() && dialog?.classList.contains('fullscreen-diff-mode')) {
        const bar = /** @type {HTMLElement | null} */ (dialog.querySelector('.fullscreen-search-bar'));
        const body = /** @type {HTMLElement | null} */ (dialog.querySelector(':scope > .rule-exp-wrap'));
        if (bar && body) {
            body.inert = true;
            syncDiffPresentationBar(bar);
            return;
        }
    }
    const opening = !dialog || dialog.dataset.ruleKey !== key ||
        dialog.classList.contains('fullscreen-diff-mode') !== (diffResult !== null);
    if (dialog && opening) transferInfoPins(root, 'out');
    const infoScroll = captureFullscreenInfoScroll(root);
    disposePlanViewsInSubtree(root);
    // A search may finish between pointerdown and pointerup. Keep the
    // original controls and any active info targets across plan repaints.
    const keepControls = !!refresh && !opening;
    if (dialog === null) {
        dialog = document.createElement('div');
        dialog.id = 'fullscreen-rule';
        dialog.setAttribute('role', 'dialog');
        dialog.setAttribute('aria-keyshortcuts', '[ ] Escape');
        dialog.setAttribute('aria-modal', 'true');
        dialog.tabIndex = -1;
        const bar = document.createElement('div');
        bar.className = 'fullscreen-search-bar';
        dialog.appendChild(bar);
        root.appendChild(dialog);
        bar.appendChild(searchControls);
    }
    dialog.className = 'rule-cell expanded fullscreen-rule' +
        (ruleIsTextTile(ref) ? ' text-rule' : '') +
        (diffResult !== null ? ' fullscreen-diff-mode' : '');
    dialog.setAttribute('aria-label', diffMode ? 'Plan comparison' : 'Plan: ' + ruleDisplayName(ref));
    dialog.dataset.ruleKey = key;
    const searchBar = /** @type {HTMLElement | null} */ (dialog.querySelector('.fullscreen-search-bar'));
    if (searchBar === null) throw new Error('Fullscreen search bar is missing');
    const nameControl = searchBar.querySelector('.column-names-row');
    const sources = diffMode ? [diffRuntime().diffA, diffRuntime().diffB] : [ref];
    if (sources.some(source => source && TraceDocuments.hasColumnNames(TraceStore.ruleForRef(currentTraceStore(), source)))) {
        if (!nameControl) searchBar.insertAdjacentHTML('beforeend', columnNamesControlHtml('fullscreen-column-names'));
        /** @type {HTMLSelectElement} */ (requiredShellElement('fullscreen-column-names')).value = TraceDocuments.columnMode();
    } else {
        nameControl?.remove();
    }
    if (!keepControls) {
        for (const child of Array.from(dialog.children)) {
            if (child !== searchBar) child.remove();
        }
        dialog.insertAdjacentHTML('beforeend', ruleCellBodyHtml(ref, 'fs'));
    }
    const container = document.getElementById('tree-' + renderKey);
    if (container === null) throw new Error('Fullscreen tree content is missing');

    // Keep the comparison controls available while the worker is preparing
    // the pair. Size the header before measuring any plan or details pane.
    searchBar.classList.toggle('comparing', diffMode);
    if (diffMode) {
        syncDiffPresentationBar(searchBar);
    } else {
        searchBar.querySelector('.diff-presentation-bar')?.remove();
    }

    if (diffResult === null) {
        // Mount details first. Otherwise a taller temporary tree viewport
        // can clamp its saved row to the top before the panel takes space.
        if (!keepControls) renderFullscreenInfoPanel(ref);
        renderPlainRuleTreeInto(container, ref, renderKey, 'fs', query);
    } else {
        renderFullscreenDiffPair(container, key, diffResult, keepControls);
        InfoTargetController.syncInfoControls(container);
    }

    if (opening) transferInfoPins(root, 'in');
    if (infoScroll.size || (diffResult && !keepControls)) {
        // Keep the inactive tab offsets too. Diff mode rebuilds both panels
        // when changing just one tab. The map dies with this overlay.
        pendingInfoScroll.set(root, infoScroll);
        for (const content of /** @type {NodeListOf<HTMLElement>} */ (root.querySelectorAll('.rule-info-panel.visible .rule-info-content'))) {
            const key = fullscreenInfoKey(content);
            const snapshot = infoScroll.get(key);
            const pane = infoScrollPaneForContent(content);
            if (pane) {
                restorePanePosition(pane, snapshot);
                infoScroll.delete(key);
            }
        }
    }
    syncFullscreenBackgroundInert();
    // Hand off a pending result by identity. The two cameras are independent
    // and the timeline may still be waiting for its layout.
    const match = opening && query ? activeSearchMatch() : null;
    if (match?.type === 'rule') revealGraphNode(match, 'nearest');
    updateSearchLabelHighlights(query);
    if (keptFocus?.isConnected) keptFocus.focus({ preventScroll: true });
    else {
        const replacement = focusKey && Array.from(/** @type {NodeListOf<HTMLButtonElement>} */ (dialog.querySelectorAll(toolbarButtons)))
            .find(button => toolbarFocusKey(button) === focusKey && !button.disabled && button.offsetParent !== null);
        if (replacement) replacement.focus({ preventScroll: true });
        else focusFullscreenDialog();
    }
    reactivateActiveSearchMatchForRule(ref.si, ref.gi, ref.ri);
    scheduleSearchRefresh();
}

/**
 * @param {string} [query]
 * @param {'search' | 'plan'} [refresh]
 */
function syncFullscreenOverlay(query = currentSearchQuery(), refresh) {
    const ref = fullscreenCurrentRule();
    if (ref === null) {
        removeFullscreenOverlay();
        clearFullscreenBackgroundInert();
        updateSearchScope();
        return;
    }
    renderFullscreenOverlayContents(ref, query, refresh);
    updateSearchScope();
}

/** @returns {HTMLElement} */
function fullscreenAppRoot() {
    return /** @type {HTMLElement} */ (requiredShellElement('optimizer-trace-app'));
}

function clearFullscreenBackgroundInert() {
    fullscreenAppRoot().inert = false;
}

function syncFullscreenBackgroundInert() {
    if (!isFullscreenOpen()) {
        clearFullscreenBackgroundInert();
        return;
    }
    fullscreenAppRoot().inert = true;
}

/** @param {RuleRef} ref */
function restoreFullscreenTriggerFocus(ref) {
    const trigger = document.getElementById(
        'fsbtn-' + ref.si + '-' + ref.gi + '-' + ref.ri
    );
    if (trigger === null) {
        // A hidden host mounts no rule cells, so there is nothing to focus.
        if (fullscreenAppRoot().getClientRects().length === 0) return;
        throw new Error('Fullscreen return focus target is missing');
    }
    trigger.focus({ preventScroll: true });
}

// A bulk plan or field change affects whichever presentation is open.
/** @param {'fields'} [reason] */
function refreshFullscreenPlans(reason) {
    if (isFullscreenDiff()) rerenderActiveFullscreenDiff(reason);
    else if (isFullscreenOpen()) syncFullscreenOverlay();
}

/** @param {'fields'} [reason] */
function rerenderActiveFullscreenDiff(reason) {
    if (!isFullscreenDiff()) return;
    // Field edits keep the same pair. Leave both panes and the popover's
    // return target mounted until the worker finishes, even on rapid edits.
    if (reason === 'fields' && activeDiffPendingWithoutResult()) {
        const bar = document.querySelector('#fullscreen-rule .diff-presentation-bar');
        if (bar) {
            bar.setAttribute('aria-busy', 'true');
            const count = bar.querySelector('.diff-change-count');
            if (count) count.textContent = '…';
            for (const step of /** @type {NodeListOf<HTMLButtonElement>} */ (bar.querySelectorAll('.diff-change-nav button'))) step.disabled = true;
            return;
        }
    }
    syncFullscreenOverlay();
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {'plan'} [refresh]
 */
function rerenderFullscreenRuleIfActive(si, gi, ri, refresh) {
    const ref = fullscreenCurrentRule();
    if (ref === null) return;
    if (!RuleRefs.same(ref, si, gi, ri) && !(isFullscreenDiff() && isActiveDiffRule(si, gi, ri))) {
        return;
    }
    syncFullscreenOverlay(undefined, refresh);
}

export {
    clearFullscreenBackgroundInert,
    fullscreenOverlayRoot,
    preserveFullscreenInfoScroll,
    removeFullscreenOverlay,
    refreshFullscreenPlans,
    rerenderActiveFullscreenDiff,
    rerenderFullscreenInfoPanel,
    rerenderFullscreenRuleIfActive,
    restoreFullscreenTriggerFocus,
    syncFullscreenBackgroundInert,
    syncFullscreenOverlay
};
