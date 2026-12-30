import { TraceStore } from './02_trace_store.js';
import { InfoTargetController } from './09_info_target_controller.js';
import { currentTraceStore, ruleKey, ruleRef } from './12_trace_access.js';
import { effectiveRuleFeature } from './12_trace_field_preferences.js';
import { ruleInfoPanelShellHtml } from './14_rule_row_projection.js';
import {
    captureMountedRulePaneScroll,
    captureRuleInfoPaneScroll,
    restoreRuleInfoPaneScroll
} from './14_rule_session_panes.js';
import { ruleHasInfo } from './18_rule_features.js';
import { infoPanelModelHtml } from './18_rule_info_projection.js';
import {
    clearRuleRenderSignature,
    infoContentElement,
    infoScrollPaneForContent,
    projectMountedInfoPanelHeights,
    revealCurrentInfoField,
    ruleRenderSignature,
    setRuleRenderSignature
} from './18_rule_panel_projection.js';
import {
    activeInfoTab,
    infoTabsModel,
    normalizeInfoRenderOptions,
    takeInitialInfoLink
} from './18_rule_panel_state.js';
import { startRulePayloadForRender } from './18_rule_payloads.js';
import {
    currentRulePayloadState,
    elementIntersectsLazyViewport,
    isRuleExpandedInLayout,
    renderPayloadFailure
} from './18_rule_render_status.js';
import { reactivateActiveSearchMatchForRule } from './21_search_projection.js';

/** @import { InfoRenderOptionsInput, InfoScopeOptions, InitialInfoLink } from './types/details' */
/** @import { InfoTab } from './types/model' */

/* Info-panel payload, mount, and scroll lifecycle. */

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {boolean}
 */
function renderRuleInfoPanel(si, gi, ri) {
    let container = document.getElementById('info-content-' + ruleKey(si, gi, ri));
    if (!container) {
        ensureRuleInfoPanelShellMounted(si, gi, ri);
        container = document.getElementById('info-content-' + ruleKey(si, gi, ri));
    }
    if (!container) return false;

    const ref = ruleRef(si, gi, ri);
    const store = currentTraceStore();
    const rule = TraceStore.ruleForRef(store, ref);
    const load = startRulePayloadForRender(store, ref, rule.payload);
    const previous = ruleRenderSignature(container);

    switch (load.state) {
        case 'loading':
            renderRuleInfoLoading(container);
            return true;
        case 'failed':
            if (previous?.kind === 'info' && previous.payloadState === 'failed') {
                return false;
            }
            renderPayloadFailure(container, ref, 'info', rule.handle, load.error);
            setRuleRenderSignature(container, { kind: 'info', payloadState: 'failed' });
            return true;
        case 'decoded':
            if (previous?.kind === 'info' && previous.payloadState === 'decoded') {
                return false;
            }
            renderInfoPanel(container, load.value.info, si, gi, ri);
            setRuleRenderSignature(container, { kind: 'info', payloadState: 'decoded' });
            captureMountedRulePaneScroll(si, gi, ri);
            reactivateActiveSearchMatchForRule(si, gi, ri);
            return true;
    }
}

/**
 * @param {HTMLElement} container
 * @param {InfoTab[]} sections
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {InfoRenderOptionsInput} [options]
 */
function renderInfoPanel(
    container,
    sections,
    si,
    gi,
    ri,
    options = {}
) {
    const renderOptions = normalizeInfoRenderOptions(options);
    const model = infoTabsModel(sections, si, gi, ri);
    const panel = /** @type {HTMLElement | null} */ (container.closest('.rule-info-panel'));
    if (!panel) throw new Error('Info content is outside its rule info panel');
    const ref = ruleRef(si, gi, ri);
    captureRuleInfoPaneScroll(ref, panel);
    InfoTargetController.releaseInfoHosts(container);
    panel.classList.toggle('info-panel-tabbed', model !== null);
    container.classList.remove('render-pending');
    const link = !renderOptions.idScope && model ? takeInitialInfoLink(ref, sections) : undefined;
    if (model) {
        const activeTab = activeInfoTab(model, si, gi, ri);
        container.innerHTML = infoPanelModelHtml(
            model,
            activeTab,
            si,
            gi,
            ri,
            renderOptions
        );
        InfoTargetController.syncInfoControls(container);
    } else {
        container.innerHTML = '';
    }
    projectMountedInfoPanelHeights(panel);
    restoreRuleInfoPaneScroll(ref, panel);
    if (link) showInitialLink(container, link);
}

// Show the chosen example without clicking, stealing keyboard focus or
// scrolling the timeline away from other open columns.

/**
 * @param {HTMLElement} container
 * @param {InitialInfoLink} link
 */
function showInitialLink(container, link) {
    const sections = container.querySelectorAll('.info-tab-panel > .info-section');
    if (link.section >= sections.length) return;
    const section = sections[link.section];
    const selector = link.graphNode !== undefined ? '[data-graph-node-id="' + window.CSS.escape(link.graphNode) + '"]'
        : link.graphEdge !== undefined ? '[data-graph-edge-id="' + window.CSS.escape(link.graphEdge) + '"]'
        : ':scope > .info-target-body';
    const host = section.querySelector(selector);
    if (!host?.matches('[data-trace-action="activate-info-target"]')) return;
    InfoTargetController.selectInitialLink(host);
    const pane = /** @type {HTMLElement | null} */ (host.closest('.info-graph-model')) ?? infoScrollPaneForContent(container);
    if (!pane) return;
    const rect = pane.getBoundingClientRect(), item = host.getBoundingClientRect();
    if (pane.scrollWidth > pane.clientWidth) pane.scrollLeft += (item.left + item.right - rect.left - rect.right) / 2;
    // The path can be visible while the labels at its ends are clipped.
    const margin = link.graphEdge === undefined ? 0 : 18;
    if (item.top - margin < rect.top || item.bottom + margin > rect.bottom) {
        pane.scrollTop += (item.top + item.bottom - rect.top - rect.bottom) / 2;
    }
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {InfoScopeOptions} [options]
 */
function scrollRuleInfoFieldDetailIntoView(
    si,
    gi,
    ri,
    options = {}
) {
    const container = infoContentElement(si, gi, ri, options);
    const pane = container && infoScrollPaneForContent(container);
    if (pane) revealCurrentInfoField(pane);
}

/** @param {HTMLElement} container */
function renderRuleInfoLoading(container) {
    InfoTargetController.releaseInfoHosts(container);
    clearRuleRenderSignature(container);
    container.classList.add('render-pending');
    container.innerHTML = '<div class="info-loading">Rendering info</div>';
}

/**
 * @param {HTMLElement} content
 * @returns {boolean}
 */
function infoPanelNeedsRender(content) {
    return ruleRenderSignature(content)?.kind !== 'info';
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 */
function requestRuleInfoRenderIfVisible(si, gi, ri) {
    if (!effectiveRuleFeature(si, gi, ri, 'info') || !ruleHasInfo(ruleRef(si, gi, ri))) return;
    if (!isRuleExpandedInLayout(si, gi, ri)) return;

    const key = ruleKey(si, gi, ri);
    const panel = document.getElementById('info-' + key);
    const content = document.getElementById('info-content-' + key);
    const ruleElement = document.getElementById('rule-' + key);
    if (!panel || !content || !ruleElement || !panel.classList.contains('visible')) return;

    if (!elementIntersectsLazyViewport(ruleElement)) {
        const payloadState = currentRulePayloadState(si, gi, ri);
        if (!content.firstChild &&
            ruleRenderSignature(content) === null &&
            (payloadState === 'unrequested' || payloadState === 'pending')) {
            renderRuleInfoLoading(content);
        }
        return;
    }

    if (infoPanelNeedsRender(content)) renderRuleInfoPanel(si, gi, ri);
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 */
function ensureRuleInfoPanelShellMounted(si, gi, ri) {
    const ref = ruleRef(si, gi, ri);
    if (!ruleHasInfo(ref)) return;

    const key = ruleKey(si, gi, ri);
    if (document.getElementById('info-content-' + key)) return;

    const cell = document.getElementById('rule-' + key);
    if (!cell) return;

    const content = /** @type {HTMLElement | null} */ (cell.querySelector('.rule-exp-wrap > .rule-content'));
    if (!content) {
        throw new Error('Mounted rule is missing its content wrapper: ' + key);
    }

    content.insertAdjacentHTML('beforeend', ruleInfoPanelShellHtml(ref));
    projectMountedInfoPanelHeights(content);
}

export {
    infoPanelNeedsRender,
    renderInfoPanel,
    renderRuleInfoLoading,
    renderRuleInfoPanel,
    requestRuleInfoRenderIfVisible,
    scrollRuleInfoFieldDetailIntoView
};
