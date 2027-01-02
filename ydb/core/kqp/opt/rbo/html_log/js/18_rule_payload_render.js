import { TraceStore } from './02_trace_store.js';
import { currentTraceStore, ruleKey } from './12_trace_access.js';
import { effectiveRuleFeature, pinnedFieldRenderSignature } from './12_trace_field_preferences.js';
import { restoreRuleTreePaneScroll } from './14_rule_session_panes.js';
import { renderBoundedText } from './17_text_view.js';
import { disposePlanViewsInSubtree, renderPlanView } from './17_plan_view.js';
import { setRuleRenderSignature } from './18_rule_panel_projection.js';
import { startRulePayloadForRender } from './18_rule_payloads.js';
import {
    clearRuleTreePending,
    plainRuleTreeRenderNeeded,
    renderPayloadFailure,
    renderPayloadPending
} from './18_rule_render_status.js';
import { updateRuleFeatureButtons } from './18_rule_ui_controls.js';
import { currentSearchQuery } from './21_runtime_search.js';
import { reactivateActiveSearchMatchForRule } from './21_search_projection.js';
import { diffRuntime } from './22_diff_runtime.js';

/** @import { PlainTreeRenderResult, RuleBodyPayloadState } from './types/details' */
/** @import { PlanRule, RuleRef, TextRule } from './types/model' */
/** @import { TreeIdScope } from './types/tree' */

/* Lazy payload acquisition and rule-body rendering. */

/**
 * @param {string} query
 * @param {boolean} showFields
 * @param {boolean} showPinned
 * @param {RuleBodyPayloadState} payloadState
 * @returns {PlainTreeRenderResult}
 */
function plainTreeRenderResult(query, showFields, showPinned, payloadState) {
    return { query, showFields, showPinned, payloadState };
}

/**
 * @param {HTMLElement} container
 * @param {PlanRule} rule
 * @param {RuleRef} ref
 * @param {string} renderKey
 * @param {TreeIdScope} idScope
 * @param {string} query
 * @returns {PlainTreeRenderResult}
 */
function renderPlanRuleBody(container, rule, ref, renderKey, idScope, query) {
    const load = startRulePayloadForRender(currentTraceStore(), ref, rule.payload);
    const showFields = effectiveRuleFeature(ref.si, ref.gi, ref.ri, 'fields');
    const showPinned = effectiveRuleFeature(ref.si, ref.gi, ref.ri, 'pinned');
    switch (load.state) {
        case 'loading':
            renderPayloadPending(container, rule.handle);
            return plainTreeRenderResult(query, showFields, showPinned, 'pending');
        case 'failed':
            renderPayloadFailure(container, ref, 'trees', rule.handle, load.error);
            return plainTreeRenderResult(query, showFields, showPinned, 'failed');
        case 'decoded':
            container.classList.remove('render-pending');
            renderPlanView(
                container,
                load.value.tree,
                ref,
                renderKey,
                'plain',
                idScope,
                showFields,
                showPinned,
                query
            );
            restoreRuleTreePaneScroll(ref, container);
            return plainTreeRenderResult(query, showFields, showPinned, 'rendered');
    }
}

/**
 * @param {HTMLElement} container
 * @param {TextRule} rule
 * @param {RuleRef} ref
 * @param {string} query
 * @returns {PlainTreeRenderResult}
 */
function renderTextRuleBody(container, rule, ref, query) {
    const load = startRulePayloadForRender(currentTraceStore(), ref, rule.payload);
    switch (load.state) {
        case 'loading':
            renderPayloadPending(container, rule.handle);
            return plainTreeRenderResult(query, false, false, 'pending');
        case 'failed':
            renderPayloadFailure(container, ref, 'text', rule.handle, load.error);
            return plainTreeRenderResult(query, false, false, 'failed');
        case 'decoded':
            container.classList.remove('render-pending');
            disposePlanViewsInSubtree(container);
            renderBoundedText(container, load.value.text, query, ref, 'label', load.value.language);
            restoreRuleTreePaneScroll(ref, container);
            return plainTreeRenderResult(
                query,
                false,
                false,
                load.value.text.length ? 'rendered' : 'empty'
            );
    }
}

/**
 * @param {HTMLElement} container
 * @param {RuleRef} ref
 * @param {string} renderKey
 * @param {TreeIdScope} idScope
 * @param {string} query
 * @returns {PlainTreeRenderResult}
 */
function renderPlainRuleTreeInto(container, ref, renderKey, idScope, query) {
    const store = currentTraceStore();
    const rule = TraceStore.ruleForRef(store, ref);
    container.classList.remove('fullscreen-diff-wrap');
    container.classList.remove('diff-tree-wrap');
    switch (rule.type) {
        case 'plan':
            return renderPlanRuleBody(container, rule, ref, renderKey, idScope, query);
        case 'text':
            return renderTextRuleBody(container, rule, ref, query);
    }
}

/**
 * @param {RuleRef} ref
 * @param {string} query
 * @returns {boolean}
 */
function renderPlainRuleTree(ref, query) {
    const ruleKeyValue = ruleKey(ref.si, ref.gi, ref.ri);
    const container = document.getElementById('tree-' + ruleKeyValue);
    if (!container) {
        clearRuleTreePending(ref.si, ref.gi, ref.ri);
        return false;
    }

    clearRuleTreePending(ref.si, ref.gi, ref.ri);

    const rendered = renderPlainRuleTreeInto(container, ref, ruleKeyValue, '', query);
    setRuleRenderSignature(container, {
        kind: 'plain-tree',
        query: rendered.query,
        showFields: rendered.showFields,
        showPinned: rendered.showPinned,
        pinnedFields: pinnedFieldRenderSignature(),
        payloadState: rendered.payloadState
    });
    updateRuleFeatureButtons(ref.si, ref.gi, ref.ri);
    reactivateActiveSearchMatchForRule(ref.si, ref.gi, ref.ri);
    return true;
}

/** @param {RuleRef | null} ref */
function renderPendingDiffPlainTree(ref) {
    if (!ref) return;
    if (!plainRuleTreeRenderNeeded(ref.si, ref.gi, ref.ri,
                                  currentSearchQuery())) {
        return;
    }
    renderPlainRuleTree(ref, currentSearchQuery());
}

function renderPendingDiffPlainTrees() {
    renderPendingDiffPlainTree(diffRuntime().diffA);
    renderPendingDiffPlainTree(diffRuntime().diffB);
}

export { renderPendingDiffPlainTree, renderPendingDiffPlainTrees, renderPlainRuleTree, renderPlainRuleTreeInto };
