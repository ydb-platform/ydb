import { TraceStore } from './02_trace_store.js';
import { currentTraceStore, ruleRef } from './12_trace_access.js';
import { effectiveRuleFeature, pinnedValuesAvailable } from './12_trace_field_preferences.js';
import { ruleHasOpenInfoDetails } from './18_rule_panel_state.js';
import { shouldRenderFullscreenDiff } from './22_diff_state.js';

/** @import { RuleRef } from './types/model' */
/** @import { RuleFeature } from './types/runtime' */

/* Read-only feature availability; independent of DOM and rendering lifecycle. */

/**
 * @param {RuleRef} ref
 * @returns {boolean}
 */
function ruleHasFields(ref) {
    return TraceStore.ruleForRef(currentTraceStore(), ref).features.fields;
}

/**
 * @param {RuleRef} ref
 * @returns {boolean}
 */
function ruleHasPinned(ref) {
    return pinnedValuesAvailable(ref.si, ref.gi, ref.ri);
}

/**
 * @param {RuleRef} ref
 * @returns {boolean}
 */
function ruleHasInfo(ref) {
    if (ruleHasOpenInfoDetails(ref)) return true;
    const store = currentTraceStore();
    const rule = TraceStore.ruleForRef(store, ref);
    // The main pane already reports a failed tile. Its info uses the same payload.
    return rule.features.info && TraceStore.payloadState(store, 'info', rule.handle).state !== 'failed';
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {boolean}
 */
function shouldShowRuleInfoPanelShell(si, gi, ri) {
    return effectiveRuleFeature(si, gi, ri, 'info') &&
        ruleHasFeature(si, gi, ri, 'info') &&
        !shouldRenderFullscreenDiff(si, gi, ri);
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {RuleFeature} feature
 * @returns {boolean}
 */
function ruleHasFeature(si, gi, ri, feature) {
    const ref = ruleRef(si, gi, ri);
    switch (feature) {
    case 'fields':
        return ruleHasFields(ref);
    case 'pinned':
        return ruleHasPinned(ref);
    case 'info':
        return ruleHasInfo(ref);
    }
}

export { ruleHasFeature, ruleHasFields, ruleHasInfo, ruleHasPinned, shouldShowRuleInfoPanelShell };
