import { TracePayloads } from './01_trace_decode_repository.js';
import { RuleRefs, TraceStore } from './02_trace_store.js';
import { TraceState } from './03_trace_state.js';
import { PlanDiff } from './04_plan_diff.js';
import { activeTraceRuntime, currentUiState, loadedTraceRuntime } from './12_runtime.js';
import { activeTraceIds } from './12_trace_selection.js';

/** @import { InfoTab, PlanNode, PlanRule, RuleRef, TraceFieldDefinition, TraceFieldKey } from './types/model' */
/** @import { TraceFieldPreset, TraceRule } from './types/model' */
/** @import { DecodedTraceRule, FullscreenUiState, RuleUiState, StageUiState, TraceStoreData } from './types/runtime' */

/* Read-only access and layout helpers over the active trace store. */

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {boolean}
 */
function validRuleRef(si, gi, ri) {
    const active = activeTraceRuntime();
    return active.kind === 'loaded' && RuleRefs.isValid(active.store, si, gi, ri);
}

/**
 * @param {number} si
 * @returns {StageUiState}
 */
function stageState(si) { return currentUiState().stages[si]; }

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {RuleUiState}
 */
function ruleState(si, gi, ri) {
    return currentUiState().stages[si].groups[gi].rules[ri];
}

/**
 * @param {number} si
 * @returns {boolean}
 */
function effectiveStageOpen(si) {
    return stageState(si).open;
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {boolean}
 */
function effectiveRuleOpen(si, gi, ri) {
    return ruleState(si, gi, ri).open;
}

/** @returns {TraceStoreData} */
function currentTraceStore() {
    return loadedTraceRuntime().store;
}
/** @returns {number} */
function currentStageCount() {
    const active = activeTraceRuntime();
    return active.kind === 'loaded' ? TraceStore.stageCount(active.store) : 0;
}

/**
 * @param {number} si
 * @returns {boolean}
 */
function stageHasRules(si) {
    return TraceStore.hasStageRules(currentTraceStore(), si);
}
/** @returns {boolean} */
function traceHasEmptyStages() {
    for (let si = 0; si < currentStageCount(); si++) {
        if (!stageHasRules(si)) return true;
    }
    return false;
}

/**
 * @param {number} si
 * @returns {number}
 */
function groupCount(si) { return TraceStore.groupCount(currentTraceStore(), si); }

/**
 * @param {number} si
 * @param {number} gi
 * @returns {number}
 */
function groupRuleCount(si, gi) {
    return TraceStore.groupRuleCount(currentTraceStore(), si, gi);
}
/** @returns {string} */
function pinnedFieldSelectionKey() {
    return 'selection:' + JSON.stringify(activeTraceIds());
}

/** @returns {TraceFieldDefinition[]} */
function traceNodeFields() {
    return TraceStore.nodeFields(currentTraceStore());
}

/** @returns {TraceFieldKey[]} */
function traceDefaultPinnedFieldKeys() {
    return TraceStore.pinnedFields(currentTraceStore()).slice();
}

/** @returns {TraceFieldPreset[]} */
function tracePinnedFieldPresets() {
    return TraceStore.pinnedFieldPresets(currentTraceStore());
}

/** @returns {Set<string>} */
function traceNodeFieldAvailableMap() {
    /** @type {Set<string>} */
    const available = new Set();
    for (const field of traceNodeFields()) available.add(field.key);
    return available;
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {string}
 */
function ruleKey(si, gi, ri) { return RuleRefs.key(si, gi, ri); }

/**
 * @param {number} si
 * @returns {string}
 */
function traceStageName(si) { return TraceStore.stageName(currentTraceStore(), si); }

/**
 * @param {number} si
 * @returns {number}
 */
function traceStageRuleCount(si) {
    return TraceStore.stageRuleCount(currentTraceStore(), si);
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {TraceRule}
 */
function traceRule(si, gi, ri) {
    return TraceStore.rule(currentTraceStore(), si, gi, ri);
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {number}
 */
function traceRuleStageOrdinal(si, gi, ri) {
    return traceRule(si, gi, ri).stageOrdinal;
}

/**
 * @param {RuleRef} ref
 * @returns {string}
 */
function ruleDisplayName(ref) {
    return TraceStore.ruleForRef(currentTraceStore(), ref).title;
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {TraceRule['type']}
 */
function traceRuleType(si, gi, ri) {
    return traceRule(si, gi, ri).type;
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {DecodedTraceRule}
 */
function traceDecodedRule(si, gi, ri) {
    const store = currentTraceStore();
    return TraceStore.decodedRule(store, TraceStore.rule(store, si, gi, ri).handle);
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {string}
 */
function traceRuleText(si, gi, ri) {
    const decoded = traceDecodedRule(si, gi, ri);
    if (decoded.payload.text === undefined) throw new Error('Rule has no text representation');
    return decoded.payload.text;
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {PlanNode}
 */
function tracePlanTree(si, gi, ri) {
    const decoded = traceDecodedRule(si, gi, ri);
    if (decoded.type !== 'plan') throw new Error('Text rule has no plan tree');
    return decoded.payload.tree;
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {InfoTab[]}
 */
function traceRuleInfo(si, gi, ri) {
    return traceDecodedRule(si, gi, ri).payload.info;
}

/**
 * @param {RuleRef | null | undefined} ref
 * @returns {ref is RuleRef}
 */
function ruleRefValidForCurrentTrace(ref) {
    const active = activeTraceRuntime();
    return ref !== null && ref !== undefined && active.kind === 'loaded' &&
        RuleRefs.isValid(active.store, ref.si, ref.gi, ref.ri);
}

/**
 * @param {RuleRef} ref
 * @returns {boolean}
 */
function ruleHasPlanText(ref) {
    const store = currentTraceStore();
    const rule = TraceStore.ruleForRef(store, ref);
    if (rule.type !== 'plan' || !rule.features.text) return false;
    const load = TracePayloads.load(store.payloads, rule.payload);
    return load.state !== 'decoded' || !!load.value.text;
}

/**
 * @param {RuleRef} ref
 * @returns {boolean}
 */
function ruleIsTextTile(ref) {
    return ruleRefValidForCurrentTrace(ref) &&
        TraceStore.ruleForRef(currentTraceStore(), ref).type === 'text';
}

/**
 * @param {RuleRef | null} ref
 * @returns {PlanRule | null}
 */
function diffablePlanRule(ref) {
    if (!ruleRefValidForCurrentTrace(ref)) return null;
    const rule = TraceStore.ruleForRef(currentTraceStore(), ref);
    return rule.type === 'plan' && PlanDiff.withinNodeCountLimit(rule.nodeCount)
        ? rule
        : null;
}

/**
 * @param {RuleRef | null} ref
 * @returns {boolean}
 */
function ruleSupportsDiff(ref) {
    return diffablePlanRule(ref) !== null;
}

/**
 * @param {RuleRef} refA
 * @param {RuleRef} refB
 * @returns {boolean}
 */
function rulesWithinDiffCountLimits(refA, refB) {
    const ruleA = diffablePlanRule(refA);
    const ruleB = diffablePlanRule(refB);
    return ruleA !== null && ruleB !== null &&
        PlanDiff.withinNodeCountLimits(ruleA.nodeCount, ruleB.nodeCount);
}

/**
 * @param {RuleRef} ref
 * @returns {RuleRef | null}
 */
function previousRuleRef(ref) {
    return TraceStore.previousRuleRef(currentTraceStore(), ref);
}

/**
 * @param {RuleRef} ref
 * @returns {RuleRef | null}
 */
function nextRuleRef(ref) {
    return TraceStore.nextRuleRef(currentTraceStore(), ref);
}

/* Only explicit A/B choices compare unrelated snapshots. Interleaved
 * representations such as an AST and a plan have independent histories. */

/**
 * @param {RuleRef} ref
 * @param {'prev' | 'next'} direction
 * @returns {RuleRef | null}
 */
function adjacentPlanRuleRef(ref, direction) {
    const store = currentTraceStore();
    const source = TraceStore.ruleForRef(store, ref);
    if (source.type !== 'plan') return null;
    const advance = direction === 'prev' ? previousRuleRef : nextRuleRef;
    for (let cursor = advance(ref); cursor !== null; cursor = advance(cursor)) {
        if (store.stages[cursor.si].sourceTraceId !== store.stages[ref.si].sourceTraceId) break;
        const candidate = TraceStore.ruleForRef(store, cursor);
        if (candidate.type === 'plan' && candidate.series === source.series) return cursor;
    }
    return null;
}

/** @param {(si: number, gi: number, ri: number, state: RuleUiState) => void} callback */
function forEachRule(callback) {
    for (let si = 0; si < currentStageCount(); si++) {
        for (let gi = 0; gi < groupCount(si); gi++) {
            for (let ri = 0; ri < groupRuleCount(si, gi); ri++) {
                callback(si, gi, ri, ruleState(si, gi, ri));
            }
        }
    }
}

/** @returns {FullscreenUiState} */
function fullscreenState() {
    return TraceState.fullscreenState(currentUiState());
}

/** @returns {RuleRef | null} */
function fullscreenCurrentRule() {
    return TraceState.fullscreenCurrentRule(currentUiState());
}

/** @returns {boolean} */
function isFullscreenOpen() {
    return fullscreenCurrentRule() !== null;
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {boolean}
 */
function isFullscreenRule(si, gi, ri) {
    return RuleRefs.same(fullscreenCurrentRule(), si, gi, ri);
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {RuleRef}
 */
function ruleRef(si, gi, ri) {
    return RuleRefs.make(si, gi, ri);
}

export {
    adjacentPlanRuleRef,
    currentStageCount,
    currentTraceStore,
    effectiveRuleOpen,
    effectiveStageOpen,
    forEachRule,
    fullscreenCurrentRule,
    fullscreenState,
    groupCount,
    groupRuleCount,
    isFullscreenOpen,
    isFullscreenRule,
    nextRuleRef,
    pinnedFieldSelectionKey,
    previousRuleRef,
    ruleDisplayName,
    ruleHasPlanText,
    ruleIsTextTile,
    ruleKey,
    ruleRef,
    ruleState,
    ruleSupportsDiff,
    rulesWithinDiffCountLimits,
    stageHasRules,
    traceDefaultPinnedFieldKeys,
    traceHasEmptyStages,
    traceNodeFieldAvailableMap,
    traceNodeFields,
    tracePinnedFieldPresets,
    tracePlanTree,
    traceRuleInfo,
    traceRuleStageOrdinal,
    traceRuleText,
    traceRuleType,
    traceStageName,
    traceStageRuleCount,
    validRuleRef
};
