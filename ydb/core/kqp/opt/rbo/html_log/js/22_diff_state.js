import { RuleRefs } from './02_trace_store.js';
import { TraceState } from './03_trace_state.js';
import { TraceDiffState } from './04_core_services.js';
import { currentUiState } from './12_runtime.js';
import {
    adjacentPlanRuleRef,
    fullscreenCurrentRule,
    fullscreenState,
    isFullscreenRule,
    ruleRef,
    ruleSupportsDiff,
    rulesWithinDiffCountLimits
} from './12_trace_access.js';
import { comparisonFieldsForStages } from './12_trace_field_preferences.js';
import { DiffUiRuntime, diffRuntime } from './22_diff_runtime.js';

/** @import { PlanDiffResult, PlanDiffSide } from './types/comparison' */
/** @import { DiffRulePair } from './types/diff' */
/** @import { RuleRef } from './types/model' */
/** @import { FullscreenMode } from './types/runtime' */
/** @import { TraceDiffSession } from './types/services' */

/* Stable diff selection, session, pair identity, and result-cache state. */

/**
 * @param {PlanDiffSide} side
 * @returns {RuleRef | null}
 */
function diffSideSelectedRef(side) {
    const runtime = diffRuntime();
    return side === 'a' ? runtime.diffA : runtime.diffB;
}

/**
 * @param {RuleRef} ref
 * @param {PlanDiffSide} side
 * @returns {string}
 */
function diffSideUnavailableReason(ref, side) {
    const selected = diffSideSelectedRef(side);
    if (RuleRefs.same(selected, ref.si, ref.gi, ref.ri)) return '';
    if (!ruleSupportsDiff(ref)) {
        return 'Diff unavailable: plan exceeds the diff node limit';
    }

    const runtime = diffRuntime();
    const other = side === 'a' ? runtime.diffB : runtime.diffA;
    if (other !== null && !rulesWithinDiffCountLimits(ref, other)) {
        return 'Diff unavailable: plan pair exceeds the comparison limit';
    }
    return '';
}

/**
 * @param {RuleRef} ref
 * @param {PlanDiffSide} side
 * @returns {boolean}
 */
function diffSideAvailableForRule(ref, side) {
    return diffSideUnavailableReason(ref, side) === '';
}

/**
 * @param {RuleRef} ref
 * @param {PlanDiffSide} side
 * @returns {string}
 */
function diffSideButtonTitle(ref, side) {
    const unavailable = diffSideUnavailableReason(ref, side);
    if (unavailable) return unavailable;
    return RuleRefs.same(diffSideSelectedRef(side), ref.si, ref.gi, ref.ri)
        ? 'Clear diff ' + side.toUpperCase() + ' selection'
        : 'Select as diff ' + side.toUpperCase();
}

/* Fullscreen diff presentation: split panes or one combined graph. */
/** @param {boolean} combined */
function setDiffPresentation(combined) {
    DiffUiRuntime.setPresentation(combined);
}

/** @returns {TraceDiffSession} */
function currentDiffSession() {
    return DiffUiRuntime.session();
}

/** @param {TraceDiffSession} session */
function assertDiffSessionWithinCountLimits(session) {
    if ((session.a !== null && !ruleSupportsDiff(session.a)) ||
            (session.b !== null && !ruleSupportsDiff(session.b)) ||
            (session.a !== null && session.b !== null &&
                !rulesWithinDiffCountLimits(session.a, session.b))) {
        throw new Error('Diff session exceeds the plan count limits');
    }
}

/** @param {TraceDiffSession} session */
function applyDiffSession(session) {
    const next = TraceDiffState.cloneSession(session);
    assertDiffSessionWithinCountLimits(next);
    DiffUiRuntime.setSession(next);
}

/**
 * @param {RuleRef | null | undefined} ref
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {boolean}
 */
function sameRuleRef(ref, si, gi, ri) {
    return RuleRefs.same(ref, si, gi, ri);
}

/** @returns {boolean} */
function isDiffActive() {
    const runtime = diffRuntime();
    return runtime.savedDiffState !== null && runtime.diffA !== null && runtime.diffB !== null;
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {boolean}
 */
function isActiveDiffRule(si, gi, ri) {
    const runtime = diffRuntime();
    return ruleSupportsDiff(ruleRef(si, gi, ri)) &&
        isDiffActive() &&
        (sameRuleRef(runtime.diffA, si, gi, ri) || sameRuleRef(runtime.diffB, si, gi, ri));
}

/**
 * @param {RuleRef} ref
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {boolean}
 */
function isOtherActiveDiffRule(ref, si, gi, ri) {
    return isActiveDiffRule(si, gi, ri) &&
        !sameRuleRef(ref, si, gi, ri);
}

/* Delta mode is derived, not stored: an active comparison whose A is the plan
 * immediately before B. Rule navigation then moves the pair together. */

/**
 * @param {RuleRef | null} a
 * @param {RuleRef | null} b
 * @returns {DiffRulePair | null}
 */
function comparablePair(a, b) {
    return a !== null && b !== null && ruleSupportsDiff(a) && ruleSupportsDiff(b) &&
        rulesWithinDiffCountLimits(a, b) ? { a, b } : null;
}

/** @returns {DiffRulePair | null} */
function activeDeltaPair() {
    if (!isDiffActive()) return null;
    const { diffA, diffB } = diffRuntime();
    if (diffA === null || diffB === null) return null;
    const previous = adjacentPlanRuleRef(diffB, 'prev');
    return previous !== null && RuleRefs.same(diffA, previous.si, previous.gi, previous.ri)
        ? { a: diffA, b: diffB }
        : null;
}

/**
 * @param {RuleRef} ref
 * @returns {boolean}
 */
function isActiveDeltaRule(ref) {
    const pair = activeDeltaPair();
    return pair !== null &&
        (sameRuleRef(pair.a, ref.si, ref.gi, ref.ri) || sameRuleRef(pair.b, ref.si, ref.gi, ref.ri));
}

/**
 * @param {'prev' | 'next'} direction
 * @returns {DiffRulePair | null}
 */
function shiftedDeltaPair(direction) {
    const pair = activeDeltaPair();
    if (pair === null) return null;
    return direction === 'prev'
        ? comparablePair(adjacentPlanRuleRef(pair.a, 'prev'), pair.a)
        : comparablePair(pair.b, adjacentPlanRuleRef(pair.b, 'next'));
}

/**
 * @param {RuleRef} ref
 * @returns {DiffRulePair | null}
 */
function deltaPairForRule(ref) {
    return comparablePair(adjacentPlanRuleRef(ref, 'prev'), ref);
}

/**
 * @param {RuleRef} ref
 * @returns {string}
 */
function deltaButtonTitle(ref) {
    if (activeDeltaPair() !== null && sameRuleRef(diffRuntime().diffB, ref.si, ref.gi, ref.ri)) {
        return 'Close comparison with previous rule';
    }
    if (adjacentPlanRuleRef(ref, 'prev') === null) return 'No previous plan to compare';
    return deltaPairForRule(ref) === null
        ? 'Diff unavailable: plan pair exceeds the comparison limit'
        : 'Compare with previous rule';
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {PlanDiffSide | ''}
 */
function diffSideForRule(si, gi, ri) {
    if (!ruleSupportsDiff(ruleRef(si, gi, ri))) return '';
    if (!isDiffActive()) return '';
    const runtime = diffRuntime();
    if (sameRuleRef(runtime.diffA, si, gi, ri)) return 'a';
    if (sameRuleRef(runtime.diffB, si, gi, ri)) return 'b';
    return '';
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {boolean}
 */
function shouldRenderFullscreenDiff(si, gi, ri) {
    return isFullscreenDiff() && isFullscreenRule(si, gi, ri);
}

/**
 * @param {RuleRef} ref
 * @returns {string}
 */
function diffRuleKey(ref) {
    return ref.si + '-' + ref.gi + '-' + ref.ri;
}

/**
 * @param {RuleRef | null} refA
 * @param {RuleRef | null} refB
 * @returns {string}
 */
function diffPairKeyForRefs(refA, refB) {
    if (refA === null || refB === null) return '';
    const fields = JSON.stringify(comparisonFieldsForStages(refA.si, refB.si));
    const pairKey = diffRuleKey(refA) + '|' + diffRuleKey(refB);
    return fields ? pairKey + '|fields:' + fields.length + ':' + fields : pairKey;
}

/** @returns {string} */
function activeDiffPairKey() {
    const runtime = diffRuntime();
    return diffPairKeyForRefs(runtime.diffA, runtime.diffB);
}

/** @returns {string} */
function diffMoveScopeKey() {
    const runtime = diffRuntime();
    if (runtime.diffA === null || runtime.diffB === null) {
        throw new Error('Diff move scope requires both selected rules');
    }
    return 'diff-' + diffRuleKey(runtime.diffA) + '-' + diffRuleKey(runtime.diffB);
}

function invalidateActiveDiffResult() {
    DiffUiRuntime.setResult(null);
}

/**
 * @param {string} pairKey
 * @returns {PlanDiffResult | null}
 */
function cachedDiffResultForPair(pairKey) {
    const cache = diffRuntime().activeDiffCache;
    return cache !== null && cache.pairKey === pairKey ? cache.result : null;
}

/**
 * @param {string} pairKey
 * @param {PlanDiffResult} result
 */
function storeActiveDiffResult(pairKey, result) {
    DiffUiRuntime.setResult({ pairKey, result });
}

/**
 * @param {string} pairKey
 * @returns {boolean}
 */
function hasPendingDiffForPair(pairKey) {
    return diffRuntime().pendingDiffJob?.pairKey === pairKey;
}

/** @returns {boolean} */
function activeDiffPendingWithoutResult() {
    const pairKey = activeDiffPairKey();
    return pairKey !== '' && hasPendingDiffForPair(pairKey) &&
        cachedDiffResultForPair(pairKey) === null;
}

/** @returns {PlanDiffResult | null} */
function activeDiffResultForRender() {
    const pairKey = activeDiffPairKey();
    if (pairKey === '') return null;
    return cachedDiffResultForPair(pairKey);
}

/** @param {number} index */
function setActiveDiffChangeIndex(index) {
    DiffUiRuntime.setChangeCursor({ pairKey: activeDiffPairKey(), index });
}

/**
 * @param {RuleRef} ref
 * @returns {FullscreenMode}
 */
function fullscreenModeForRule(ref) {
    return isActiveDiffRule(ref.si, ref.gi, ref.ri) ? 'diff' : 'rule';
}

/** @returns {boolean} */
function syncFullscreenModeWithDiff() {
    const ref = fullscreenCurrentRule();
    if (!ref) return false;

    const mode = fullscreenModeForRule(ref);
    return TraceState.syncFullscreenMode(currentUiState(), mode);
}

/** @returns {boolean} */
function isFullscreenDiff() {
    const ref = fullscreenCurrentRule();
    return ref !== null &&
        fullscreenState().mode === 'diff' &&
        isActiveDiffRule(ref.si, ref.gi, ref.ri);
}

export {
    activeDeltaPair,
    activeDiffPairKey,
    activeDiffPendingWithoutResult,
    activeDiffResultForRender,
    applyDiffSession,
    cachedDiffResultForPair,
    currentDiffSession,
    deltaButtonTitle,
    deltaPairForRule,
    diffMoveScopeKey,
    diffRuleKey,
    diffSideAvailableForRule,
    diffSideButtonTitle,
    diffSideForRule,
    diffSideUnavailableReason,
    fullscreenModeForRule,
    invalidateActiveDiffResult,
    isActiveDeltaRule,
    isActiveDiffRule,
    isDiffActive,
    isFullscreenDiff,
    isOtherActiveDiffRule,
    sameRuleRef,
    setActiveDiffChangeIndex,
    setDiffPresentation,
    shiftedDeltaPair,
    shouldRenderFullscreenDiff,
    storeActiveDiffResult,
    syncFullscreenModeWithDiff
};
