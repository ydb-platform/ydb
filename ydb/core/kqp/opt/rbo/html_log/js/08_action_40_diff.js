import { RuleRefs } from './02_trace_store.js';
import { TraceState } from './03_trace_state.js';
import { TraceDiffState } from './04_core_services.js';
import {
    fullscreenCurrentRule,
    fullscreenState,
    isFullscreenOpen,
    ruleRef,
    rulesWithinDiffCountLimits
} from './12_trace_access.js';
import { collapseLayout, openRulePath } from './13_layout_updates.js';
import { updateDiffSelectionButtonContent } from './14_rule_row_projection.js';
import { refreshVirtualRowsNow } from './14_virtual_update.js';
import {
    captureRuleViewportAnchor,
    revealDiffPairInTrace,
    restoreDiffActivationViewport,
    restoreRuleViewport
} from './15_trace_viewport_anchor.js';
import { renderPendingDiffPlainTrees } from './18_rule_payload_render.js';
import { rerenderActiveFullscreenDiff, syncFullscreenOverlay } from './19_fullscreen_overlay.js';
import { saveLayoutState } from './20_display_navigation_controls.js';
import { currentSearchQuery } from './21_runtime_search.js';
import { planViewMode, setPlanViewMode } from './17_plan_view_state.js';
import { invalidatePlanSearch, thawSearchMatches, updateSearchLabelHighlights } from './21_search_results.js';
import { rerenderAllTrees, restoreSearchViewportState, saveSearchViewportState } from './21_search_ui.js';
import {
    activeDeltaPair,
    activeDiffPairKey,
    applyDiffSession,
    cachedDiffResultForPair,
    currentDiffSession,
    deltaPairForRule,
    diffSideAvailableForRule,
    invalidateActiveDiffResult,
    isActiveDeltaRule,
    setActiveDiffChangeIndex,
    setDiffPresentation,
    shiftedDeltaPair,
    syncFullscreenModeWithDiff
} from './22_diff_state.js';
import { clearDiffMoveArrows, scheduleDiffMoveArrows } from './22_diff_view_arrows.js';
import {
    activeDiffChanges,
    clearDiffSelectionButtons,
    renderDiffInlineTrees,
    revealDiffChange,
    updateDiffButton,
    updateDiffChangeSteppers
} from './22_diff_view_projection.js';
import { beginPendingDiffJob, cancelPendingDiffJob } from './22_diff_worker.js';
import {
    closeDiffSession,
    keepFullscreenRulePathOpen,
    refreshDiffLayout,
    restoreDiffLayout
} from './22_diff_lifecycle.js';

/** @import { TraceActionContext } from './08_action_00_context.js' */
/** @import { TraceFullscreenNavigationActions } from './08_action_30_fullscreen_navigation.js' */
/** @import { DiffRulePair } from './types/diff' */
/** @import { RuleViewportAnchor } from './types/layout' */
/** @import { RuleRef } from './types/model' */
/** @import { TraceDiffSelection, TraceDiffSession, TraceDiffSide, TraceViewportState } from './types/services' */

/**
 * @param {TraceActionContext} context
 * @param {TraceFullscreenNavigationActions} fullscreenNavigation
 */
function createTraceDiffActions(context, fullscreenNavigation) {
    const { byId, consumeEvent, diffState, uiState } = context;
    const setFullscreenRuleAction = fullscreenNavigation.fullscreen.setFullscreenRule;

    /** @param {TraceDiffSession} session */
    function applyDiffSessionFromAction(session) {
        thawSearchMatches();
        applyDiffSession(session);
        if (diffState().savedDiffState === null) clearDiffMoveArrows();
    }

    /**
     * @param {TraceViewportState | null} restoreViewport
     * @param {RuleViewportAnchor} releasedAnchor
     */
    function restoreReleasedDiffRuleViewport(restoreViewport, releasedAnchor) {
        const restored = restoreRuleViewport(releasedAnchor);
        if (restored) return;

        if (restoreViewport !== null) restoreSearchViewportState(restoreViewport);
    }

    function onDiffButtonClickAction() {
        if (diffState().savedDiffState) {
            closeDiffFullAction();
        } else if (diffState().diffA || diffState().diffB) {
            cancelPendingDiffJob();
            invalidateActiveDiffResult();
            clearDiffSelectionAction('both');
            updateDiffButton();
        }
    }

    /**
     * @param {TraceDiffSide} keepWhich
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     */
    function exitDiffKeepOtherFromRuleAction(keepWhich, si, gi, ri) {
        const keepFullscreen = isFullscreenOpen();
        exitDiffKeepOtherAction(keepWhich, ruleRef(si, gi, ri));
        if (keepFullscreen) setFullscreenRuleAction(si, gi, ri);
    }

    /**
     * @param {TraceDiffSide} side
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @returns {string}
     */
    function diffSideButtonId(side, si, gi, ri) {
        return (side === 'a' ? 'abtn-' : 'bbtn-') + si + '-' + gi + '-' + ri;
    }

    /**
     * @param {TraceDiffSide} side
     * @returns {'selected-a' | 'selected-b'}
     */
    function diffSideSelectedClass(side) {
        return side === 'a' ? 'selected-a' : 'selected-b';
    }

    /**
     * @param {TraceDiffSide} side
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {Event | undefined} ev
     * @returns {boolean}
     */
    function setDiffSideAction(side, si, gi, ri, ev) {
        consumeEvent(ev);
        const ref = ruleRef(si, gi, ri);
        if (!diffSideAvailableForRule(ref, side)) return false;

        const outcome = TraceDiffState.selectSide(
            currentDiffSession(),
            side,
            ref
        );

        if (outcome.action === 'exit-keep-other') {
            cancelPendingDiffJob();
            invalidateActiveDiffResult();
            exitDiffKeepOtherFromRuleAction(outcome.keepWhich, si, gi, ri);
            updateDiffButton();
            return true;
        }

        if (outcome.action === 'deselect') {
            cancelPendingDiffJob();
            invalidateActiveDiffResult();
            clearDiffSelectionAction(outcome.clearWhich);
            updateDiffButton();
            return true;
        }

        cancelPendingDiffJob();
        invalidateActiveDiffResult();
        clearDiffSelectionButtons(outcome.clearWhich);
        applyDiffSessionFromAction(outcome.session);
        if (!outcome.shouldShowInline) refreshVirtualRowsNow();
        const btn = byId(diffSideButtonId(side, si, gi, ri));
        if (btn) btn.classList.add(diffSideSelectedClass(side));
        updateDiffSelectionButtonContent();

        if (outcome.shouldShowInline) {
            showDiffInlineAction(ref);
        }
        updateDiffButton();
        syncFullscreenOverlay();
        return true;
    }

    /**
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {Event | undefined} ev
     */
    function setDiffAAction(si, gi, ri, ev) {
        setDiffSideAction('a', si, gi, ri, ev);
    }

    /**
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {Event | undefined} ev
     */
    function setDiffBAction(si, gi, ri, ev) {
        setDiffSideAction('b', si, gi, ri, ev);
    }

    /**
     * @param {TraceDiffSelection} which
     * @returns {true}
     */
    function clearDiffSelectionAction(which) {
        cancelPendingDiffJob();
        invalidateActiveDiffResult();
        const outcome = TraceDiffState.clearSelection(currentDiffSession(), which);
        const layoutChange = restoreDiffLayout(outcome);
        clearDiffSelectionButtons(which);
        applyDiffSessionFromAction(outcome.session);
        syncFullscreenModeWithDiff();
        refreshDiffLayout(keepFullscreenRulePathOpen(layoutChange));
        if (outcome.restoreViewport !== null) {
            restoreSearchViewportState(outcome.restoreViewport);
        }
        rerenderAllTrees(currentSearchQuery());
        updateSearchLabelHighlights(currentSearchQuery());
        scheduleDiffMoveArrows();
        updateDiffSelectionButtonContent();
        updateDiffButton();
        return true;
    }

    /** @returns {true} */
    function closeDiffFullAction() {
        thawSearchMatches();
        return closeDiffSession({ restoreViewport: restoreSearchViewportState, rerenderTrees: rerenderAllTrees });
    }

    /**
     * @param {TraceDiffSide} keepWhich
     * @param {RuleRef} releasedRef
     * @returns {true}
     */
    function exitDiffKeepOtherAction(keepWhich, releasedRef) {
        cancelPendingDiffJob();
        invalidateActiveDiffResult();
        const outcome = TraceDiffState.exitKeepOther(currentDiffSession(), keepWhich);
        const restoreViewport = outcome.restoreViewport;
        const releasedAnchor = captureRuleViewportAnchor(releasedRef);
        let layoutChange = restoreDiffLayout(outcome);
        clearDiffSelectionButtons(outcome.clearWhich);
        applyDiffSessionFromAction(outcome.session);
        syncFullscreenModeWithDiff();
        layoutChange = keepFullscreenRulePathOpen(layoutChange);
        refreshDiffLayout(layoutChange);
        restoreReleasedDiffRuleViewport(restoreViewport, releasedAnchor);
        rerenderAllTrees(currentSearchQuery());
        updateSearchLabelHighlights(currentSearchQuery());
        updateDiffSelectionButtonContent();
        return true;
    }

    /* Select both endpoints in one transition. Fullscreen follows the pair's
     * B rule, so shifting a delta pair never strands the dialog on a dropped rule. */
    /** @param {DiffRulePair} pair */
    function selectDiffPairAction(pair) {
        cancelPendingDiffJob();
        invalidateActiveDiffResult();
        clearDiffSelectionButtons('both');
        applyDiffSessionFromAction(TraceDiffState.selectPair(currentDiffSession(), pair.a, pair.b));
        const fullscreen = fullscreenCurrentRule();
        const fullscreenMode = fullscreenState().mode;
        if (fullscreen !== null && fullscreenMode !== null &&
                !RuleRefs.same(pair.a, fullscreen.si, fullscreen.gi, fullscreen.ri) &&
                !RuleRefs.same(pair.b, fullscreen.si, fullscreen.gi, fullscreen.ri)) {
            TraceState.setFullscreenState(uiState(), { mode: fullscreenMode, currentRule: pair.b });
        }
        // The new endpoints may sit in collapsed stages; showing the comparison
        // opens their paths before any projection runs.
        showDiffInlineAction(pair.b);
        updateDiffSelectionButtonContent();
        if (!fullscreen) revealDiffPairInTrace();
    }

    /**
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {Event | undefined} ev
     */
    function compareWithPreviousRuleAction(si, gi, ri, ev) {
        consumeEvent(ev);
        const ref = ruleRef(si, gi, ri);
        const active = activeDeltaPair();
        if (active !== null && RuleRefs.same(active.b, si, gi, ri)) {
            closeDiffFullAction();
            return;
        }
        const pair = deltaPairForRule(ref);
        if (pair !== null) selectDiffPairAction(pair);
    }

    /**
     * @param {'prev' | 'next'} direction
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {Event | undefined} ev
     * @returns {boolean}
     */
    function navigateDeltaPairAction(direction, si, gi, ri, ev) {
        if (!isActiveDeltaRule(ruleRef(si, gi, ri))) return false;
        consumeEvent(ev);
        const pair = shiftedDeltaPair(direction);
        if (pair !== null) selectDiffPairAction(pair);
        return true;
    }

    /**
     * @param {-1 | 1} direction
     * @param {Event | undefined} ev
     */
    function stepPairAction(direction, ev) {
        consumeEvent(ev);
        const pair = shiftedDeltaPair(direction < 0 ? 'prev' : 'next');
        if (pair) selectDiffPairAction(pair);
    }

    /** @param {Event | undefined} ev */
    function openCombinedAction(ev) {
        consumeEvent(ev);
        const { diffB: b, savedDiffState } = diffState();
        if (!b || !savedDiffState) return;
        setDiffPresentation(true);
        fullscreenNavigation.fullscreen.enterDiffFullscreen(b.si, b.gi, b.ri);
    }

    /**
     * @param {-1 | 1} direction
     * @param {Event | undefined} ev
     */
    function stepDiffChangeAction(direction, ev) {
        consumeEvent(ev);
        const changes = activeDiffChanges();
        if (changes === null || changes.stops.length === 0) return;
        const count = changes.stops.length;
        const index = (changes.index + direction + count) % count;
        setActiveDiffChangeIndex(index);
        updateDiffChangeSteppers();
        if (!isFullscreenOpen()) revealDiffPairInTrace();
        revealDiffChange(changes.stops[index]);
    }

    /**
     * @param {RuleRef} anchorRef
     * @returns {boolean}
     */
    function showDiffInlineAction(anchorRef) {
        const diffA = diffState().diffA;
        const diffB = diffState().diffB;
        if (diffA === null || diffB === null) return false;
        if (!rulesWithinDiffCountLimits(diffA, diffB)) return false;
        const pairKey = activeDiffPairKey();
        const cached = cachedDiffResultForPair(pairKey);
        const startDiff = TraceDiffState.beginInline(
            currentDiffSession(),
            diffState().savedDiffState ? null : saveLayoutState(),
            diffState().savedDiffState ? null : saveSearchViewportState()
        );
        applyDiffSessionFromAction(startDiff.session);
        const fullscreen = isFullscreenOpen();
        const anchor = fullscreen ? null : captureRuleViewportAnchor(anchorRef);

        let layoutChange = collapseLayout();

        const targets = [diffA, diffB];
        for (const target of targets) {
            if (planViewMode(target) !== 'text') continue;
            setPlanViewMode(target, 'tree');
            invalidatePlanSearch();
        }
        for (let t = 0; t < 2; t++) {
            const d = targets[t];
            layoutChange = TraceState.mergeTransitionSummary(
                layoutChange,
                openRulePath(d.si, d.gi, d.ri)
            );
        }
        syncFullscreenModeWithDiff();
        refreshDiffLayout(keepFullscreenRulePathOpen(layoutChange));
        if (anchor !== null) {
            restoreDiffActivationViewport(anchor);
        }

        if (cached) {
            renderDiffInlineTrees(cached);
            rerenderActiveFullscreenDiff();
        } else {
            beginPendingDiffJob(pairKey);
            renderPendingDiffPlainTrees();
            if (fullscreen) syncFullscreenOverlay();
        }

        updateDiffButton();
        return true;
    }

    const diffActions = {
        clearDiffSelection: clearDiffSelectionAction,
        closeDiffFull: closeDiffFullAction,
        compareWithPreviousRule: compareWithPreviousRuleAction,
        exitDiffKeepOther: exitDiffKeepOtherAction,
        exitDiffKeepOtherFromRule: exitDiffKeepOtherFromRuleAction,
        navigateDeltaPair: navigateDeltaPairAction,
        stepPair: stepPairAction,
        openCombined: openCombinedAction,
        onDiffButtonClick: onDiffButtonClickAction,
        setDiffA: setDiffAAction,
        setDiffB: setDiffBAction,
        showDiffInline: showDiffInlineAction,
        stepDiffChange: stepDiffChangeAction
    };

    return diffActions;
}

export { createTraceDiffActions };
