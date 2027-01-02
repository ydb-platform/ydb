import { nextRuleRef, previousRuleRef, isFullscreenOpen, isFullscreenRule, ruleRef } from './12_trace_access.js';
import { withLayoutViewportStability } from './15_trace_viewport_anchor.js';
import { closeFullscreen, isTitleControlClick, setFullscreenFocus } from './18_rule_ui_fullscreen.js';
import { ensureRuleVisible, settleNavigatedRule } from './20_display_navigation_controls.js';
import { thawSearchMatches } from './21_search_results.js';
import { isOtherActiveDiffRule } from './22_diff_state.js';

/** @import { TraceActionContext } from './08_action_00_context.js' */
/** @import { TraceActionEvent } from './types/actions' */

/** @param {TraceActionContext} context */
function createTraceFullscreenNavigationActions(context) {
    const { eventTargetElement, stopEvent } = context;

    /**
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     */
    function enterRuleFullscreenAction(si, gi, ri) {
        thawSearchMatches();
        withLayoutViewportStability(function() {
            setFullscreenFocus(si, gi, ri, 'rule');
        });
    }

    /**
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     */
    function enterDiffFullscreenAction(si, gi, ri) {
        thawSearchMatches();
        withLayoutViewportStability(function() {
            setFullscreenFocus(si, gi, ri, 'diff');
        });
    }

    /**
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     */
    function setFullscreenRuleAction(si, gi, ri) {
        thawSearchMatches();
        withLayoutViewportStability(function() {
            setFullscreenFocus(si, gi, ri);
        });
    }

    /** @param {Event | undefined} ev */
    function closeRuleFullscreenAction(ev) {
        thawSearchMatches();
        closeFullscreen(ev ?? null);
    }

    /**
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {Event | undefined} ev
     */
    function closeRuleFullscreenToRuleAction(si, gi, ri, ev) {
        thawSearchMatches();
        closeFullscreen(ev ?? null, ruleRef(si, gi, ri));
    }

    /** @param {Event | undefined} ev */
    function closeRuleFullscreenFromTitleAction(ev) {
        if (isTitleControlClick(ev)) {
            stopEvent(ev);
            return;
        }
        closeRuleFullscreenAction(ev);
    }

    /**
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {Event | undefined} ev
     */
    function closeRuleFullscreenToRuleFromTitleAction(si, gi, ri, ev) {
        if (isTitleControlClick(ev)) {
            stopEvent(ev);
            return;
        }
        closeRuleFullscreenToRuleAction(si, gi, ri, ev);
    }

    /**
     * @param {Event} ev
     * @returns {boolean}
     */
    function isBackdrop(ev) {
        if (!isFullscreenOpen()) return false;
        // The transparent grid, gaps between the sheets and the margin
        // around the header controls are all part of the backdrop.
        // Chromium can adjust even pointerdown's target on a narrow margin.
        // Its coordinates still describe the user's actual touch.
        const target = ev instanceof window.PointerEvent && ev.pointerType === 'touch'
            ? document.elementFromPoint(ev.clientX, ev.clientY) : eventTargetElement(ev);
        const pane = '.fullscreen-rule:not(.fullscreen-diff-mode) > .rule-exp-wrap, .fullscreen-diff-rule';
        const controls = '.search-wrap, .column-names-row, .diff-presentation-controls > *, .manual-copy';
        // A back/forward history click can be retargeted to a detached node.
        return !!target?.isConnected && !target.closest(pane + ', ' + controls);
    }

    /**
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {Event | undefined} ev
     */
    function toggleRuleFullscreenAction(si, gi, ri, ev) {
        stopEvent(ev);

        if (isFullscreenRule(si, gi, ri)) {
            closeRuleFullscreenAction(ev);
            return;
        }

        setFullscreenRuleAction(si, gi, ri);
    }

    /**
     * @param {'prev' | 'next'} direction
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {TraceActionEvent} ev
     * @param {boolean} blockOtherDiffRule
     * @returns {boolean}
     */
    function navigateRuleDirectionAction(direction, si, gi, ri, ev, blockOtherDiffRule) {
        stopEvent(ev);
        const ref = ruleRef(si, gi, ri);
        const target = direction === 'prev' ? previousRuleRef(ref) : nextRuleRef(ref);
        if (!target) return false;
        if (blockOtherDiffRule &&
            isOtherActiveDiffRule(ref, target.si, target.gi, target.ri)) {
            return false;
        }
        if (isFullscreenOpen()) {
            setFullscreenRuleAction(target.si, target.gi, target.ri);
            return true;
        }
        thawSearchMatches();
        ensureRuleVisible(target.si, target.gi, target.ri);
        settleNavigatedRule(target.si, target.gi, target.ri);
        return true;
    }

    const fullscreenActions = {
        isBackdrop,
        closeRuleFullscreen: closeRuleFullscreenAction,
        closeRuleFullscreenFromTitle: closeRuleFullscreenFromTitleAction,
        closeRuleFullscreenToRule: closeRuleFullscreenToRuleAction,
        closeRuleFullscreenToRuleFromTitle: closeRuleFullscreenToRuleFromTitleAction,
        enterDiffFullscreen: enterDiffFullscreenAction,
        enterRuleFullscreen: enterRuleFullscreenAction,
        setFullscreenRule: setFullscreenRuleAction,
        toggleRuleFullscreen: toggleRuleFullscreenAction
    };

    const navigationActions = { navigateRuleDirection: navigateRuleDirectionAction };

    return {
        fullscreen: fullscreenActions,
        navigation: navigationActions
    };
}

/** @typedef {ReturnType<typeof createTraceFullscreenNavigationActions>} TraceFullscreenNavigationActions */

export { createTraceFullscreenNavigationActions };
