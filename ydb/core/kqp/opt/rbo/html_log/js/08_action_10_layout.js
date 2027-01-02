import { TraceStore } from './02_trace_store.js';
import { TraceState } from './03_trace_state.js';
import { TraceLayoutCommandPort } from './07_layout_command_port.js';
import { currentTraceStore, isFullscreenRule, ruleState } from './12_trace_access.js';
import { captureMountedRulePaneScroll } from './14_rule_session_panes.js';
import { closeFullscreen, isTitleControlClick } from './18_rule_ui_fullscreen.js';
import { thawSearchMatches } from './21_search_results.js';

/** @import { TraceActionContext } from './08_action_00_context.js' */
/** @import { GlobalCycleState } from './types/runtime' */

/** @param {TraceActionContext} context */
function createTraceLayoutActions(context) {
    const { stopEvent, uiState } = context;

    /** @param {number} si */
    function toggleStage(si) {
        TraceLayoutCommandPort.dispatch('local', {
            type: 'toggle-stage',
            stageId: TraceStore.stageId(currentTraceStore(), si)
        });
    }

    /**
     * @param {number} si
     * @param {Event} [ev]
     */
    function toggleStageRules(si, ev) {
        stopEvent(ev);
        TraceLayoutCommandPort.dispatch('local', {
            type: 'toggle-stage-rules',
            stageId: TraceStore.stageId(currentTraceStore(), si)
        });
    }

    /**
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {Event} [ev]
     */
    function toggleRule(si, gi, ri, ev) {
        stopEvent(ev);
        if (isTitleControlClick(ev)) return;
        if (isFullscreenRule(si, gi, ri)) {
            thawSearchMatches();
            closeFullscreen(ev ?? null);
            return;
        }
        const wasOpen = ruleState(si, gi, ri).open;
        if (wasOpen) {
            captureMountedRulePaneScroll(si, gi, ri);
        }
        TraceLayoutCommandPort.dispatch('local', {
            type: 'toggle-rule',
            ruleHandle: TraceStore.ruleHandle(currentTraceStore(), si, gi, ri)
        });
    }

    /**
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {Event | undefined} ev
     */
    function onCollapsedRuleClick(si, gi, ri, ev) {
        stopEvent(ev);
        if (!ruleState(si, gi, ri).open) toggleRule(si, gi, ri, ev);
    }

    /** @param {GlobalCycleState} [level] */
    function cycleGlobalStateAction(level) {
        const state = level ?? TraceState.nextGlobalCycleState(uiState());
        TraceLayoutCommandPort.dispatch('stable', { type: 'apply-global-cycle-state', state, exact: level !== undefined });
    }

    const layoutActions = {
        cycleGlobalState: cycleGlobalStateAction,
        onCollapsedRuleClick: onCollapsedRuleClick,
        toggleRule: toggleRule,
        toggleStage: toggleStage,
        toggleStageRules: toggleStageRules
    };

    return layoutActions;
}

export { createTraceLayoutActions };
