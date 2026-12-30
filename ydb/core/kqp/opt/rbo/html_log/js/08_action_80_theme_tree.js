import { withRuleLocalViewportStability } from './15_trace_viewport_anchor.js';
import {
    toggleTreeFieldRowsWithMaterializer,
    toggleTreeNodeWithMaterializer,
    treeMaterializedActionContext,
    treeReferenceAction
} from './17_tree_view.js';
import { updateRuleFeatureButtons } from './18_rule_ui_controls.js';
import {
    applyTheme,
    currentAppliedTheme,
    isThemeDark,
    themeFamilyForTheme,
    themeFollowsSystem,
    themeForSelection
} from './20_display_navigation_controls.js';
import { scheduleDiffMoveArrows } from './22_diff_view_arrows.js';

/** @import { TraceActionContext } from './08_action_00_context.js' */
/** @import { ThemeSelection } from './types/runtime' */

/** @param {TraceActionContext} context */
function createTraceThemeTreeActions(context) {
    const { consumeEvent, stopEvent } = context;

    /**
     * @param {ThemeSelection} theme
     * @param {Event | undefined} ev
     */
    function setThemeAction(theme, ev) {
        consumeEvent(ev);
        applyTheme(
            themeFollowsSystem()
                ? themeFamilyForTheme(theme).id
                : themeForSelection(theme, isThemeDark(currentAppliedTheme())),
            true
        );
    }

    /**
     * @param {boolean} dark
     * @param {Event | undefined} ev
     */
    function setThemeDarkModeAction(dark, ev) {
        consumeEvent(ev);
        const family = themeFamilyForTheme(currentAppliedTheme());
        applyTheme(dark ? family.dark : family.light, true);
    }

    /**
     * @param {Element} actionElement
     * @param {Event | undefined} ev
     */
    function treeToggleAction(actionElement, ev) {
        stopEvent(ev);
        withRuleLocalViewportStability(function() {
            toggleTreeNodeWithMaterializer(treeMaterializedActionContext(actionElement));
            scheduleDiffMoveArrows();
        });
    }

    /**
     * @param {Element} actionElement
     * @param {Event | undefined} ev
     */
    function treeMetaToggleAction(actionElement, ev) {
        stopEvent(ev);
        withRuleLocalViewportStability(function() {
            const context = treeMaterializedActionContext(actionElement);
            toggleTreeFieldRowsWithMaterializer(context);
            updateRuleFeatureButtons(context.ref.si, context.ref.gi, context.ref.ri);
        });
    }

    const themeActions = {
        setTheme: setThemeAction,
        setThemeDarkMode: setThemeDarkModeAction
    };

    const treeActions = {
        toggle: treeToggleAction,
        toggleMeta: treeMetaToggleAction,
        reference: /** @param {Element} element @param {'menu' | 'goto' | 'back'} action @param {Event | undefined} ev */ function(element, action, ev) {
            stopEvent(ev);
            withRuleLocalViewportStability(function() {
                treeReferenceAction(element, action);
                scheduleDiffMoveArrows();
            });
        }
    };

    return {
        theme: themeActions,
        tree: treeActions
    };
}

export { createTraceThemeTreeActions };
