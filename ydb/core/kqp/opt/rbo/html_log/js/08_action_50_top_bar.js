import { setEmptyStagesVisible, showEmptyStages } from './12_trace_field_preferences.js';
import { invalidateTraceLayout } from './13_layout_updates.js';
import { refreshVirtualRowsNow, renderTraceShell } from './14_virtual_update.js';
import { withLayoutViewportStability } from './15_trace_viewport_anchor.js';
import { requiredShellElement } from './16_html_shell.js';
import {
    closeSettingsFieldMenu,
    closeSettingsPopover,
    closeTracePickerMenu,
    focusFirstIn,
    openTracePickerMenu
} from './16_top_bar_popovers.js';
import { scheduleVisibleRuleRenderScan } from './18_rule_render_scheduler.js';
import { updateBulkDetailControls, updateEmptyStageControls } from './18_rule_ui_controls.js';
import { updateCycleButtonLabel } from './20_display_navigation_controls.js';
import { clearSearchStageVisibility } from './21_runtime_search.js';
import { refreshSearchStateForCurrentLayout, thawSearchMatches } from './21_search_results.js';
import { scheduleDiffMoveArrows } from './22_diff_view_arrows.js';

/** @import { TraceActionContext } from './08_action_00_context.js' */

/** @param {TraceActionContext} context */
function createTraceTopBarActionOwner(context) {
    const { consumeEvent, eventTargetElement } = context;

    /**
     * @param {boolean} visible
     * @param {Event | undefined} ev
     */
    function setEmptyStagesVisibleAction(visible, ev) {
        consumeEvent(ev);

        const clearedSearchStages = !visible && clearSearchStageVisibility();
        if (showEmptyStages() === visible && !clearedSearchStages) {
            updateEmptyStageControls();
            return;
        }

        thawSearchMatches();
        withLayoutViewportStability(function() {
            setEmptyStagesVisible(visible);
            invalidateTraceLayout();
            renderTraceShell();
            refreshVirtualRowsNow();
            scheduleVisibleRuleRenderScan();
        });
        refreshSearchStateForCurrentLayout();
        updateBulkDetailControls();
        updateCycleButtonLabel();
        scheduleDiffMoveArrows();
    }

    /** @param {Event | undefined} ev */
    function togglePinnedFieldsMenuAction(ev) {
        consumeEvent(ev);

        const menu = /** @type {HTMLElement} */ (requiredShellElement('pinned-fields-menu'));
        const btn = /** @type {HTMLButtonElement} */ (requiredShellElement('pinned-fields-button'));

        const open = menu.hidden === true;
        if (open) closeTracePickerMenu();
        menu.hidden = !open;
        btn.classList.toggle('active', open);
        btn.setAttribute('aria-expanded', open ? 'true' : 'false');
        if (open) focusFirstIn(menu);
    }

    /** @param {Event | undefined} ev */
    function toggleSettingsPopoverAction(ev) {
        consumeEvent(ev);

        const popover = /** @type {HTMLElement} */ (requiredShellElement('settings-popover'));
        const btn = /** @type {HTMLButtonElement} */ (requiredShellElement('settings-button'));
        if (!popover.hidden) {
            closeSettingsPopover();
            return;
        }
        closeSettingsFieldMenu();
        closeTracePickerMenu();
        popover.hidden = false;
        updateBulkDetailControls();
        btn.classList.add('active');
        btn.setAttribute('aria-expanded', 'true');
        focusFirstIn(popover);
    }

    /** @param {Event} [ev] */
    function closeTopBarPopoversAction(ev) {
        const target = eventTargetElement(ev);
        return !target?.closest('.settings-wrap, .trace-picker-wrap') && closeSettingsPopover();
    }

    /** @param {Event | undefined} ev */
    function toggleTracePickerMenuAction(ev) {
        consumeEvent(ev);
        const open = requiredShellElement('trace-picker-menu').hidden;
        closeSettingsPopover();
        if (open) openTracePickerMenu();
    }

    const topBarActions = {
        closeSettingsPopover: closeSettingsPopover,
        closeTopBarPopovers: closeTopBarPopoversAction,
        setEmptyStagesVisible: setEmptyStagesVisibleAction,
        togglePinnedFieldsMenu: togglePinnedFieldsMenuAction,
        toggleSettingsPopover: toggleSettingsPopoverAction
    };

    return Object.freeze({
        actions: topBarActions,
        closeSettingsPopover: closeSettingsPopover,
        closeTracePickerMenu: closeTracePickerMenu,
        toggleTracePickerMenu: toggleTracePickerMenuAction
    });
}

/** @typedef {ReturnType<typeof createTraceTopBarActionOwner>} TraceTopBarActionOwner */

export { createTraceTopBarActionOwner };
