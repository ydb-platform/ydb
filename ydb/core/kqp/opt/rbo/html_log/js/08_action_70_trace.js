import { TraceDocuments, traceDataTraces } from './01_trace_document.js';
import { activeTraceLoaded } from './12_runtime.js';
import {
    activeTraceSelection,
    loadTraceData,
    normalizeTraceSelection,
    saveActiveTraceSelectionToSession
} from './12_trace_selection.js';
import { resetAllViewerPreferences } from './12_trace_field_preferences.js';
import { ViewSessionStore } from './12_view_sessions.js';
import { requiredShellElement, syncTracePicker } from './16_html_shell.js';
import { cancelSettingsReset, showTracePickerOrder } from './16_top_bar_popovers.js';
import {
    openInitialTraceRule,
    renderLoadedTrace,
    resetTraceSwitchRuntime,
    restoreTraceSessionAfterRender,
    restoreTraceSessionBeforeRender,
    saveActiveTraceSession,
    traceSessionForActiveTrace
} from './27_runtime_reset.js';
import { TraceReload } from './27_trace_reload.js';

/** @import { TraceActionContext } from './08_action_00_context.js' */
/** @import { TraceTopBarActionOwner } from './08_action_50_top_bar.js' */
/** @import { ColumnNameMode } from './types/model' */

/**
 * @param {TraceActionContext} context
 * @param {TraceTopBarActionOwner} topBarOwner
 */
function createTraceSelectionActions(context, topBarOwner) {
    const { consumeEvent } = context;
    const closeTracePickerMenuAction = topBarOwner.closeTracePickerMenu;
    const toggleTracePickerMenuAction = topBarOwner.toggleTracePickerMenu;

    /**
     * @param {readonly number[]} left
     * @param {readonly number[]} right
     * @returns {boolean}
     */
    function sameTraceSelection(left, right) {
        if (left.length !== right.length) return false;
        for (let i = 0; i < left.length; i++) {
            if (left[i] !== right[i]) return false;
        }
        return true;
    }

    /**
     * @param {readonly number[]} selection
     * @returns {true | void}
     */
    function setActiveTraceSelectionAction(selection) {
        if (TraceDocuments.archiveSelection()) {
            TraceReload.selectArchive(selection);
            const hash = '#query-' + selection.map(i => i + 1).join(',');
            if (window.location.hash !== hash) window.location.hash = hash;
            return true;
        }
        const traces = traceDataTraces();
        if (!traces.length) return;
        selection = normalizeTraceSelection(selection, traces);
        saveActiveTraceSelectionToSession(selection);
        if (sameTraceSelection(selection, activeTraceSelection()) && activeTraceLoaded()) {
            syncTracePicker();
            return;
        }

        saveActiveTraceSession();
        resetTraceSwitchRuntime('selection');
        loadTraceData(selection);
        const session = traceSessionForActiveTrace();
        restoreTraceSessionBeforeRender(session);
        renderLoadedTrace(session === null ? 'reset-scroll' : 'restore-session');
        restoreTraceSessionAfterRender(session);
        return true;
    }

    /**
     * @param {number} index
     * @returns {true | void}
     */
    function setActiveTraceAction(index) {
        return setActiveTraceSelectionAction([index]);
    }

    /**
     * @param {number} index
     * @param {Event | undefined} ev
     * @returns {true | void}
     */
    function setActiveTraceOnlyAction(index, ev) {
        if (ev && 'shiftKey' in ev && ev.shiftKey) return toggleTraceSelectionAction(index, ev);
        consumeEvent(ev);
        closeTracePickerMenuAction();
        return setActiveTraceSelectionAction([index]);
    }

    /**
     * @param {number} index
     * @param {Event | undefined} ev
     * @returns {true | void}
     */
    function toggleTraceSelectionAction(index, ev) {
        consumeEvent(ev);
        const archive = TraceDocuments.archiveSelection();
        const selection = archive ? [...archive.indexes] : activeTraceSelection();
        const at = selection.indexOf(index);
        showTracePickerOrder(index);
        if (at < 0) {
            selection.push(index);
        } else if (selection.length > 1) {
            selection.splice(at, 1);
        } else {
            return;
        }
        return setActiveTraceSelectionAction(selection);
    }

    /* Settings > Reset view: forget where every plan was looked at (graph
     * cameras, tree expansion and scroll, info tabs, Tree/Graph choices) while
     * keeping the layout, search, comparison and preferences. */
    /** @param {Event | undefined} ev */
    function resetViewAction(ev) {
        consumeEvent(ev);
        if (!activeTraceLoaded()) return;
        saveActiveTraceSession();
        const session = traceSessionForActiveTrace();
        resetTraceSwitchRuntime();
        ViewSessionStore.resetPositions();
        restoreTraceSessionBeforeRender(session);
        renderLoadedTrace('restore-session');
        restoreTraceSessionAfterRender(session);
    }

    /* Settings > Reset all also restores the default layout, field choices and
     * widths, and closes search and comparison; the theme is kept. It asks for
     * a second click because stored field choices are lost. */
    /** @param {Event | undefined} ev */
    function resetAllAction(ev) {
        consumeEvent(ev);
        const button = /** @type {HTMLButtonElement} */ (requiredShellElement('reset-all-button'));
        if (Date.now() > Number(button.dataset.confirmUntil ?? 0)) {
            button.dataset.confirmUntil = String(Date.now() + 3000);
            button.textContent = 'Confirm reset';
            window.setTimeout(function() {
                if (Date.now() >= Number(button.dataset.confirmUntil)) cancelSettingsReset();
            }, 3100);
            return;
        }
        cancelSettingsReset();
        if (!activeTraceLoaded()) return;
        TraceReload.setColumnNames('ids');
        resetTraceSwitchRuntime();
        ViewSessionStore.resetDocument();
        resetAllViewerPreferences();
        /** @type {HTMLInputElement} */ (requiredShellElement('search-box')).value = '';
        loadTraceData(activeTraceSelection());
        const session = openInitialTraceRule();
        restoreTraceSessionBeforeRender(session);
        renderLoadedTrace('reset-scroll');
        restoreTraceSessionAfterRender(session);
    }

    /** @param {ColumnNameMode} mode */
    function setColumnNames(mode) {
        const settings = requiredShellElement('settings-popover');
        const wasOpen = !settings.hidden;
        TraceReload.setColumnNames(mode);
        if (wasOpen && settings.hidden) {
            topBarOwner.actions.toggleSettingsPopover(undefined);
            requiredShellElement('column-names').focus({ preventScroll: true });
        }
    }

    const traceActions = {
        setColumnNames,
        resetAll: resetAllAction,
        resetView: resetViewAction,
        setActiveTrace: setActiveTraceAction,
        setActiveTraceOnly: setActiveTraceOnlyAction,
        setActiveTraceSelection: setActiveTraceSelectionAction,
        toggleTracePickerMenu: toggleTracePickerMenuAction,
        toggleTraceSelection: toggleTraceSelectionAction
    };

    return traceActions;
}

export { createTraceSelectionActions };
