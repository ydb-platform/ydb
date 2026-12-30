import { runtimeToken, runtimeTokenCurrent } from './12_runtime_jobs.js';
import { requiredShellElement } from './16_html_shell.js';
import { searchRuntime } from './21_runtime_search.js';
import { TraceSearchQuery } from './21_search_query.js';
import {
    activeGlobalSearchSummaryJob,
    syncSearchIndex,
    cancelGlobalSearchSummaryJob,
    currentGlobalSearchSummaryForStatus,
    currentSearchInputQuery,
    replaceSearchMatches,
    searchNavigationIndex,
    updateSearchLabelHighlights,
    updateSearchSelectionForVisibleMatches,
    updateSearchStatus
} from './21_search_results.js';
import {
    cancelScheduledSearch,
    clearGlobalSearchSummary,
    exitSearch,
    navigateGlobalSearchSummaryMatch,
    rerenderAllTrees,
    setActiveSearchMatch
} from './21_search_ui.js';

/** @import { TraceActionContext } from './08_action_00_context.js' */
/** @import { TraceTopBarActionOwner } from './08_action_50_top_bar.js' */
/** @import { TraceActionEvent } from './types/actions' */

const SEARCH_INPUT_DEBOUNCE_MS = 120;

/**
 * @param {TraceActionContext} context
 * @param {TraceTopBarActionOwner} topBarOwner
 */
function createTraceSearchActions(context, topBarOwner) {
    const { consumeEvent } = context;
    const closeSettingsPopoverAction = topBarOwner.closeSettingsPopover;

    /** @param {InputEvent | CompositionEvent} ev */
    function scheduleSearchAction(ev) {
        const composing = 'isComposing' in ev && ev.isComposing;
        if (!composing && !currentSearchInputQuery()) {
            exitSearch();
            return;
        }
        const search = searchRuntime();
        search.searchDirty = true;
        search.pendingRestoredMatch = null;
        cancelGlobalSearchSummaryJob();
        clearGlobalSearchSummary();
        cancelScheduledSearch();
        if (composing) return;

        const token = runtimeToken();
        search.searchFrame = setTimeout(function() {
            search.searchFrame = null;
            if (!runtimeTokenCurrent(token)) return;
            doSearchAction();
        }, SEARCH_INPUT_DEBOUNCE_MS);
        updateSearchStatus(search.searchMatches.length);
    }

    /** @param {CompositionEvent} ev */
    function handleSearchCompositionAction(ev) {
        cancelScheduledSearch();
        // Firefox can send a final input after compositionend. Use the same
        // debounce so both event sequences start exactly one index job.
        if (ev.type === 'compositionend') scheduleSearchAction(ev);
    }

    /** @param {boolean} force */
    function runSearchNowAction(force) {
        const search = searchRuntime();
        if (!force && !search.searchDirty && search.searchFrame === null) return;
        cancelScheduledSearch();
        doSearchAction();
    }

    /**
     * @param {-1 | 1} direction
     * @param {Event | undefined} ev
     */
    function handleSearchNavButtonClickAction(direction, ev) {
        consumeEvent(ev);
        navigateSearchMatchAction(direction, ev);
    }

    /**
     * @param {number} direction
     * @param {Event} [ev]
     * @returns {boolean}
     */
    function navigateSearchMatchAction(
        direction,
        ev,
        forceRefresh = false
    ) {
        consumeEvent(ev);
        // A frozen list is only recounted when the query or the layout changes.
        const search = searchRuntime();
        runSearchNowAction(forceRefresh && !search.listFrozen && !search.globalJob && !search.globalSummary);

        syncSearchIndex(currentSearchInputQuery());
        const pending = activeGlobalSearchSummaryJob();
        if (pending) {
            // Enter during typing should select the first hit once indexing
            // finishes. Superseded jobs, scope changes and clear cancel it.
            pending.promise.then(function(summary) {
                if (summary && summary === currentGlobalSearchSummaryForStatus()) {
                    navigateGlobalSearchSummaryMatch(direction, summary);
                }
            }, () => { /* The index owns failure reporting. */ });
            return true;
        }
        const summary = currentGlobalSearchSummaryForStatus();
        if (summary) {
            return navigateGlobalSearchSummaryMatch(direction, summary);
        }

        const count = searchRuntime().searchMatches.length;
        if (!count) return false;
        searchRuntime().listFrozen = true;
        return setActiveSearchMatch(searchNavigationIndex(direction, count));
    }

    /** @param {Event} [ev] */
    function clearSearchInputAction(ev) {
        consumeEvent(ev);
        closeSettingsPopoverAction();
        const box = /** @type {HTMLInputElement} */ (requiredShellElement('search-box'));
        box.value = '';
        box.focus({ preventScroll: true });
        exitSearch();
    }

    /** @param {KeyboardEvent} ev */
    function dismissSearchAction(ev) {
        const box = /** @type {HTMLInputElement} */ (requiredShellElement('search-box'));
        const dialog = /** @type {HTMLElement | null} */ (box.closest('[role="dialog"]'));
        const target = context.eventTargetElement(ev);
        const fromSearch = target?.closest('.search-wrap');
        // Fullscreen inherits the timeline query. Outside the search controls
        // Escape closes the dialog and leaves that query intact.
        if (dialog && (!fromSearch || !box.value)) return false;
        if (!fromSearch && target?.closest('input, textarea, select, [contenteditable], [role="textbox"]')) return false;
        const mobile = !dialog && controlsElement().classList.contains('search-expanded');
        if (!box.value && !mobile && !fromSearch) return false;

        consumeEvent(ev);
        if (box.value) {
            box.value = '';
            exitSearch();
        }
        if (mobile) closeMobileSearchAction(null);
        else if (dialog) dialog.focus({ preventScroll: true });
        else if (fromSearch) box.blur();
        return true;
    }

    /** @param {KeyboardEvent} ev */
    function handleSearchBoxKeydownAction(ev) {
        if (!ev.isComposing && ev.key === 'Enter') {
            navigateSearchMatchAction(ev.shiftKey ? -1 : 1, ev, !ev.repeat);
        }
    }

    /** @returns {HTMLElement} */
    function controlsElement() {
        const controls = /** @type {HTMLElement | null} */ (document.querySelector('.controls'));
        if (controls === null) throw new Error('Generated top-bar controls are missing');
        return controls;
    }

    /** @param {Event | undefined} ev */
    function openMobileSearchAction(ev) {
        consumeEvent(ev);
        const controls = controlsElement();
        controls.classList.add('search-expanded');
        /** @type {HTMLInputElement} */ (requiredShellElement('search-box')).focus();
    }

    /** @param {TraceActionEvent} ev */
    function closeMobileSearchAction(ev) {
        if (ev) consumeEvent(ev);
        const controls = controlsElement();
        if (!controls.classList.contains('search-expanded')) return;
        controls.classList.remove('search-expanded');
        /** @type {HTMLButtonElement} */ (requiredShellElement('search-icon-button')).focus({ preventScroll: true });
    }

    /** @returns {boolean | void} */
    function doSearchAction() {
        const search = searchRuntime();
        const query = currentSearchInputQuery();

        search.searchDirty = false;
        if (!query) return exitSearch();

        const sameQuery = search.query === query;
        if (!sameQuery) {
            cancelGlobalSearchSummaryJob();
            clearGlobalSearchSummary();
            replaceSearchMatches([], false, { deferStatus: true });
            search.listFrozen = false;
        }

        search.query = query;

        syncSearchIndex(query);
        if (!search.globalJob && search.globalSummary === null && !search.listFrozen) {
            replaceSearchMatches(TraceSearchQuery.collectVisible(query), sameQuery, {
                deferStatus: true
            });
        }
        updateSearchLabelHighlights(query);
        rerenderAllTrees(query, 'search');
        updateSearchSelectionForVisibleMatches({ deferStatus: true });
        updateSearchStatus(search.searchMatches.length);
        return true;
    }

    const searchActions = {
        clearSearchInput: clearSearchInputAction,
        closeMobileSearch: closeMobileSearchAction,
        dismissSearch: dismissSearchAction,
        doSearch: doSearchAction,
        handleSearchBoxKeydown: handleSearchBoxKeydownAction,
        handleSearchComposition: handleSearchCompositionAction,
        handleSearchNavButtonClick: handleSearchNavButtonClickAction,
        navigateSearchMatch: navigateSearchMatchAction,
        openMobileSearch: openMobileSearchAction,
        runSearchNow: runSearchNowAction,
        scheduleSearch: scheduleSearchAction
    };

    return searchActions;
}

export { createTraceSearchActions };
