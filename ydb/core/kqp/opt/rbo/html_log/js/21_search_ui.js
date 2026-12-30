import { TracePayloads } from './01_trace_decode_repository.js';
import { TraceStore } from './02_trace_store.js';
import { TraceState } from './03_trace_state.js';
import { revealInlineRange } from './04_core_services.js';
import { TraceSearchMatches } from './04_search_matches.js';
import { stageVisible } from './12_trace_field_preferences.js';
import {
    currentTraceStore,
    effectiveRuleOpen,
    effectiveStageOpen,
    fullscreenCurrentRule,
    isFullscreenOpen,
    ruleKey
} from './12_trace_access.js';
import { getTraceLayoutModel, rebuildTraceLayoutModel } from './13_layout_model.js';
import { invalidateTraceLayout, openRulePath, openRulePathForSearchMatch } from './13_layout_updates.js';
import { ownedRuleRef, virtualRuntime } from './14_projection_state.js';
import { traceRestorableMaxScrollLeft } from './14_virtual_scroll_projection.js';
import { refreshVirtualRowsNow, renderTraceShell, setTraceScrollLeft } from './14_virtual_update.js';
import { requiredShellElement } from './16_html_shell.js';
import { planGraphViewForContainer, planTargetView, revealGraphNode } from './17_plan_runtime.js';
import { revealTextSearchOccurrence } from './17_text_view.js';
import { requestAsyncRulePayloadForRender } from './18_rule_payloads.js';
import { renderRuleTreeImmediatelyIfMounted, scheduleVisibleRuleRenderScan } from './18_rule_render_scheduler.js';
import { closeFullscreen } from './18_rule_ui_fullscreen.js';
import { syncFullscreenOverlay } from './19_fullscreen_overlay.js';
import {
    applyLayoutState,
    refreshLayoutTransitionDisplays,
    saveLayoutState
} from './20_display_navigation_controls.js';
import {
    activeSearchMatch,
    clearSearchStageVisibility,
    currentSearchQuery,
    searchRuntime
} from './21_runtime_search.js';
import { markSearchMatchActive, searchMarkForMatch } from './21_search_projection.js';
import { TraceSearchQuery } from './21_search_query.js';
import {
    cancelGlobalSearchSummaryJob,
    syncSearchIndex,
    cancelSearchRefresh,
    clearActiveSearchMatch,
    clearPendingSearchActivation,
    currentSearchInputIntent,
    currentSearchInputQuery,
    findSearchMatchIndex,
    replaceSearchMatches,
    restoreActiveSearchMatch,
    retrySearchActivationNextFrame,
    updateSearchLabelHighlights,
    updateSearchStatus
} from './21_search_results.js';
import {
    applyDiffSession,
    currentDiffSession,
    isActiveDiffRule,
    isDiffActive,
    isFullscreenDiff
} from './22_diff_state.js';

/** @import { TraceRuleLayoutInterval, TraceStageLayout } from './types/layout' */
/** @import { TraceTransitionSummary } from './types/runtime' */
/** @import { TraceGlobalSearchCursor, TracePendingSearchActivation, TraceRuleSearchMatch } from './types/search' */
/** @import { TraceSearchIntent, TraceSearchMatch, TraceSearchRestoreOptions } from './types/search' */
/** @import { TraceSessionSearchIntent } from './types/search' */
/** @import { TraceGlobalSearchRuleTarget, TraceGlobalSearchSummary, TraceViewportState } from './types/services' */

/* Search activation, async jobs, layout navigation, and session restoration. */

function cancelScheduledSearch() {
    cancelSearchRefresh();
    const search = searchRuntime();
    if (search.searchFrame === null) return;
    clearTimeout(search.searchFrame);
    search.searchFrame = null;
}

function clearGlobalSearchSummary() {
    const search = searchRuntime();
    search.globalSummary = null;
    search.suspendedSummary = null;
    search.globalCursor = null;
    search.globalError = '';
    if (clearSearchStageVisibility()) refreshSearchStageShells();
}

function refreshSearchStageShells() {
    invalidateTraceLayout();
    renderTraceShell();
    refreshVirtualRowsNow();
}

/**
 * @param {number} si
 * @returns {boolean}
 */
function revealEmptySearchStage(si) {
    if (stageVisible(si)) return false;
    searchRuntime().revealedEmptyStages.add(si);
    return true;
}

/** @param {Error} error */
function setGlobalSearchError(error) {
    searchRuntime().globalError = error.message;
}

/** @returns {HTMLElement} */
function traceElement() {
    return /** @type {HTMLElement} */ (requiredShellElement('trace-root'));
}

/** @param {TraceRuleSearchMatch} match */
function revealSearchTreeNode(match) {
    if (match.field !== 'label' && match.field !== 'text') return;
    revealGraphNode(match, 'center');
    const key = ruleKey(match.si, match.gi, match.ri);
    for (const renderKey of [key, 'fs-' + key, 'fs-' + key + '-a', 'fs-' + key + '-b']) {
        const container = document.getElementById('tree-' + renderKey);
        if (container === null || container.closest('[inert]')) continue;
        if (planGraphViewForContainer(container) !== null) continue;
        if (match.nodeId === undefined) revealTextSearchOccurrence(container, match.occurrence);
        else planTargetView(container)?.revealTarget({ type: 'node', nodeId: match.nodeId }, 'search');
    }
}

/** @param {TraceSearchMatch} match */
function scrollSearchMatchIntoView(match) {
    const traceEl = traceElement();
    const model = getTraceLayoutModel();
    /** @type {TraceStageLayout | TraceRuleLayoutInterval} */
    let interval;
    if (match.type === 'stage') {
        interval = model.stages[match.si];
    } else {
        const indexed = model.rules.get(ruleKey(match.si, match.gi, match.ri));
        if (indexed === undefined) {
            throw new Error('Opened search target is missing from the trace layout');
        }
        interval = indexed;
    }

    const viewport = traceEl.clientWidth;
    const visible = interval.left >= traceEl.scrollLeft &&
        interval.left + interval.width <= traceEl.scrollLeft + viewport;
    const target = visible ? traceEl.scrollLeft : interval.left + (interval.width - viewport) / 2;
    setTraceScrollLeft(
        traceEl,
        target,
        traceRestorableMaxScrollLeft(model, traceEl),
        'refresh'
    );
}

/** @param {TraceSearchMatch} match */
function prepareSearchMatch(match) {
    const fullscreen = fullscreenCurrentRule();
    if (fullscreen !== null) {
        const inDialog = match.type === 'rule' && (isFullscreenDiff()
            ? isActiveDiffRule(match.si, match.gi, match.ri)
            : fullscreen.si === match.si && fullscreen.gi === match.gi && fullscreen.ri === match.ri);
        if (inDialog) {
            revealSearchTreeNode(match);
            updateSearchLabelHighlights(currentSearchQuery());
            return;
        }
        closeFullscreen(null);
    }
    /** @type {TraceTransitionSummary | null} */
    let change = null;

    if (match.type === 'stage') {
        if (revealEmptySearchStage(match.si)) refreshSearchStageShells();
    } else {
        change = openRulePathForSearchMatch(
            match.si,
            match.gi,
            match.ri,
            match.field !== 'name'
        );
    }

    if (change && change.changed) {
        refreshLayoutTransitionDisplays(change, { deferDiffMoveArrows: true });
    }

    scrollSearchMatchIntoView(match);
    if (match.type !== 'rule') return;

    renderRuleTreeImmediatelyIfMounted(
        match.si,
        match.gi,
        match.ri,
        currentSearchInputQuery(),
        true
    );
    revealSearchTreeNode(match);
    updateSearchLabelHighlights(currentSearchInputQuery());
}

/**
 * @param {HTMLElement | null} mark
 * @returns {boolean}
 */
function activateSearchMark(mark) {
    if (mark === null) return false;
    markSearchMatchActive(mark);
    if (mark.closest('.plan-graph-wrap')) return true;
    const pane = /** @type {HTMLElement | null} */ (mark.closest('.rule-tree-wrap'));
    if (!pane) {
        mark.scrollIntoView({ block: 'nearest', inline: 'nearest' });
        return true;
    }
    const box = mark.getBoundingClientRect();
    revealInlineRange(pane, box.left, box.width);
    // Virtual trees already positioned the row. Source text scrolls here.
    if (pane.classList.contains('rule-text-wrap')) {
        const top = pane.getBoundingClientRect().top + pane.clientTop;
        const bottom = top + pane.clientHeight;
        const inset = Math.min(96, Math.max(0, pane.clientHeight - box.height) / 4);
        if (box.top < top) pane.scrollTop += box.top - top - inset;
        else if (box.bottom > bottom) pane.scrollTop += box.bottom - bottom + inset;
    }
    return true;
}

/**
 * @param {TracePendingSearchActivation} pending
 * @returns {boolean}
 */
function attemptSearchActivation(pending) {
    if (searchRuntime().pendingSearchActivation !== pending) return false;
    const match = searchRuntime().searchMatches.at(pending.index);
    if (match === null) return false;

    prepareSearchMatch(match);
    const mark = searchMarkForMatch(match);
    if (activateSearchMark(mark)) {
        searchRuntime().pendingSearchActivation = null;
        updateSearchStatus(searchRuntime().searchMatches.length);
        return true;
    }

    if (pending.waitedForMount) {
        searchRuntime().pendingSearchActivation = null;
        updateSearchStatus(searchRuntime().searchMatches.length);
        return false;
    }

    pending.waitedForMount = true;
    retrySearchActivationNextFrame(function() {
        attemptSearchActivation(pending);
    });
    return false;
}

/**
 * @param {number} index
 * @returns {boolean}
 */
function setActiveSearchMatch(index) {
    const search = searchRuntime();
    if (index < 0 || index >= search.searchMatches.length) {
        clearActiveSearchMatch();
        updateSearchStatus(search.searchMatches.length);
        return false;
    }

    clearPendingSearchActivation();
    search.pendingRestoredMatch = null;
    search.currentSearchMatchIndex = index;
    /** @type {TracePendingSearchActivation} */
    const pending = {
        index: index,
        waitedForMount: false
    };
    search.pendingSearchActivation = pending;
    attemptSearchActivation(pending);
    return true;
}

/**
 * @param {string} message
 * @returns {false}
 */
function failGlobalSearchNavigation(message) {
    searchRuntime().globalCursor = null;
    setGlobalSearchError(new Error(message));
    updateSearchStatus(searchRuntime().searchMatches.length);
    return false;
}

/**
 * @param {TraceGlobalSearchCursor} cursor
 * @param {unknown} error
 */
function handleGlobalRulePayloadFailure(cursor, error) {
    if (searchRuntime().globalCursor !== cursor) return;
    const message = error instanceof Error ? error.message : String(error);
    failGlobalSearchNavigation('Global search payload failed: ' + message);
}

/**
 * @param {TraceSearchIntent} intent
 * @param {TraceGlobalSearchRuleTarget} target
 * @param {TraceGlobalSearchCursor} cursor
 * @returns {boolean}
 */
function resolveGlobalRuleMatchesAfterPayload(intent, target, cursor) {
    const store = currentTraceStore();
    const rule = TraceStore.rule(store, target.si, target.gi, target.ri);
    const promise = requestAsyncRulePayloadForRender(store, target, rule.payload);
    if (!promise) {
        const load = TracePayloads.load(store.payloads, rule.payload);
        if (load.state === 'failed') {
            failGlobalSearchNavigation(
                'Global search payload failed: ' + load.error.message
            );
            return true;
        }
        return false;
    }

    searchRuntime().globalCursor = cursor;
    prepareSearchMatch(TraceSearchQuery.globalMatchAt(target, cursor.occurrence));
    promise.then(function() {
        if (searchRuntime().globalCursor !== cursor) return;
        const matches = TraceSearchQuery.exactGlobalRuleMatches(intent, target);
        if (matches.length !== target.count) {
            failGlobalSearchNavigation('Global search result changed during payload loading');
            return;
        }
        replaceSearchMatches(matches, false, { deferStatus: true });
        setActiveSearchMatch(cursor.occurrence);
    }, /** @param {unknown} error */ function(error) {
        handleGlobalRulePayloadFailure(cursor, error);
    });
    return true;
}

/**
 * @param {number} direction
 * @param {TraceGlobalSearchSummary} summary
 * @returns {boolean}
 */
function navigateGlobalSearchSummaryMatch(direction, summary) {
    const targets = summary.targets;
    if (!targets.length) return false;

    const search = searchRuntime();
    const intent = currentSearchInputIntent();
    /** @type {-1 | 1} */
    const step = direction < 0 ? -1 : 1;
    const cursor = TraceSearchQuery.nextGlobalCursor(targets, search.globalCursor, step);
    const target = targets[cursor.targetIndex];

    if (target.type !== 'rule') {
        search.globalCursor = cursor;
        replaceSearchMatches(
            [TraceSearchQuery.globalMatchAt(target, cursor.occurrence)],
            false,
            { deferStatus: true }
        );
        return setActiveSearchMatch(0);
    }

    const matches = TraceSearchQuery.exactGlobalRuleMatches(intent, target);
    if (matches.length === 0 && target.field !== 'name' &&
            resolveGlobalRuleMatchesAfterPayload(intent, target, cursor)) {
        return true;
    }
    if (matches.length !== target.count) {
        return failGlobalSearchNavigation('Global search result no longer matches its summary');
    }

    search.globalCursor = cursor;
    replaceSearchMatches(matches, false, { deferStatus: true });
    return setActiveSearchMatch(cursor.occurrence);
}

/**
 * @param {HTMLElement} traceEl
 * @returns {number}
 */
function maxTraceScrollLeft(traceEl) {
    return traceRestorableMaxScrollLeft(rebuildTraceLayoutModel(), traceEl);
}

/** @returns {TraceViewportState} */
function saveSearchViewportState() {
    const traceEl = traceElement();
    return {
        traceLeft: traceEl.scrollLeft,
        traceTop: traceEl.scrollTop,
        windowX: window.pageXOffset,
        windowY: window.pageYOffset
    };
}

/**
 * @param {TraceViewportState} state
 * @param {TraceSearchRestoreOptions} [options]
 */
function restoreSearchViewportState(
    state,
    options = {}
) {
    const traceEl = traceElement();
    traceEl.scrollTop = state.traceTop;
    setTraceScrollLeft(
        traceEl,
        state.traceLeft,
        maxTraceScrollLeft(traceEl),
        'refresh'
    );
    if (!options.deferVisibleRuleScan) scheduleVisibleRuleRenderScan();
    window.scrollTo(state.windowX, state.windowY);
}

/**
 * @param {string} query
 * @param {'search'} [refresh]
 */
function rerenderAllTrees(query, refresh) {
    for (const key of virtualRuntime().mountedRuleKeys) {
        const ref = ownedRuleRef(key);
        renderRuleTreeImmediatelyIfMounted(
            ref.si,
            ref.gi,
            ref.ri,
            query,
            true
        );
    }
    if (isFullscreenOpen()) syncFullscreenOverlay(query, refresh);
}

function saveSearchRestorePoint() {
    return { layout: saveLayoutState(), viewport: saveSearchViewportState(), insideDiff: isDiffActive() };
}

/** @returns {boolean} */
function exitSearch() {
    const search = searchRuntime();
    cancelScheduledSearch();
    cancelGlobalSearchSummaryJob();
    clearGlobalSearchSummary();
    clearActiveSearchMatch();

    // If the user opened a comparison during this search, it is still in
    // charge of the layout. Give it the original view to restore on close.
    const diff = currentDiffSession();
    if (search.restorePoint && !search.restorePoint.insideDiff && diff.kind === 'active') {
        applyDiffSession({ ...diff, savedState: search.restorePoint.layout, savedViewport: search.restorePoint.viewport });
        search.restorePoint = null;
    }
    const restoreState = search.restorePoint?.layout;
    const restoreViewport = search.restorePoint?.viewport;
    search.restorePoint = null;
    search.query = '';
    search.searchDirty = false;
    search.searchMatches = new TraceSearchMatches();
    search.currentSearchMatchIndex = -1;
    search.pendingSearchActivation = null;
    search.pendingRestoredMatch = null;
    search.listFrozen = false;

    search.active = false;
    // A comparison can move to other stages while searching. Keep the
    // visible sides open without expanding a deliberately folded stage.
    const pair = restoreState && isDiffActive() ? currentDiffSession() : null;
    const keepOpen = pair ? [pair.a, pair.b].filter(ref => ref &&
        effectiveStageOpen(ref.si) &&
        effectiveRuleOpen(ref.si, ref.gi, ref.ri)) : [];
    invalidateTraceLayout();
    let change = restoreState ? applyLayoutState(restoreState) : null;
    for (const ref of [fullscreenCurrentRule(), ...keepOpen]) {
        if (ref) change = TraceState.mergeTransitionSummary(change, openRulePath(ref.si, ref.gi, ref.ri));
    }
    if (change && change.changed) refreshLayoutTransitionDisplays(change);
    else refreshVirtualRowsNow();
    if (restoreViewport) restoreSearchViewportState(restoreViewport);

    updateSearchLabelHighlights('');
    // Restoring a saved layout can also change the detail panels.
    rerenderAllTrees('', change?.changed ? undefined : 'search');
    updateSearchStatus(0);
    return true;
}

/** @returns {TraceSessionSearchIntent | null} */
function captureTraceSessionSearchIntent() {
    const query = currentSearchInputQuery();
    if (query.length === 0) return null;
    const search = searchRuntime();
    const committed = search.query === query;
    return {
        query,
        revealedEmptyStages: committed ? Array.from(search.revealedEmptyStages) : [],
        activeMatch: committed ? activeSearchMatch() ?? search.pendingRestoredMatch : null,
        restorePoint: search.restorePoint,
        globalSummary: committed ? search.globalSummary?.summary ?? null : null,
        globalCursor: committed ? search.globalCursor : null
    };
}

/** @param {TraceSessionSearchIntent | null} intent */
function restoreTraceSessionSearch(intent) {
    const box = /** @type {HTMLInputElement} */ (requiredShellElement('search-box'));
    if (intent === null) {
        box.value = '';
        updateSearchLabelHighlights('');
        updateSearchStatus(0);
        return;
    }

    box.value = intent.query;
    const search = searchRuntime();
    search.active = true;
    search.query = intent.query;
    search.searchDirty = false;
    search.restorePoint = intent.restorePoint ?? saveSearchRestorePoint();
    search.globalSummary = intent.globalSummary === null ? null : {
        query: intent.query, summary: intent.globalSummary
    };
    search.globalCursor = intent.globalCursor;

    replaceSearchMatches(
        intent.globalSummary !== null
            ? (intent.activeMatch === null ? [] : [intent.activeMatch])
            : TraceSearchQuery.collectVisible(intent.query),
        false,
        { deferStatus: true }
    );
    updateSearchLabelHighlights(intent.query);
    rerenderAllTrees(intent.query);

    const index = intent.activeMatch !== null
        ? findSearchMatchIndex(intent.activeMatch)
        : -1;
    if (index < 0 && intent.activeMatch?.type === 'rule' && intent.activeMatch.field !== 'name') {
        search.pendingRestoredMatch = intent.activeMatch;
    }
    restoreActiveSearchMatch(index);
    syncSearchIndex(intent.query);
}

export {
    cancelScheduledSearch,
    captureTraceSessionSearchIntent,
    clearGlobalSearchSummary,
    exitSearch,
    navigateGlobalSearchSummaryMatch,
    rerenderAllTrees,
    restoreSearchViewportState,
    restoreTraceSessionSearch,
    saveSearchRestorePoint,
    saveSearchViewportState,
    setActiveSearchMatch,
    setGlobalSearchError
};
