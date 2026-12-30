import { planViewMode } from './17_plan_view_state.js';
import { TraceSearchWorker } from './05_trace_search_worker.js';
import { TraceSearchMatches } from './04_search_matches.js';
import { createFrameSlot } from './12_runtime_jobs.js';
import { currentTraceStore, isFullscreenOpen } from './12_trace_access.js';
import { requiredShellElement } from './16_html_shell.js';
import { TraceSearchMarkup } from './16_search_markup.js';
import { activeSearchMatch, currentSearchQuery, searchRuntime } from './21_runtime_search.js';
import { markSearchMatchActive, searchMarkForMatch } from './21_search_projection.js';
import { TraceSearchQuery } from './21_search_query.js';
import { isFullscreenDiff } from './22_diff_state.js';

/** @import { SearchTargetContext } from './types/layout' */
/** @import { StructuralSearchField, StructuralSearchKind, TraceSearchIntent } from './types/search' */
/** @import { TraceSearchMatch, TraceSearchReplaceOptions, TraceSearchSummaryJob } from './types/search' */
/** @import { TraceGlobalSearchSummary } from './types/services' */

/* Search result reconciliation and projection; never activates or scrolls a result. */

/** @type {WeakMap<HTMLElement, string>} */
const searchLabelHighlightHtmlByElement = new WeakMap();

/**
 * @param {StructuralSearchKind} kind
 * @returns {StructuralSearchField}
 */
function structuralSearchField(kind) {
    switch (kind) {
    case 'stage': return 'stage';
    case 'rule': return 'name';
    }
}

/**
 * @param {HTMLElement} label
 * @param {string} name
 * @returns {string}
 */
function searchLabelAttribute(label, name) {
    const value = label.getAttribute(name);
    if (value === null) throw new Error('Generated search label is missing ' + name);
    return value;
}

/**
 * @param {HTMLElement} label
 * @param {StructuralSearchKind} kind
 * @returns {SearchTargetContext}
 */
function searchLabelContext(label, kind) {
    const si = Number(searchLabelAttribute(label, 'data-search-si'));
    switch (kind) {
    case 'stage':
        return { type: kind, si };
    case 'rule':
        return {
            type: kind,
            si,
            gi: Number(searchLabelAttribute(label, 'data-search-gi')),
            ri: Number(searchLabelAttribute(label, 'data-search-ri'))
        };
    }
}

/** @param {string} query */
function updateSearchLabelHighlights(query) {
    // New stage and rule labels already contain their plain text. Rewriting
    // them on every mount forces another layout even with search closed.
    if (!query && !document.querySelector('[data-search-label] mark')) return;
    const labels = /** @type {NodeListOf<HTMLElement>} */ (document.querySelectorAll('[data-search-label]'));
    for (let i = 0; i < labels.length; i++) {
        const label = labels[i];
        const text = searchLabelAttribute(label, 'data-search-label');
        const kind = /** @type {StructuralSearchKind} */ (searchLabelAttribute(label, 'data-search-kind'));
        const field = structuralSearchField(kind);
        const html = TraceSearchMarkup.highlight(
            text,
            query,
            field,
            TraceSearchMarkup.contextTargetId(field, searchLabelContext(label, kind))
        );
        if (searchLabelHighlightHtmlByElement.get(label) === html) continue;
        label.innerHTML = html;
        searchLabelHighlightHtmlByElement.set(label, html);
    }
}

function refreshSearchStateForCurrentLayout() {
    if (!searchRuntime().active) return;
    const query = currentSearchQuery();
    if (!query) return;

    syncSearchIndex(query);
    // A global cursor owns its result set; a projection refresh must not replace
    // it with whichever local matches happen to be onscreen during navigation.
    if (searchRuntime().globalSummary === null && !searchRuntime().globalJob && searchRuntime().pendingSearchActivation === null &&
            !searchRuntime().listFrozen) {
        replaceSearchMatches(TraceSearchQuery.collectVisible(query), true, {
            deferStatus: true
        });
    }
    updateSearchLabelHighlights(query);
    updateSearchSelectionForVisibleMatches({ deferStatus: true });
    updateSearchStatus(searchRuntime().searchMatches.length);
}

const searchRefreshFrame = createFrameSlot('search-refresh');
const searchActivationFrame = createFrameSlot('search-match-activation');

function scheduleSearchRefresh() {
    if (searchRuntime().active) searchRefreshFrame.schedule(refreshSearchStateForCurrentLayout);
}

function cancelSearchRefresh() {
    searchRefreshFrame.cancel();
}

/* The user changed what is shown (layout, fullscreen, comparison, plan view):
 * the next refresh recounts the matches in view. */
function thawSearchMatches() {
    const search = searchRuntime();
    search.pendingRestoredMatch = null;
    if (!search.listFrozen) return;
    search.listFrozen = false;
    scheduleSearchRefresh();
}

/* Retry activation once, after the frame that mounts the match's rule. */
/** @param {() => void} run */
function retrySearchActivationNextFrame(run) {
    searchActivationFrame.schedule(run);
}

/** @returns {string} */
function currentSearchInputQuery() {
    return /** @type {HTMLInputElement} */ (requiredShellElement('search-box')).value.trim();
}

/** @returns {TraceSearchIntent} */
function currentSearchInputIntent() {
    return {
        query: currentSearchInputQuery()
    };
}

function invalidatePlanSearch() {
    // Only the active representation is searchable. Discard both the worker's
    // label index and the dialog's suspended timeline cursor on source switches.
    TraceSearchWorker.invalidate(currentTraceStore());
    cancelGlobalSearchSummaryJob();
    const search = searchRuntime();
    search.globalSummary = null;
    search.suspendedSummary = null;
    search.globalCursor = null;
    search.visibleContentMatches.clear();
    clearPendingSearchActivation();
    scheduleSearchRefresh();
}

function cancelGlobalSearchSummaryJob() {
    const search = searchRuntime();
    search.globalError = '';
    const job = search.globalJob;
    search.globalJob = null;
    job?.cancel();
}

// A dialog's result indices refer to its own subset. The occurrence stored
// on a match is relative to the original field, even in a combined graph.
// Adopt that position without re-opening a step or scrolling its viewport.

/**
 * @param {string} query
 * @param {TraceGlobalSearchSummary} summary
 */
function useTimelineSummary(query, summary) {
    const search = searchRuntime();
    search.globalSummary = { query, summary };
    search.globalCursor = null;
    search.listFrozen = false;
    const match = activeSearchMatch() ?? search.pendingRestoredMatch;
    if (match) {
        const targetIndex = summary.targets.findIndex(target =>
            target.si === match.si && match.occurrence < target.count &&
            (target.type === 'stage' ? match.type === 'stage' :
                match.type === 'rule' && target.gi === match.gi && target.ri === match.ri && target.field === match.field));
        if (targetIndex >= 0) search.globalCursor = { targetIndex, occurrence: match.occurrence };
    }
    const selected = search.globalCursor && match ? [match] : [];
    replaceSearchMatches(selected, true, { deferStatus: true });
    updateSearchSelectionForVisibleMatches();
}

// The timeline searches the entire selection, including unloaded tiles.
// A dialog has a smaller, explicit scope, including the combined graph's
// deduplicated labels. Never navigate out of a dialog for a stale worker.
/** @param {string} query */
function syncSearchIndex(query) {
    const search = searchRuntime();
    if (isFullscreenOpen()) {
        if (search.globalJob || search.globalSummary || search.globalError) {
            cancelGlobalSearchSummaryJob();
            search.suspendedSummary = search.globalSummary;
            search.globalSummary = null;
            search.globalCursor = null;
            search.listFrozen = false;
        }
        return;
    }
    if (!query || search.searchDirty || search.globalJob || search.globalSummary ||
            search.globalError || currentSearchInputQuery() !== query) return;
    if (search.suspendedSummary?.query === query) {
        const { summary } = search.suspendedSummary;
        search.suspendedSummary = null;
        useTimelineSummary(query, summary);
        return;
    }
    /** @param {unknown} error */
    function failed(error) {
        search.globalJob = null;
        search.globalError = error instanceof Error ? error.message : String(error);
        replaceSearchMatches(TraceSearchQuery.collectVisible(query), false);
    }
    try {
        const job = TraceSearchWorker.buildGlobalSummary(currentTraceStore(), query, ref => planViewMode(ref) === 'text');
        search.globalJob = job;
        search.listFrozen = false;
        job.promise.then(function(summary) {
            if (search.globalJob !== job) return;
            search.globalJob = null;
            if (summary && !isFullscreenOpen() && currentSearchInputQuery() === query) {
                useTimelineSummary(query, summary);
                return;
            }
            updateSearchStatus(search.searchMatches.length);
        }, /** @param {unknown} error */ function(error) {
            if (search.globalJob === job) failed(error);
        });
    } catch (error) {
        failed(error);
    }
}

/** @returns {TraceSearchSummaryJob | null} */
function activeGlobalSearchSummaryJob() {
    return searchRuntime().globalJob;
}

/** @returns {TraceGlobalSearchSummary | null} */
function currentGlobalSearchSummaryForStatus() {
    const intent = currentSearchInputIntent();
    const entry = searchRuntime().globalSummary;
    if (entry === null || entry.query !== intent.query) return null;
    return entry.summary;
}

/**
 * @param {TraceSearchMatch} match
 * @returns {number}
 */
function findSearchMatchIndex(match) {
    return searchRuntime().searchMatches.find(match, TraceSearchQuery.same);
}

function clearPendingSearchActivation() {
    const pending = searchRuntime().pendingSearchActivation;
    if (!pending) return;
    searchRuntime().pendingSearchActivation = null;
    searchActivationFrame.cancel();
}

function clearActiveSearchMatch() {
    clearPendingSearchActivation();
    markSearchMatchActive(null);
    searchRuntime().currentSearchMatchIndex = -1;
}

/**
 * @param {TraceSearchMatches | readonly TraceSearchMatch[]} matches
 * @param {boolean} preserveActive
 * @param {TraceSearchReplaceOptions} [options]
 */
function replaceSearchMatches(
    matches,
    preserveActive,
    options = {}
) {
    const search = searchRuntime();
    const previous = preserveActive ? activeSearchMatch() ?? search.pendingRestoredMatch : null;
    clearPendingSearchActivation();
    search.searchMatches = matches instanceof TraceSearchMatches ? matches : new TraceSearchMatches(matches);
    search.currentSearchMatchIndex = previous ? findSearchMatchIndex(previous) : -1;
    if (!preserveActive || search.currentSearchMatchIndex >= 0) search.pendingRestoredMatch = null;
    if (search.currentSearchMatchIndex < 0) clearActiveSearchMatch();
    if (!options.deferStatus) updateSearchStatus(search.searchMatches.length);
}

/**
 * @param {number} direction
 * @param {number} count
 * @returns {number}
 */
function searchNavigationIndex(direction, count) {
    if (!count) return -1;
    const current = searchRuntime().currentSearchMatchIndex;
    if (current < 0) return direction < 0 ? count - 1 : 0;
    return (current + (direction < 0 ? -1 : 1) + count) % count;
}

/** @param {number} index */
function restoreActiveSearchMatch(index) {
    const search = searchRuntime();
    if (index < 0 || index >= search.searchMatches.length) {
        updateSearchStatus(search.searchMatches.length);
        return;
    }
    clearPendingSearchActivation();
    search.currentSearchMatchIndex = index;
    const match = search.searchMatches.at(index);
    const mark = match === null ? null : searchMarkForMatch(match);
    if (mark !== null) markSearchMatchActive(mark);
    updateSearchStatus(search.searchMatches.length);
}

/**
 * @param {number} value
 * @returns {string}
 */
function compactSearchNumber(value) {
    if (value < 1000) return String(value);
    if (value < 1000000) return (Math.round(value / 100) / 10) + 'k';
    return (Math.round(value / 100000) / 10) + 'm';
}

/**
 * @param {number} value
 * @returns {string}
 */
function searchMatchCountLabel(value, compact = true) {
    return (compact ? compactSearchNumber(value) : String(value)) + ' match' + (value === 1 ? '' : 'es');
}

/* One-based position of the global cursor among every match in the trace. */

/**
 * @param {TraceGlobalSearchSummary} summary
 * @returns {number | null}
 */
function globalSearchPosition(summary) {
    const cursor = searchRuntime().globalCursor;
    if (cursor === null || cursor.targetIndex >= summary.targets.length) return null;
    let before = 0;
    for (let i = 0; i < cursor.targetIndex; i++) before += summary.targets[i].count;
    return before + cursor.occurrence + 1;
}

/** @param {number} matchCount */
function updateSearchStatus(matchCount) {
    const search = searchRuntime();
    const query = currentSearchInputQuery();
    const summary = currentGlobalSearchSummaryForStatus();
    const total = summary ? summary.totalCount : matchCount;
    const activeJob = activeGlobalSearchSummaryJob();
    const globalError = search.globalError;
    const hasResults = total > 0 || !!query && (!!activeJob || search.searchDirty);

    const box = /** @type {HTMLInputElement} */ (requiredShellElement('search-box'));
    const wrap = /** @type {HTMLElement | null} */ (box.closest('.search-wrap'));
    if (wrap === null) throw new Error('Search box is outside its generated wrapper');
    wrap.classList.toggle('search-has-query', query.length > 0);

    const info = /** @type {HTMLElement} */ (requiredShellElement('search-info'));
    let text = '';
    if (activeJob || (query && search.searchDirty)) text = 'Searching…';
    else if (globalError) text = 'Incomplete';
    else if (query) {
        const position = summary ? globalSearchPosition(summary)
            : search.currentSearchMatchIndex >= 0 ? search.currentSearchMatchIndex + 1 : null;
        text = position !== null
            ? position + ' / ' + total
            : searchMatchCountLabel(total);
    }
    info.textContent = text;
    info.classList.toggle('exact-position', text.includes(' / '));
    updateSearchScope();
    info.title = globalError
        ? globalError
        : (query && !activeJob ? (info.classList.contains('exact-position') ? text : searchMatchCountLabel(total, false)) : '');

    const previous = /** @type {HTMLButtonElement} */ (requiredShellElement('search-prev-button'));
    const next = /** @type {HTMLButtonElement} */ (requiredShellElement('search-next-button'));
    previous.disabled = !hasResults;
    next.disabled = !hasResults;

    const clear = /** @type {HTMLButtonElement} */ (requiredShellElement('search-clear-button'));
    clear.hidden = !query;
    clear.disabled = !query;
}

function updateSearchScope() {
    const box = /** @type {HTMLInputElement} */ (requiredShellElement('search-box'));
    const scope = isFullscreenOpen() ? (isFullscreenDiff() ? 'This comparison' : 'This plan') : 'Selected traces';
    box.setAttribute('aria-description', scope);
    box.title = 'Search · ' + scope;
}

/** @param {TraceSearchReplaceOptions} [options] */
function updateSearchSelectionForVisibleMatches(
    options = {}
) {
    const match = activeSearchMatch();
    const mark = match === null ? null : searchMarkForMatch(match);
    if (mark !== null) markSearchMatchActive(mark);
    if (!options.deferStatus) updateSearchStatus(searchRuntime().searchMatches.length);
}

export {
    invalidatePlanSearch,
    activeGlobalSearchSummaryJob,
    cancelGlobalSearchSummaryJob,
    syncSearchIndex,
    cancelSearchRefresh,
    clearActiveSearchMatch,
    clearPendingSearchActivation,
    currentGlobalSearchSummaryForStatus,
    currentSearchInputIntent,
    currentSearchInputQuery,
    findSearchMatchIndex,
    refreshSearchStateForCurrentLayout,
    replaceSearchMatches,
    restoreActiveSearchMatch,
    retrySearchActivationNextFrame,
    scheduleSearchRefresh,
    searchNavigationIndex,
    thawSearchMatches,
    updateSearchLabelHighlights,
    updateSearchSelectionForVisibleMatches,
    updateSearchScope,
    updateSearchStatus
};
