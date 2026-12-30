import { TraceSearchMatches } from './04_search_matches.js';
import { createRuntimeOwner } from './12_runtime_jobs.js';

/** @import { TraceLayoutSnapshot } from './types/runtime' */
/** @import { TraceSearchMatch, TraceSearchRuntimeState } from './types/search' */
/** @import { TraceViewportState } from './types/services' */

/* Search transient state and semantic match contracts. */

const TraceSearchRuntime = createRuntimeOwner(/** @returns {TraceSearchRuntimeState} */ function createState() {
    return {
        active: false,
        restorePoint: null,
        query: '',
        searchFrame: null,
        searchDirty: false,
        globalSummary: null,
        suspendedSummary: null,
        globalJob: null,
        globalError: '',
        searchMatches: new TraceSearchMatches(),
        currentSearchMatchIndex: -1,
        pendingSearchActivation: null,
        pendingRestoredMatch: null,
        globalCursor: null,
        listFrozen: false,
        revealedEmptyStages: new Set(),
        visibleContentMatches: new Map()
    };
});

/** @returns {string} */
function currentSearchQuery() {
    const search = searchRuntime();
    return search.active ? search.query : '';
}

/** @returns {TraceSearchRuntimeState} */
function searchRuntime() {
    return TraceSearchRuntime.read();
}

/** @returns {TraceSearchMatch | null} */
function activeSearchMatch() {
    const search = searchRuntime();
    return search.searchMatches.at(search.currentSearchMatchIndex);
}

// When the enclosing comparison closes, Clear search should return to
// the original view, without reopening the two comparison panes.

/**
 * @param {TraceLayoutSnapshot} layout
 * @param {TraceViewportState} viewport
 */
function restoreSearchAfterDiff(layout, viewport) {
    const search = searchRuntime();
    if (search.restorePoint?.insideDiff) search.restorePoint = { layout, viewport, insideDiff: false };
}

/**
 * @param {number} si
 * @returns {boolean}
 */
function searchRevealsStage(si) {
    return searchRuntime().revealedEmptyStages.has(si);
}

/** @returns {boolean} */
function clearSearchStageVisibility() {
    const stages = searchRuntime().revealedEmptyStages;
    const changed = stages.size !== 0;
    stages.clear();
    return changed;
}

/** @param {readonly number[]} stages */
function restoreSearchStageVisibility(stages) {
    searchRuntime().revealedEmptyStages = new Set(stages);
}

export {
    TraceSearchRuntime,
    activeSearchMatch,
    clearSearchStageVisibility,
    currentSearchQuery,
    restoreSearchAfterDiff,
    restoreSearchStageVisibility,
    searchRevealsStage,
    searchRuntime
};
