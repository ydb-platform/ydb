import { TraceSearchMatches } from './04_search_matches.js';
import { createRuntimeOwner } from './12_runtime_jobs.js';

/** @import { TraceSearchMatch, TraceSearchRuntimeState } from './types/search' */

/* Search transient state and semantic match contracts. */

const TraceSearchRuntime = createRuntimeOwner(/** @returns {TraceSearchRuntimeState} */ function createState() {
    return {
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
    return searchRuntime().query;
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
    restoreSearchStageVisibility,
    searchRevealsStage,
    searchRuntime
};
