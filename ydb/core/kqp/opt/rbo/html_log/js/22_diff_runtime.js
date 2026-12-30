import { TraceDiffState } from './04_core_services.js';

/** @import { DiffArrowRuntimeState, DiffUiRuntimeState, PendingDiffJob, TraceDiffRuntimeState } from './types/diff' */
/** @import { TraceDiffSession } from './types/services' */

/* Diff selection, worker, and arrow transient state. */

const DiffUiRuntime = (function() {
    /** @returns {DiffUiRuntimeState} */
    function createState() {
        return {
            diff: {
                session: TraceDiffState.empty(),
                activeDiffCache: null,
                lastDiffError: '',
                pendingDiffJob: null,
                combined: false,
                changeCursor: null
            },
            arrows: {
                diffMoveArrowOverlay: null,
                diffMoveArrowTraceScrollLeft: null,
                diffMoveArrowTraceScrollTop: null,
                diffMoveArrowTranslateX: 0,
                diffMoveArrowTranslateY: 0,
                diffArrowsDomGeneration: 0
            }
        };
    }

    let state = createState();

    function readDiff() {
        const diff = state.diff;
        return Object.freeze({
            diffA: diff.session.a, diffB: diff.session.b,
            savedDiffState: diff.session.savedState, savedDiffViewport: diff.session.savedViewport,
            activeDiffCache: diff.activeDiffCache, lastDiffError: diff.lastDiffError,
            pendingDiffJob: diff.pendingDiffJob, combined: diff.combined,
            changeCursor: diff.changeCursor
        });
    }
    /** @returns {TraceDiffSession} */
    function session() { return state.diff.session; }
    /** @param {TraceDiffSession} next */
    function setSession(next) { state.diff.session = next; }
    /** @param {PendingDiffJob | null} job */
    function setPendingJob(job) { state.diff.pendingDiffJob = job; }
    /** @param {string} message */
    function setError(message) { state.diff.lastDiffError = message; }
    /** @param {TraceDiffRuntimeState['activeDiffCache']} cache */
    function setResult(cache) {
        state.diff.activeDiffCache = cache;
    }
    /** @param {boolean} combined */
    function setPresentation(combined) {
        state.diff.combined = combined;
    }

    /** @param {TraceDiffRuntimeState['changeCursor']} cursor */
    function setChangeCursor(cursor) {
        state.diff.changeCursor = cursor;
    }

    /** @returns {DiffArrowRuntimeState} */
    function readArrows() {
        return state.arrows;
    }

    function reset() {
        state = createState();
    }

    return Object.freeze({
        readArrows, readDiff, reset, session, setSession, setPendingJob, setError, setResult, setPresentation,
        setChangeCursor
    });
})();

function diffRuntime() {
    return DiffUiRuntime.readDiff();
}

/** @returns {DiffArrowRuntimeState} */
function diffArrowRuntime() {
    return DiffUiRuntime.readArrows();
}

/** @returns {DiffArrowRuntimeState} */
function typedDiffArrowRuntime() {
    return diffArrowRuntime();
}

/** @returns {number} */
function currentDiffArrowsDomGeneration() {
    return typedDiffArrowRuntime().diffArrowsDomGeneration;
}

/** @returns {number} */
function bumpDiffArrowsDomGeneration() {
    const arrows = typedDiffArrowRuntime();
    arrows.diffArrowsDomGeneration = currentDiffArrowsDomGeneration() + 1;
    return arrows.diffArrowsDomGeneration;
}

/**
 * @param {number} generation
 * @returns {boolean}
 */
function diffArrowsDomGenerationCurrent(generation) {
    return generation === currentDiffArrowsDomGeneration();
}

export {
    DiffUiRuntime,
    bumpDiffArrowsDomGeneration,
    currentDiffArrowsDomGeneration,
    diffArrowsDomGenerationCurrent,
    diffRuntime,
    typedDiffArrowRuntime
};
