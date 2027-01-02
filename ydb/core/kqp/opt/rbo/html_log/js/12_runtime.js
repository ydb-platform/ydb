/** @import { ActiveTraceRuntimeState, LoadedTraceRuntimeState, RuntimeDisposer } from './types/runtime' */
/** @import { RuntimeDisposerOwner, TraceMountRuntimeState, TraceUiState } from './types/runtime' */

/** @type {ActiveTraceRuntimeState} */
let active = { kind: 'unloaded', selection: [0], traceIds: [] };
let generation = 0;
/** @type {TraceMountRuntimeState} */
let mount = { state: 'idle' };

/** @returns {ActiveTraceRuntimeState} */
function activeTraceRuntime() { return active; }
/** @returns {LoadedTraceRuntimeState} */
function loadedTraceRuntime() {
    if (active.kind !== 'loaded') throw new Error('No optimizer trace is loaded');
    return active;
}
/** @returns {boolean} */
function activeTraceLoaded() { return active.kind === 'loaded'; }
/** @returns {TraceUiState} */
function currentUiState() { return loadedTraceRuntime().uiState; }
/** @returns {number} */
function currentTraceGeneration() { return generation; }
/** @returns {number} */
function advanceTraceGeneration() { return ++generation; }

/** @param {ActiveTraceRuntimeState} next */
function installActiveTraceRuntime(next) {
    const nextGeneration = advanceTraceGeneration();
    if (next.kind === 'loaded') next.store.traceGeneration = nextGeneration;
    active = next;
}

function unloadActiveTraceRuntime() {
    installActiveTraceRuntime({
        kind: 'unloaded', selection: active.selection, traceIds: active.traceIds
    });
}

/** @returns {TraceMountRuntimeState} */
function mountRuntime() { return mount; }
/** @param {TraceMountRuntimeState} next */
function setMountRuntime(next) { mount = next; }

/** @param {readonly RuntimeDisposer[]} steps */
function runRuntimeCleanup(steps) {
    /** @type {unknown[]} */
    const failures = [];
    for (const step of steps) {
        try { step(); } catch (error) { failures.push(error); }
    }
    if (failures.length > 0) throw new AggregateError(failures, 'Runtime disposal failed');
}

/** @returns {RuntimeDisposerOwner} */
function createRuntimeDisposerOwner() {
    /** @type {RuntimeDisposer[]} */
    const disposers = [];
    return {
        add(disposer) { disposers.push(disposer); },
        dispose() {
            runRuntimeCleanup(disposers.splice(0).reverse());
        }
    };
}

export {
    activeTraceLoaded,
    activeTraceRuntime,
    advanceTraceGeneration,
    createRuntimeDisposerOwner,
    currentTraceGeneration,
    currentUiState,
    installActiveTraceRuntime,
    loadedTraceRuntime,
    mountRuntime,
    runRuntimeCleanup,
    setMountRuntime,
    unloadActiveTraceRuntime
};
