import { requestNeighborAlignment } from './17_plan_neighborhood.js';

/** @import { GraphProjection, NeighborProjectionScope, PlanGraphLayout } from './types/graph' */
/** @import { PlanNode, RuleRef } from './types/model' */
/** @import { TraceStoreData } from './types/runtime' */

/** @type {WeakMap<TraceStoreData, WeakMap<GraphProjection, Map<string, GraphProjection>>>} */
const neighborProjections = new WeakMap();

/**
 * @param {GraphProjection} projection
 * @param {NeighborProjectionScope} scope
 * @returns {Promise<PlanGraphLayout>}
 */
function referenceProjectionLayout(projection, scope) {
    return new Promise((resolve, reject) => {
        const state = { settled: false };
        let unwatch = () => {};
        /** @param {PlanGraphLayout | Error} result */
        function finish(result) {
            if (state.settled) return;
            state.settled = true;
            scope.releases.delete(cancel);
            unwatch();
            if (result instanceof Error) reject(result);
            else resolve(result);
        }
        function cancel() { finish(Object.assign(new Error('Neighbor reference canceled'), { name: 'AbortError' })); }
        function check() {
            if (projection.dagreStatus === 'ready' && projection.layout !== null) finish(projection.layout);
            else if (projection.dagreStatus === 'failed') finish(new Error(projection.failure || 'Reference layout is unavailable'));
        }
        scope.releases.add(cancel);
        try {
            unwatch = projection.watch(check);
            // A provider is allowed to notify synchronously while subscribing.
            if (state.settled) unwatch();
            else check();
        } catch (error) { finish(error instanceof Error ? error : new Error(String(error))); }
    });
}

/**
 * @param {TraceStoreData} store
 * @param {RuleRef} ref
 * @param {PlanNode} root
 * @param {GraphProjection} source
 * @param {(ref: RuleRef, root: PlanNode) => GraphProjection} referenceProjection
 * @returns {GraphProjection}
 */
function stabilizedGraphProjection(store, ref, root, source, referenceProjection) {
    let sources = neighborProjections.get(store);
    if (!sources) neighborProjections.set(store, sources = new WeakMap());
    let refs = sources.get(source);
    if (!refs) sources.set(source, refs = new Map());
    const key = JSON.stringify([ref.si, ref.gi, ref.ri]);
    const cached = refs.get(key);
    if (cached) return cached;

    /** @type {Set<() => void>} */
    const listeners = new Set();
    /** @type {(() => void) | null} */
    let stopSource = null;
    /** @type {NeighborProjectionScope | null} */
    let active = null;
    /** @type {PlanGraphLayout | null} */
    let basis = null;
    /** @type {PlanGraphLayout | null} */
    let completed = null;
    let neighborFailure = '';

    /** @param {NeighborProjectionScope} scope */
    function releaseScope(scope) {
        scope.request?.cancel();
        for (const release of Array.from(scope.releases)) release();
    }
    function cancelActive() {
        const scope = active;
        active = null;
        if (scope) releaseScope(scope);
        if (completed === null) basis = null;
    }
    function notify() { listeners.forEach(listener => listener()); }
    function start() {
        const layout = source.layout;
        if (listeners.size === 0 || source.dagreStatus !== 'ready' || layout === null || basis === layout) return;
        cancelActive();
        basis = layout;
        completed = null;
        neighborFailure = '';
        /** @type {NeighborProjectionScope} */
        const scope = { releases: new Set(), request: null };
        active = scope;
        const request = scope.request = requestNeighborAlignment({
            store, ref, root, layout,
            referenceLayout: (referenceRef, referenceRoot) =>
                referenceProjectionLayout(referenceProjection(referenceRef, referenceRoot), scope)
        });
        void request.promise.then(stable => {
            if (active !== scope) return;
            completed = stable;
        }, /** @param {unknown} error */ (error) => {
            if (active !== scope) return;
            completed = basis;
            neighborFailure = error instanceof Error ? error.message : 'Neighbor positioning is unavailable';
        }).then(() => {
            if (active !== scope) return;
            active = null;
            releaseScope(scope);
            notify();
        });
    }
    /** @type {GraphProjection} */
    const projection = {
        graph: source.graph,
        fields: source.fields,
        get layout() { return basis === source.layout && completed !== null ? completed : source.layout; },
        get dagreStatus() { return source.dagreStatus; },
        get failure() { return source.failure || neighborFailure; },
        get positionStatus() {
            if (active || source.dagreStatus === 'pending') return 'pending';
            return basis === source.layout && completed !== null && completed !== source.layout ? 'stable' : 'independent';
        },
        watch(changed) {
            listeners.add(changed);
            if (stopSource === null) stopSource = source.watch(() => { start(); notify(); });
            start();
            return () => {
                listeners.delete(changed);
                // Keep shared work through synchronous fullscreen/search remounts.
                window.queueMicrotask(() => {
                    if (listeners.size) return;
                    cancelActive();
                    stopSource?.();
                    stopSource = null;
                });
            };
        }
    };
    refs.set(key, projection);
    return projection;
}

export { stabilizedGraphProjection };
