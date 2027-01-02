import { TracePayloads } from './01_trace_decode_repository.js';
import { runtimeJobCurrent } from './12_runtime_jobs.js';

/** @import { RulePayloadRendering } from './types/details' */
/** @import { AnyTracePayloadBlock, PlanPayload, RuleRef, StartedAnyTracePayloadLoad } from './types/model' */
/** @import { TextPayload, TracePayloadBlock } from './types/model' */
/** @import { TraceStoreData } from './types/runtime' */

/* Payload requests outlive DOM nodes, but completion belongs to a mounted view. */

/** @type {RulePayloadRendering | null} */
let payloadRendering = null;

/**
 * @param {(ref: RuleRef) => void} settled
 * @returns {() => void}
 */
function mountRulePayloadRendering(settled) {
    if (payloadRendering !== null) throw new Error('Rule payload rendering is already mounted');
    const scope = { settled };
    payloadRendering = scope;
    return function() {
        if (payloadRendering === scope) payloadRendering = null;
    };
}

/**
 * @param {RulePayloadRendering} scope
 * @param {TraceStoreData} store
 * @param {RuleRef} ref
 * @param {unknown} error
 */
function notifyRulePayloadSettled(scope, store, ref, error) {
    if (payloadRendering !== scope || payloadLoadWasCancelled(error) || !runtimeJobCurrent(store)) return;
    scope.settled(ref);
}

/**
 * @param {unknown} error
 * @returns {boolean}
 */
function payloadLoadWasCancelled(error) {
    return typeof error === 'object' && error !== null &&
        'code' in error && error.code === 'TRACE_PAYLOAD_CANCELLED';
}

/**
 * @overload
 * @param {TraceStoreData} store
 * @param {RuleRef} ref
 * @param {TracePayloadBlock<PlanPayload>} block
 * @returns {import('./types/model').StartedTracePayloadLoad<PlanPayload>}
 */
/**
 * @overload
 * @param {TraceStoreData} store
 * @param {RuleRef} ref
 * @param {TracePayloadBlock<TextPayload>} block
 * @returns {import('./types/model').StartedTracePayloadLoad<TextPayload>}
 */
/**
 * @overload
 * @param {TraceStoreData} store
 * @param {RuleRef} ref
 * @param {AnyTracePayloadBlock} block
 * @returns {StartedAnyTracePayloadLoad}
 */

/**
 * @param {TraceStoreData} store
 * @param {RuleRef} ref
 * @param {AnyTracePayloadBlock} block
 * @returns {StartedAnyTracePayloadLoad}
 */
function startRulePayloadForRender(store, ref, block) {
    const scope = payloadRendering;
    if (scope === null) throw new Error('Rule payload rendering is not mounted');
    const startLoad = TracePayloads.load(store.payloads, block).state === 'unloaded';
    const load = TracePayloads.start(store.payloads, block);
    if (load.state === 'loading' && startLoad) {
        load.promise.then(
            function() {
                notifyRulePayloadSettled(scope, store, ref, null);
            },
            /** @param {unknown} error */ function(error) {
                notifyRulePayloadSettled(scope, store, ref, error);
            }
        );
    }
    return load;
}

/**
 * @param {TraceStoreData} store
 * @param {RuleRef} ref
 * @param {AnyTracePayloadBlock} block
 * @returns {Promise<PlanPayload> | Promise<TextPayload> | null}
 */
function requestAsyncRulePayloadForRender(store, ref, block) {
    const load = startRulePayloadForRender(store, ref, block);
    return load.state === 'loading' ? load.promise : null;
}

export { mountRulePayloadRendering, requestAsyncRulePayloadForRender, startRulePayloadForRender };
