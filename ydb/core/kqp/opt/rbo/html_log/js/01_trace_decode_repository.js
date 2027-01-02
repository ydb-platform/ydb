import {
    TRACE_LIMITS,
    TraceModel,
    decodePreviewPayloadEnvelope,
    decodeTracePayloadEnvelope,
    optimizerTraceBrotliDecoder
} from './01_trace_data.js';
import { validateTracePayload } from './01_trace_decode.js';
import { createTraceBlobWorker } from './04_core_services.js';

/** @import { AnyTracePayloadBlock, PayloadBlockId, PayloadLoad, PlanPayload } from './types/model' */
/** @import { ProjectedTilePayload, StartedTracePayloadLoad, TextPayload, TracePayloadBlock } from './types/model' */
/** @import { TracePayloadDecodeJob, TracePayloadEnvelope, TracePayloadExpectation } from './types/model' */
/** @import { TracePayloadRepository, TracePayloadRepositoryEntry, TracePayloadRepositoryState } from './types/model' */
/** @import { TracePayloadWorkerRequest, TracePayloadWorkerSlot } from './types/model' */

/* Document-scoped lazy payload state, accounting, and decode workers. */

const TracePayloads = (function() {
    const MAX_WORKERS = 2;
    /** @type {WeakMap<TracePayloadRepository, TracePayloadRepositoryState>} */
    const states = new WeakMap();
    const UNLOADED = Object.freeze(/** @type {const} */ ({ state: 'unloaded' }));

    /** @returns {TracePayloadRepository} */
    function create() {
        const repository = /** @type {TracePayloadRepository} */ (/** @type {unknown} */ (Object.freeze({})));
        states.set(repository, {
            entries: new Map(),
            retainedRawBytes: 0,
            byteLimit: TRACE_LIMITS.documentRawPayloadBytes,
            revision: 0,
            nextRequestId: 1,
            slots: [],
            queue: []
        });
        return repository;
    }

    /**
     * @param {TracePayloadRepository} repository
     * @returns {TracePayloadRepositoryState}
     */
    function requiredState(repository) {
        const state = states.get(repository);
        if (!state) throw new Error('Unknown trace payload repository');
        return state;
    }

    /**
     * @param {TracePayloadRepository} repository
     * @returns {number}
     */
    function byteLimit(repository) {
        return requiredState(repository).byteLimit;
    }

    // Only selected documents share a decode queue. Their blocks still have
    // individual schema limits, and switching selections releases this cache.

    /**
     * @param {readonly TracePayloadRepository[]} sources
     * @returns {TracePayloadRepository}
     */
    function combine(sources) {
        const repository = create();
        const combined = requiredState(repository);
        combined.byteLimit = 0;
        for (const source of sources) {
            const state = requiredState(source);
            let bytes = 0;
            for (const [block, entry] of state.entries) {
                bytes += block.rawBytes;
                combined.entries.set(block, { expectation: entry.expectation, requestId: 0, load: UNLOADED });
            }
            if (bytes > TRACE_LIMITS.documentRawPayloadBytes) throw new Error('Trace document raw payload byte limit exceeded');
            combined.byteLimit += bytes;
        }
        return repository;
    }

    /**
     * @param {TracePayloadRepository} repository
     * @param {AnyTracePayloadBlock} block
     * @returns {TracePayloadRepositoryEntry}
     */
    function requiredEntry(repository, block) {
        const entry = requiredState(repository).entries.get(block);
        if (!entry) throw new Error('Trace payload block belongs to another document');
        return entry;
    }

    /**
     * @overload
     * @param {TracePayloadRepository} repository
     * @param {PayloadBlockId} id
     * @param {TracePayloadEnvelope} envelope
     * @param {TracePayloadExpectation & { readonly kind: 'plan' }} expectation
     * @returns {TracePayloadBlock<PlanPayload>}
     */
    /**
     * @overload
     * @param {TracePayloadRepository} repository
     * @param {PayloadBlockId} id
     * @param {TracePayloadEnvelope} envelope
     * @param {TracePayloadExpectation & { readonly kind: 'text' }} expectation
     * @returns {TracePayloadBlock<TextPayload>}
     */

    /**
     * @param {TracePayloadRepository} repository
     * @param {PayloadBlockId} id
     * @param {TracePayloadEnvelope} envelope
     * @param {TracePayloadExpectation} expectation
     * @returns {AnyTracePayloadBlock}
     */
    function createBlock(repository, id, envelope, expectation) {
        const immutableEnvelope = Object.freeze({
            compression: envelope.compression,
            encoding: envelope.encoding,
            rawBytes: envelope.rawBytes,
            body: envelope.body
        });
        const block = /** @type {AnyTracePayloadBlock} */ (Object.freeze({
            id,
            kind: expectation.kind,
            envelope: immutableEnvelope,
            rawBytes: Math.max(immutableEnvelope.rawBytes, expectation.projectedBytes ?? 0)
        }));
        const immutableExpectation = Object.freeze({
            kind: expectation.kind,
            bindingMode: expectation.bindingMode, projectedBytes: expectation.projectedBytes,
            nodeCount: expectation.nodeCount,
            fields: expectation.fields,
            pinned: expectation.pinned,
            info: expectation.info,
            text: expectation.text === true,
            pinnedFieldKeys: Object.freeze(expectation.pinnedFieldKeys.slice())
        });
        requiredState(repository).entries.set(block, {
            requestId: 0,
            load: UNLOADED,
            expectation: immutableExpectation
        });
        return block;
    }

    /**
     * @param {TracePayloadRepository} repository
     * @param {AnyTracePayloadBlock} block
     * @returns {TracePayloadExpectation}
     */
    function expectation(repository, block) {
        return requiredEntry(repository, block).expectation;
    }

    /**
     * @overload
     * @param {TracePayloadRepository} repository
     * @param {TracePayloadBlock<PlanPayload>} block
     * @returns {PayloadLoad<PlanPayload>}
     */
    /**
     * @overload
     * @param {TracePayloadRepository} repository
     * @param {TracePayloadBlock<TextPayload>} block
     * @returns {PayloadLoad<TextPayload>}
     */
    /**
     * @overload
     * @param {TracePayloadRepository} repository
     * @param {AnyTracePayloadBlock} block
     * @returns {PayloadLoad<ProjectedTilePayload>}
     */

    /**
     * @param {TracePayloadRepository} repository
     * @param {AnyTracePayloadBlock} block
     * @returns {PayloadLoad<ProjectedTilePayload>}
     */
    function load(repository, block) {
        return requiredEntry(repository, block).load;
    }

    /**
     * @param {TracePayloadRepository} repository
     * @returns {number}
     */
    function revision(repository) {
        return requiredState(repository).revision;
    }

    /**
     * @param {TracePayloadRepository} repository
     * @returns {number}
     */
    function retainedRawBytes(repository) {
        return requiredState(repository).retainedRawBytes;
    }

    /** @returns {{ source: string; wasmBase64: string }} */
    function workerAssets() {
        return {
            source: optimizerTraceBrotliDecoder.workerSource,
            wasmBase64: optimizerTraceBrotliDecoder.wasmBase64
        };
    }

    /**
     * @param {string} decoderSource
     * @param {string} wasmBase64
     * @returns {string}
     */
    function workerSource(decoderSource, wasmBase64) {
        return [
            'var decodeTracePayloadEnvelope=' + decodeTracePayloadEnvelope.toString() + ';',
            decoderSource,
            'var optimizerTraceBrotliDecoder=self.OptimizerTraceBrotliDecoder;',
            'self.OptimizerTraceBrotliDecoder.setWasmBase64(' +
                JSON.stringify(wasmBase64) + ');',
            'self.onmessage=function(event){',
            ' var input=event.data;',
            ' try {',
            '  var decoded=decodeTracePayloadEnvelope(input.payload,' +
                TRACE_LIMITS.decodedBlockBytes + ',' + TRACE_LIMITS.compressedBytes + ');',
            '  self.postMessage({requestId:input.requestId,value:decoded.value});',
            ' } catch(error) {',
            '  self.postMessage({requestId:input.requestId,error:{message:' +
                'error instanceof Error?error.message:String(error)}});',
            ' }',
            '};'
        ].join('\n');
    }

    /**
     * @param {TracePayloadRepository} repository
     * @param {TracePayloadRepositoryState} state
     * @returns {TracePayloadWorkerSlot}
     */
    function createSlot(repository, state) {
        const assets = workerAssets();
        const worker = createTraceBlobWorker(workerSource(assets.source, assets.wasmBase64), undefined,
            /** @param {TracePayloadWorkerRequest} request */ (request) => ({
                requestId: request.requestId,
                value: decodePreviewPayloadEnvelope(request.payload, TRACE_LIMITS.decodedBlockBytes, TRACE_LIMITS.compressedBytes).value
            }), 'brotli');
        /** @type {TracePayloadWorkerSlot} */
        const slot = { worker, job: null };
        worker.onmessage = /** @param {MessageEvent<unknown>} event */ function(event) {
            finishSlotResponse(repository, state, slot, event.data);
        };
        worker.onerror = /** @param {ErrorEvent} event */ function(event) {
            discardSlot(state, slot);
            finishSlotError(
                state,
                slot,
                event.error instanceof Error ? event.error : new Error(event.message || 'The browser could not start or run the trace payload decoder')
            );
        };
        worker.onmessageerror = function() {
            discardSlot(state, slot);
            finishSlotError(
                state,
                slot,
                new Error('Trace payload worker returned an unreadable message')
            );
        };
        state.slots.push(slot);
        return slot;
    }

    /**
     * @param {TracePayloadRepositoryState} state
     * @param {TracePayloadWorkerSlot} slot
     */
    function discardSlot(state, slot) {
        const index = state.slots.indexOf(slot);
        if (index < 0) return;
        state.slots.splice(index, 1);
        slot.worker.terminate();
    }

    /** @returns {Error} */
    function cancellationError() {
        return Object.assign(new Error('Trace payload decode cancelled'), {
            code: 'TRACE_PAYLOAD_CANCELLED'
        });
    }

    /**
     * @param {TracePayloadDecodeJob} job
     * @returns {boolean}
     */
    function jobCurrent(job) {
        const entry = requiredEntry(job.repository, job.block);
        return entry.requestId === job.requestId && entry.load.state === 'loading';
    }

    /**
     * @template {ProjectedTilePayload} TPayload
     * @param {TracePayloadRepository} repository
     * @param {TracePayloadBlock<TPayload>} block
     * @param {TPayload} payload
     * @returns {TPayload}
     */
    function retainDecoded(repository, block, payload) {
        const state = requiredState(repository);
        if (state.retainedRawBytes + block.rawBytes > state.byteLimit) {
            throw Object.assign(
                new Error('Decoded trace payload retained raw-byte limit exceeded'),
                { code: 'TRACE_CACHE_CAPACITY' }
            );
        }
        state.retainedRawBytes += block.rawBytes;
        state.revision++;
        requiredEntry(repository, /** @type {AnyTracePayloadBlock} */ (block)).load = Object.freeze({
            state: 'decoded',
            value: payload
        });
        return payload;
    }

    /**
     * @param {TracePayloadDecodeJob} job
     * @param {unknown} wirePayload
     */
    function completeJob(job, wirePayload) {
        if (!jobCurrent(job)) return;
        try {
            const validated = validateTracePayload(
                wirePayload,
                requiredEntry(job.repository, job.block).expectation
            );
            const payload = TraceModel.projectDecodedPayload(validated);
            if (job.kind === 'plan') {
                if (payload.type !== 'plan') {
                    throw new Error('Plan rule payload decoded as text');
                }
                job.resolve(retainDecoded(job.repository, job.block, payload));
            } else {
                if (payload.type !== 'text') {
                    throw new Error('Text rule payload decoded as plan');
                }
                job.resolve(retainDecoded(job.repository, job.block, payload));
            }
        } catch (error) {
            failJob(job, error);
        }
    }

    /**
     * @param {TracePayloadDecodeJob} job
     * @param {unknown} cause
     */
    function failJob(job, cause) {
        if (!jobCurrent(job)) return;
        const error = cause instanceof Error ? cause : new Error(String(cause));
        requiredEntry(job.repository, job.block).load = Object.freeze({
            state: 'failed',
            error
        });
        job.reject(error);
    }

    /**
     * @param {TracePayloadWorkerSlot} slot
     * @returns {TracePayloadDecodeJob | null}
     */
    function takeSlotJob(slot) {
        const job = slot.job;
        if (!job) return null;
        slot.job = null;
        return job;
    }

    /**
     * @param {TracePayloadRepositoryState} state
     * @param {TracePayloadWorkerSlot} slot
     */
    function failUnreadableResponse(state, slot) {
        discardSlot(state, slot);
        const job = takeSlotJob(slot);
        if (job) failJob(job, new Error('Trace payload worker returned an unreadable message'));
        pump(job?.repository ?? null, state);
    }

    /**
     * @param {TracePayloadRepository} repository
     * @param {TracePayloadRepositoryState} state
     * @param {TracePayloadWorkerSlot} slot
     * @param {unknown} value
     */
    function finishSlotResponse(repository, state, slot, value) {
        const job = slot.job;
        if (!job) return;
        if (typeof value !== 'object' || value === null) {
            failUnreadableResponse(state, slot);
            return;
        }
        const response = /** @type {Record<string, unknown>} */ (value);
        if (!Number.isSafeInteger(response.requestId)) {
            failUnreadableResponse(state, slot);
            return;
        }
        const requestId = /** @type {number} */ (response.requestId);
        if (requestId < job.requestId) return;
        if (requestId !== job.requestId) {
            failUnreadableResponse(state, slot);
            return;
        }
        takeSlotJob(slot);
        if ('error' in response) {
            const details = response.error;
            const message = typeof details === 'object' && details !== null &&
                typeof (/** @type {Record<string, unknown>} */ (details)).message === 'string'
                ? (/** @type {{ message: string }} */ (details)).message
                : 'Trace payload worker failed';
            failJob(job, new Error(message));
        } else if ('value' in response) {
            completeJob(job, response.value);
        } else {
            failJob(job, new Error('Trace payload worker returned an unreadable message'));
        }
        pump(repository, state);
    }

    /**
     * @param {TracePayloadRepositoryState} state
     * @param {TracePayloadWorkerSlot} slot
     * @param {Error} error
     */
    function finishSlotError(state, slot, error) {
        const job = takeSlotJob(slot);
        if (!job) return;
        failJob(job, error);
        pump(job.repository, state);
    }

    /**
     * @param {TracePayloadRepository} repository
     * @param {TracePayloadRepositoryState} state
     * @returns {TracePayloadWorkerSlot | null}
     */
    function idleSlot(repository, state) {
        for (const slot of state.slots) {
            if (!slot.job) return slot;
        }
        return state.slots.length < MAX_WORKERS ? createSlot(repository, state) : null;
    }

    /**
     * @param {TracePayloadRepository | null} repository
     * @param {TracePayloadRepositoryState} state
     */
    function pump(repository, state) {
        if (!repository) return;
        while (state.queue.length) {
            /** @type {TracePayloadWorkerSlot | null} */
            let slot;
            try {
                slot = idleSlot(repository, state);
            } catch (error) {
                if (state.slots.length > 0) return;
                const jobs = state.queue.splice(0);
                for (const job of jobs) failJob(job, error);
                return;
            }
            if (!slot) return;
            const job = state.queue.shift();
            if (!job) return;
            slot.job = job;
            try {
                /** @type {TracePayloadWorkerRequest} */
                const request = {
                    requestId: job.requestId,
                    payload: job.block.envelope
                };
                slot.worker.postMessage(request);
            } catch (error) {
                discardSlot(state, slot);
                slot.job = null;
                failJob(job, error);
            }
        }
    }

    /**
     * @overload
     * @param {TracePayloadRepository} repository
     * @param {TracePayloadBlock<PlanPayload>} block
     * @returns {StartedTracePayloadLoad<PlanPayload>}
     */
    /**
     * @overload
     * @param {TracePayloadRepository} repository
     * @param {TracePayloadBlock<TextPayload>} block
     * @returns {StartedTracePayloadLoad<TextPayload>}
     */
    /**
     * @overload
     * @param {TracePayloadRepository} repository
     * @param {AnyTracePayloadBlock} block
     * @returns {import('./types/model').StartedAnyTracePayloadLoad}
     */

    /**
     * @param {TracePayloadRepository} repository
     * @param {AnyTracePayloadBlock} block
     * @returns {StartedTracePayloadLoad<ProjectedTilePayload>}
     */
    function start(repository, block) {
        const state = requiredState(repository);
        const entry = requiredEntry(repository, block);
        if (entry.load.state !== 'unloaded') {
            return entry.load;
        }
        if (state.slots.length === 0) {
            try {
                createSlot(repository, state);
            } catch (cause) {
                const error = cause instanceof Error ? cause : new Error(String(cause));
                const failed = Object.freeze(/** @type {const} */ ({ state: 'failed', error }));
                entry.load = failed;
                return failed;
            }
        }
        const requestId = state.nextRequestId++;
        if (block.kind === 'plan') {
            /** @type {Promise<PlanPayload>} */
            const promise = new Promise(function(resolve, reject) {
                state.queue.push({
                    kind: 'plan', repository, requestId, block, resolve, reject
                });
            });
            entry.load = Object.freeze({ state: 'loading', promise });
        } else {
            /** @type {Promise<TextPayload>} */
            const promise = new Promise(function(resolve, reject) {
                state.queue.push({
                    kind: 'text', repository, requestId, block, resolve, reject
                });
            });
            entry.load = Object.freeze({ state: 'loading', promise });
        }
        entry.requestId = requestId;
        // Dispatch can fail synchronously and replace entry.load. The caller
        // still owns the promise we created and must be able to observe it.
        const started = entry.load;
        pump(repository, state);
        return started;
    }

    /** @param {TracePayloadRepository} repository */
    function cancel(repository) {
        const state = requiredState(repository);
        const jobs = state.queue.splice(0);
        const activeSlots = state.slots.splice(0);
        for (const slot of activeSlots) {
            slot.worker.terminate();
            if (slot.job) jobs.push(slot.job);
            slot.job = null;
        }
        for (const job of jobs) {
            if (!jobCurrent(job)) continue;
            requiredEntry(repository, job.block).load = UNLOADED;
            job.reject(cancellationError());
        }
    }

    return Object.freeze({
        byteLimit,
        cancel,
        combine,
        create,
        createBlock,
        expectation,
        load,
        retainedRawBytes,
        revision,
        start
    });
})();

export { TracePayloads };
