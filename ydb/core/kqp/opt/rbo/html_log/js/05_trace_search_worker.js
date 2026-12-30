import { TraceWorkerJob, TraceWorkerProtocol, createTraceWorkerProtocol } from './00_trace_worker_protocol.js';
import {
    TRACE_LIMITS,
    decodePreviewPayloadEnvelope,
    decodeTracePayloadEnvelope,
    optimizerTraceBrotliDecoder,
    traceDataGlobal
} from './01_trace_data.js';
import { TracePayloads } from './01_trace_decode_repository.js';
import { validateTracePayload } from './01_trace_decode.js';
import { TraceSearch, createTraceBlobWorker, createTraceSearchIndexer } from './04_core_services.js';

/** @import { RuleRef, WirePlanNode } from './types/model' */
/** @import { TraceStoreData } from './types/runtime' */
/** @import { SearchBatch, SearchableEntry, TraceGlobalSearchEntry } from './types/services' */
/** @import { TraceGlobalSearchRequest, TraceGlobalSearchSummary, TraceWorkerOneShotJob } from './types/services' */
/** @import { TraceWorkerRequest } from './types/services' */

const TraceSearchWorker = (function() {
    // The store is replaced on reload, query selection and column-name change.
    // Keep only searchable strings, never decoded plans or hidden metadata.
    /** @type {WeakMap<TraceStoreData, SearchableEntry[]>} */
    const indexes = new WeakMap();
    const INDEX_BUDGET = 8 * 1024 * 1024;
    const BUILD_GLOBAL_SUMMARY_OPERATION = 'build-global-search-summary';

    /** @returns {{ source: string; wasmBase64: string }} */
    function searchWorkerDecoderAssets() {
        return {
            source: optimizerTraceBrotliDecoder.workerSource,
            wasmBase64: optimizerTraceBrotliDecoder.wasmBase64
        };
    }

    /**
     * @param {TraceGlobalSearchEntry[]} entries
     * @param {number} byteLimit
     * @returns {TraceGlobalSearchEntry[][]}
     */
    function searchBatches(entries, byteLimit) {
        /** @type {TraceGlobalSearchEntry[][]} */
        const batches = [[]];
        let batchBytes = 0;
        let totalBytes = 0;
        for (const entry of entries) {
            const bytes = 'envelope' in entry ? Math.max(entry.envelope.rawBytes, entry.expectation.projectedBytes ?? 0) : 0;
            totalBytes += bytes;
            if (totalBytes > byteLimit || bytes > TRACE_LIMITS.documentRawPayloadBytes) {
                throw new Error('Global search payload byte limit exceeded');
            }
            if (batchBytes + bytes > TRACE_LIMITS.documentRawPayloadBytes) {
                batches.push([]);
                batchBytes = 0;
            }
            batches[batches.length - 1].push(entry);
            batchBytes += bytes;
        }
        return batches;
    }

    /**
     * @param {number} remaining
     * @returns {SearchBatch}
     */
    function beginBatch(remaining) {
        return { totalCount: 0, targets: [], remaining, index: remaining ? [] : undefined };
    }

    // Shared by native workers and sandboxed previews. Keep label boundaries
    // intact, including for Unicode normalization and repeated occurrences.

    /**
     * @param {TraceGlobalSearchEntry} entry
     * @param {string} query
     * @param {SearchBatch} batch
     * @param {typeof decodeTracePayloadEnvelope} decode
     */
    function scanEntry(entry, query, batch, decode) {
        const nameCount = TraceSearch.countOccurrences(entry.title, query);
        batch.totalCount += nameCount;
        if (batch.index) {
            batch.remaining -= 160 + entry.title.length * 2;
            if (batch.remaining < 0) batch.index = undefined;
        }
        if (entry.kind === 'stage') {
            if (nameCount) batch.targets.push({ type: 'stage', si: entry.si, field: 'stage', count: nameCount });
            batch.index?.push(entry);
            return;
        }
        const { si, gi, ri, title } = entry;
        if (nameCount) batch.targets.push({ type: 'rule', si, gi, ri, field: 'name', count: nameCount });
        let count = 0;
        if (entry.kind === 'indexed-rule') {
            for (const label of entry.labels) count += TraceSearch.countOccurrences(label, query);
        } else {
            /** @type {string[]} */
            const labels = [];
            const visit = /** @param {string} label */ (label) => {
                count += TraceSearch.countOccurrences(label, query);
                if (batch.index) {
                    // Include per-string overhead so a tree of tiny labels is bounded too.
                    batch.remaining -= 40 + label.length * 2;
                    if (batch.remaining >= 0) labels.push(label);
                    else batch.index = undefined;
                }
            };
            const decoded = decode(entry.envelope, TRACE_LIMITS.decodedBlockBytes, TRACE_LIMITS.compressedBytes);
            const payload = validateTracePayload(decoded.value, entry.expectation, true);
            if (entry.kind === 'text-rule') {
                if (payload.text === undefined) throw new Error('Expected a text payload');
                visit(payload.text);
            } else {
                if (payload.tree === undefined) throw new Error('Expected a plan payload');
                /** @type {WirePlanNode[]} */
                const stack = [payload.tree];
                while (stack.length) {
                    const node = stack[stack.length - 1];
                    stack.length--;
                    visit(node.label);
                    for (let i = node.children.length - 1; i >= 0; i--) {
                        const child = node.children[i];
                        if (!('ref' in child)) stack.push(child);
                    }
                }
            }
            batch.index?.push({ kind: 'indexed-rule', title, si, gi, ri, labels });
        }
        batch.totalCount += count;
        if (count) batch.targets.push({ type: 'rule', si, gi, ri, field: 'label', count });
    }

    /**
     * @param {TraceWorkerRequest<TraceGlobalSearchRequest>} request
     * @param {() => boolean} stopped
     */
    async function previewSummary(request, stopped) {
        const result = beginBatch(request.payload.indexBudget);
        let lastYield = performance.now();
        for (const entry of request.payload.entries) {
            if (performance.now() - lastYield >= 12) {
                await /** @type {Promise<void>} */ (new Promise(resolve => setTimeout(resolve, 0)));
                if (stopped()) break;
                lastYield = performance.now();
            }
            scanEntry(entry, request.payload.query, result, decodePreviewPayloadEnvelope);
        }
        return TraceWorkerProtocol.resultForRequest(request, result);
    }

    /** @returns {string} */
    function workerSource() {
        const assets = searchWorkerDecoderAssets();
        return [
            'var createTraceWorkerProtocol = ' + createTraceWorkerProtocol.toString() + ';',
            'var TraceWorkerProtocol = createTraceWorkerProtocol();',
            'var TRACE_LIMITS = ' + JSON.stringify(TRACE_LIMITS) + ';',
            'var traceDataGlobal = function() { return self; };',
            'var decodeTracePayloadEnvelope = ' + decodeTracePayloadEnvelope.toString() + ';',
            'var validateTracePayload = ' + validateTracePayload.toString() + ';',
            assets.source,
            'var optimizerTraceBrotliDecoder = self.OptimizerTraceBrotliDecoder;',
            'self.OptimizerTraceBrotliDecoder.setWasmBase64(' +
                JSON.stringify(assets.wasmBase64) + ');',
            'var createTraceSearchIndexer = ' + createTraceSearchIndexer.toString() + ';',
            'var TraceSearch = createTraceSearchIndexer();',
            'var beginBatch = ' + beginBatch.toString() + ';',
            'var scanEntry = ' + scanEntry.toString() + ';',
            'self.onmessage = function(event) {',
            '  var request = event.data;',
            '  try {',
            '    var result = beginBatch(request.payload.indexBudget);',
            '    for (var entry of request.payload.entries) {',
            '      scanEntry(entry, request.payload.query, result, decodeTracePayloadEnvelope);',
            '    }',
            '    self.postMessage(TraceWorkerProtocol.resultForRequest(request, result));',
            '  } catch (error) {',
            '    self.postMessage(TraceWorkerProtocol.errorForRequest(request, error));',
            '  }',
            '};',
            ''
        ].join('\n');
    }

    /**
     * @param {TraceStoreData} store
     * @param {(ref: RuleRef) => boolean} [showText]
     * @returns {TraceGlobalSearchEntry[]}
     */
    function orderedEntries(store, showText) {
        /** @type {TraceGlobalSearchEntry[]} */
        const entries = [];

        for (let si = 0; si < store.stages.length; si++) {
            const stage = store.stages[si];
            entries.push({ kind: 'stage', si, title: stage.name });
            for (let gi = 0; gi < stage.groups.length; gi++) {
                const group = stage.groups[gi];
                for (let ri = 0; ri < group.rules.length; ri++) {
                    const rule = group.rules[ri];
                    const location = {
                        si,
                        gi,
                        ri,
                        title: rule.title,
                        envelope: rule.payload.envelope,
                        expectation: TracePayloads.expectation(store.payloads, rule.payload)
                    };
                    const text = rule.type === 'text' || (rule.features.text && showText?.(location));
                    entries.push({ kind: text ? 'text-rule' : 'plan-rule', ...location });
                }
            }
        }
        return entries;
    }

    /**
     * @param {TraceStoreData} store
     * @param {string} query
     * @param {(ref: RuleRef) => boolean} [showText]
     * @returns {TraceWorkerOneShotJob<TraceGlobalSearchSummary>}
     */
    function buildGlobalSummary(store, query, showText) {
        const cached = indexes.get(store);
        const batches = cached ? [cached] : searchBatches(orderedEntries(store, showText), TracePayloads.byteLimit(store.payloads));
        const indexBudget = !cached && batches.length === 1 ? INDEX_BUDGET : 0;

        /**
         * @param {TraceGlobalSearchEntry[]} entries
         * @returns {TraceWorkerOneShotJob<SearchBatch>}
         */
        function start(entries) {
            const worker = createTraceBlobWorker(workerSource(), traceDataGlobal(), previewSummary, 'brotli');
            return TraceWorkerJob.oneShot(
                worker, BUILD_GLOBAL_SUMMARY_OPERATION, { entries, query, indexBudget }, store.traceGeneration
            );
        }

        let job = start(batches[0]);
        let cancelled = false;
        /** @returns {Promise<TraceGlobalSearchSummary | null>} */
        async function collect() {
            /** @type {TraceGlobalSearchSummary} */
            const summary = { totalCount: 0, targets: [] };
            for (let i = 0; i < batches.length; i++) {
                if (i > 0) job = start(batches[i]);
                const part = await job.promise;
                if (!part || cancelled) return null;
                if (part.index && part.index.length === batches[i].length) indexes.set(store, part.index);
                summary.totalCount += part.totalCount;
                for (const target of part.targets) summary.targets.push(target);
            }
            return summary;
        }
        return { promise: collect(), cancel() { cancelled = true; job.cancel(); } };
    }

    return { buildGlobalSummary, invalidate: /** @param {TraceStoreData} store */ (store) => indexes.delete(store) };
})();

export { TraceSearchWorker };
