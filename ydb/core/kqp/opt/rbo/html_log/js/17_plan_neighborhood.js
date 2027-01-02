import { TraceWorkerJob, TraceWorkerProtocol, createTraceWorkerProtocol } from './00_trace_worker_protocol.js';
import { traceDataGlobal } from './01_trace_data.js';
import { TracePayloads } from './01_trace_decode_repository.js';
import { TraceStore } from './02_trace_store.js';
import { createTraceBlobWorker } from './04_core_services.js';
import { PlanDiff, createPlanDiffModule } from './04_plan_diff.js';
import { currentTraceGeneration } from './12_runtime.js';
import { stabilizePlanLayout } from './17_plan_alignment.js';

/** @import { PlanDiffMatch } from './types/comparison' */
/** @import { NeighborAlignmentJob, NeighborAlignmentOptions, NeighborAlignmentRequest } from './types/graph' */
/** @import { NeighborCandidate, PlanGraphLayout } from './types/graph' */
/** @import { PlanNode, PlanRule } from './types/model' */
/** @import { TraceStoreData } from './types/runtime' */
/** @import { TraceWorkerPort, TraceWorkerRequest } from './types/services' */

/* Plain snapshots share a deterministic, bounded reference family. References
 * always use intrinsic geometry: opening a comparison or another member first
 * must not become a hidden input to the next layout. */
const NEIGHBOR_COHORT_SIZE = 8;
const NEIGHBOR_CANDIDATES = 2;
const NEIGHBOR_REFERENCE_BYTES = 64 * 1024 * 1024;
const NEIGHBOR_MATCH_TIMEOUT = 20000;
const NEIGHBOR_MATCH_OPERATION = 'match-neighbor-plan';

// Metadata indexes retain no decoded roots. Pair matches have weak keys on
// both sides, so repository eviction also releases this derived state.
/** @type {WeakMap<TraceStoreData, Map<PlanRule, readonly NeighborCandidate[]>>} */
const neighborReferences = new WeakMap();
/** @type {WeakMap<PlanNode, WeakMap<PlanNode, readonly PlanDiffMatch[]>>} */
const neighborMatches = new WeakMap();
/** @type {NeighborAlignmentJob[]} */
const neighborQueue = [];
/** @type {NeighborAlignmentJob | null} */
let activeNeighborJob = null;
let disposingNeighbors = false;

/**
 * @param {TraceStoreData} store
 * @param {PlanRule} current
 * @returns {readonly NeighborCandidate[]}
 */
function neighborCandidates(store, current) {
    let index = neighborReferences.get(store);
    if (!index) {
        index = new Map();
        /** @type {Map<string, { count: number; bytes: number; refs: NeighborCandidate[] }>} */
        const series = new Map();
        for (const { rule, ref } of store.ruleLocations) {
            if (rule.type !== 'plan') continue;
            const key = TraceStore.planSeries(store, ref);
            let plans = series.get(key);
            if (!plans || plans.count === NEIGHBOR_COHORT_SIZE) {
                series.set(key, plans = { count: 0, bytes: 0, refs: [] });
            }
            if (plans.count++ < NEIGHBOR_CANDIDATES) {
                plans.bytes += rule.payload.rawBytes;
                if (plans.bytes <= NEIGHBOR_REFERENCE_BYTES) plans.refs.push({ ref, rule });
            }
            index.set(rule, plans.refs);
        }
        neighborReferences.set(store, index);
    }
    return index.get(current) ?? [];
}

/** @returns {Error} */
function neighborCancellation(message = 'Neighbor alignment canceled') {
    return Object.assign(new Error(message), { name: 'AbortError' });
}

/**
 * @param {NeighborAlignmentJob} job
 * @returns {boolean}
 */
function neighborJobCurrent(job) {
    if (job.settled) return false;
    if (job.generation !== currentTraceGeneration()) {
        settleNeighborJob(job, neighborCancellation('Neighbor alignment belongs to an obsolete trace'));
        return false;
    }
    return true;
}

/**
 * @param {NeighborAlignmentJob} job
 * @param {PlanGraphLayout | Error} result
 */
function settleNeighborJob(job, result) {
    if (job.settled) return;
    job.settled = true;
    if (job.timer !== null) clearTimeout(job.timer);
    job.timer = null;
    job.worker?.cancel();
    job.worker = null;
    const queuedIndex = neighborQueue.indexOf(job);
    if (queuedIndex >= 0) neighborQueue.splice(queuedIndex, 1);
    if (activeNeighborJob === job) activeNeighborJob = null;
    if (result instanceof Error) job.reject(result);
    else job.resolve(result);
    startNextNeighborJob();
}

/** @returns {TraceWorkerPort} */
function createNeighborMatchWorker() {
    const source =
        'var createTraceWorkerProtocol = ' + createTraceWorkerProtocol.toString() + ';\n' +
        'var TraceWorkerProtocol = createTraceWorkerProtocol();\n' +
        'var createPlanDiffModule = ' + createPlanDiffModule.toString() + ';\n' +
        'var PlanDiff = createPlanDiffModule();\n' +
        'self.onmessage = function(ev) {\n' +
        '  var request = ev.data;\n' +
        '  try {\n' +
        '    if (request.operation !== ' + JSON.stringify(NEIGHBOR_MATCH_OPERATION) + ') throw new Error("Unsupported neighbor worker operation");\n' +
        '    var data = request.payload;\n' +
        '    var matches = PlanDiff.diff(data.a, data.b, { compareFields: [] }).matches.filter(function(match) {\n' +
        '      return match.reason === "id" || match.reason === "structure";\n' +
        '    });\n' +
        '    self.postMessage(TraceWorkerProtocol.resultForRequest(request, matches));\n' +
        '  } catch (err) { self.postMessage(TraceWorkerProtocol.errorForRequest(request, err)); }\n' +
        '};\n';
    return createTraceBlobWorker(source, traceDataGlobal(), /** @param {TraceWorkerRequest<{ a: PlanNode; b: PlanNode }>} request */ (request) => {
        const { a, b } = request.payload;
        const matches = PlanDiff.diff(a, b, { compareFields: [] }).matches.filter(
            match => match.reason === 'id' || match.reason === 'structure');
        return TraceWorkerProtocol.resultForRequest(request, matches);
    });
}

/**
 * @param {NeighborAlignmentJob} job
 * @returns {Promise<void>}
 */
async function runNeighborJob(job) {
    const { store, ref, root, layout, referenceLayout } = job.options;
    if (!neighborJobCurrent(job)) return;
    if (!PlanDiff.withinNodeCountLimit(layout.nodes.length)) {
        settleNeighborJob(job, layout);
        return;
    }
    const currentRule = TraceStore.ruleForRef(store, ref);
    if (currentRule.type !== 'plan') { settleNeighborJob(job, layout); return; }
    for (const candidate of neighborCandidates(store, currentRule)) {
        if (!neighborJobCurrent(job)) return;
        // A canonical snapshot needs no matching worker or reference layout.
        if (candidate.rule.payload === currentRule.payload) { settleNeighborJob(job, layout); return; }
        const load = TracePayloads.start(store.payloads, candidate.rule.payload);
        if (load.state === 'failed') throw load.error;
        const payload = load.state === 'decoded' ? load.value : await load.promise;
        if (!neighborJobCurrent(job)) return;
        if (payload.tree.op !== root.op) continue;
        // Do not move to a later reference when the canonical one is too large:
        // every family member must make the same canonical choice.
        if (!PlanDiff.withinNodeCountLimit(candidate.rule.nodeCount)) { settleNeighborJob(job, layout); return; }
        let matches = neighborMatches.get(payload.tree)?.get(root);
        if (!matches) {
            const worker = job.worker = TraceWorkerJob.oneShot(
                createNeighborMatchWorker(), NEIGHBOR_MATCH_OPERATION,
                { a: payload.tree, b: root }, job.generation
            );
            job.timer = setTimeout(() => settleNeighborJob(job, new Error('Neighbor matching timed out')), NEIGHBOR_MATCH_TIMEOUT);
            const result = await worker.promise;
            if (!neighborJobCurrent(job)) return;
            clearTimeout(job.timer);
            job.timer = null;
            job.worker = null;
            if (result === null) throw neighborCancellation();
            let targets = neighborMatches.get(payload.tree);
            if (!targets) neighborMatches.set(payload.tree, targets = new WeakMap());
            targets.set(root, matches = result);
        }
        // Root operators were checked above. Recreated display wrappers need
        // not match confidently when their actual descendants do.
        if (matches.length < 3 || matches.length < Math.max(candidate.rule.nodeCount, layout.nodes.length) * 0.6) {
            settleNeighborJob(job, layout);
            return;
        }
        const reference = await referenceLayout(candidate.ref, payload.tree);
        if (!neighborJobCurrent(job)) return;
        settleNeighborJob(job, stabilizePlanLayout(layout, reference, matches));
        return;
    }
    settleNeighborJob(job, layout);
}

function startNextNeighborJob() {
    if (disposingNeighbors || activeNeighborJob !== null) return;
    const job = neighborQueue.shift();
    if (!job) return;
    activeNeighborJob = job;
    void runNeighborJob(job).catch(/** @param {unknown} error */ (error) =>
        settleNeighborJob(job, error instanceof Error ? error : new Error(String(error))));
}

/**
 * @param {NeighborAlignmentOptions} options
 * @returns {NeighborAlignmentRequest}
 */
function requestNeighborAlignment(options) {
    /** @type {NeighborAlignmentJob} */
    let job;
    /** @type {Promise<PlanGraphLayout>} */
    const promise = new Promise((resolve, reject) => {
        job = { options, generation: options.store.traceGeneration, resolve, reject,
            worker: null, timer: null, settled: false };
        neighborQueue.push(job);
    });
    startNextNeighborJob();
    return { promise, cancel: () => settleNeighborJob(job, neighborCancellation()) };
}

function cancelNeighborAlignments() {
    disposingNeighbors = true;
    const pending = neighborQueue.splice(0);
    if (activeNeighborJob !== null) pending.unshift(activeNeighborJob);
    for (const job of pending) settleNeighborJob(job, neighborCancellation());
    disposingNeighbors = false;
}

export { cancelNeighborAlignments, requestNeighborAlignment };
