import { TraceWorkerJob, TraceWorkerProtocol, createTraceWorkerProtocol } from './00_trace_worker_protocol.js';
import { traceDataGlobal } from './01_trace_data.js';
import { TraceStore } from './02_trace_store.js';
import { createTraceBlobWorker } from './04_core_services.js';
import { PlanDiff, createPlanDiffModule } from './04_plan_diff.js';
import { currentTraceGeneration } from './12_runtime.js';
import { createFrameSlot } from './12_runtime_jobs.js';
import { currentTraceStore, fullscreenCurrentRule, rulesWithinDiffCountLimits } from './12_trace_access.js';
import { comparisonFieldsForStages } from './12_trace_field_preferences.js';
import { updateDiffSelectionButtonContent } from './14_rule_row_projection.js';
import { refreshVirtualRowsNow } from './14_virtual_update.js';
import { renderPendingDiffPlainTrees } from './18_rule_payload_render.js';
import { startRulePayloadForRender } from './18_rule_payloads.js';
import { rerenderActiveFullscreenDiff } from './19_fullscreen_overlay.js';
import { updateRuleDisplay } from './20_display_navigation_controls.js';
import { DiffUiRuntime, diffRuntime } from './22_diff_runtime.js';
import {
    activeDiffPairKey,
    setActiveDiffChangeIndex,
    storeActiveDiffResult,
    syncFullscreenModeWithDiff
} from './22_diff_state.js';
import { diffChangeStops } from './04_plan_changes.js';
import { renderDiffInlineTrees, revealDiffChange, updateDiffButton } from './22_diff_view_projection.js';

/** @import { PlanDiffResult } from './types/comparison' */
/** @import { PendingDiffJob, PendingDiffPayloadJob, PendingDiffWorkerJob } from './types/diff' */
/** @import { PlanDiffWorkerRequest } from './types/diff' */
/** @import { PlanPayload, RuleRef } from './types/model' */
/** @import { TraceStoreData } from './types/runtime' */
/** @import { TraceWorkerPort, TraceWorkerRequest } from './types/services' */

/* Diff payload loading, one-shot worker lifecycle, and stale-job rejection. */

const diffWorkerStartFrame = createFrameSlot('pending-diff-worker');

/**
 * @param {TraceStoreData} store
 * @param {RuleRef} ref
 * @returns {Promise<PlanPayload>}
 */
function diffPlanPayloadPromise(store, ref) {
    const rule = TraceStore.ruleForRef(store, ref);
    if (rule.type !== 'plan') throw new Error('Diff rule is not a plan rule');

    const load = startRulePayloadForRender(store, ref, rule.payload);
    switch (load.state) {
        case 'loading':
            return load.promise;
        case 'decoded':
            return Promise.resolve(load.value);
        case 'failed':
            return Promise.reject(load.error);
    }
}

const PLAN_DIFF_OPERATION = 'diff-plans';

/** @returns {TraceWorkerPort} */
function createPlanDiffWorker() {
    const source =
        'var createTraceWorkerProtocol = ' + createTraceWorkerProtocol.toString() + ';\n' +
        'var TraceWorkerProtocol = createTraceWorkerProtocol();\n' +
        'var createPlanDiffModule = ' + createPlanDiffModule.toString() + ';\n' +
        'var PlanDiff = createPlanDiffModule();\n' +
        'self.onmessage = function(ev) {\n' +
        '  var request = ev.data;\n' +
        '  try {\n' +
        '    if (request.operation !== ' + JSON.stringify(PLAN_DIFF_OPERATION) + ') throw new Error("Unsupported diff worker operation");\n' +
        '    var data = request.payload;\n' +
        '    self.postMessage(TraceWorkerProtocol.resultForRequest(request, PlanDiff.diff(data.a, data.b, { compareFields: data.compareFields, sharedIdentity: data.sharedIdentity })));\n' +
        '  } catch (err) {\n' +
        '    self.postMessage(TraceWorkerProtocol.errorForRequest(request, err));\n' +
        '  }\n' +
        '};\n';

    return createTraceBlobWorker(source, traceDataGlobal(), /** @param {TraceWorkerRequest<PlanDiffWorkerRequest>} request */ (request) => {
        const { a, b, compareFields, sharedIdentity } = request.payload;
        return TraceWorkerProtocol.resultForRequest(request, PlanDiff.diff(a, b, { compareFields, sharedIdentity }));
    });
}

/**
 * @param {PendingDiffJob | null} job
 * @returns {job is PendingDiffJob}
 */
function pendingDiffJobCurrent(job) {
    return job !== null && diffRuntime().pendingDiffJob === job &&
        job.traceGeneration === currentTraceGeneration() &&
        activeDiffPairKey() === job.pairKey;
}

/**
 * @param {PendingDiffJob} job
 * @returns {boolean}
 */
function clearCompletedPendingDiffJob(job) {
    if (!pendingDiffJobCurrent(job)) return false;
    DiffUiRuntime.setPendingJob(null);
    updateDiffSelectionButtonContent();
    return true;
}

/**
 * @param {PendingDiffJob} job
 * @param {PlanDiffResult} result
 */
function completePendingDiffJob(job, result) {
    if (!clearCompletedPendingDiffJob(job)) return;
    DiffUiRuntime.setError('');
    storeActiveDiffResult(job.pairKey, result);
    const index = (job.initialChange ?? 0) - 1;
    const stop = index >= 0 ? diffChangeStops(result)[index] : undefined;
    if (stop) setActiveDiffChangeIndex(index);
    if (syncFullscreenModeWithDiff()) {
        const fullscreenRef = fullscreenCurrentRule();
        if (fullscreenRef) {
            updateRuleDisplay(fullscreenRef.si, fullscreenRef.gi, fullscreenRef.ri);
            refreshVirtualRowsNow();
        }
    }
    renderDiffInlineTrees(result);
    rerenderActiveFullscreenDiff();
    if (stop) revealDiffChange(stop);
    updateDiffButton();
}

/**
 * @param {PendingDiffJob} job
 * @param {string} message
 */
function failPendingDiffJob(job, message) {
    if (!clearCompletedPendingDiffJob(job)) return;
    DiffUiRuntime.setError('Diff unavailable: ' + message);
    renderPendingDiffPlainTrees();
    rerenderActiveFullscreenDiff();
    updateDiffButton();
}

/** @param {PendingDiffWorkerJob} job */
function startPendingDiffWorker(job) {
    if (!pendingDiffJobCurrent(job)) return;

    /** @type {TraceWorkerPort} */
    let worker;
    try {
        worker = createPlanDiffWorker();
    } catch (error) {
        failPendingDiffJob(
            job,
            error instanceof Error ? error.message : String(error)
        );
        return;
    }

    job.workerJob = TraceWorkerJob.oneShot(
        worker,
        PLAN_DIFF_OPERATION,
        {
            a: job.planA,
            b: job.planB,
            sharedIdentity: job.sharedIdentity,
            compareFields: job.compareFields
        },
        job.traceGeneration
    );
    job.workerJob.promise.then(/** @param {PlanDiffResult | null} result */ function(result) {
        if (result === null || !pendingDiffJobCurrent(job)) return;
        completePendingDiffJob(job, result);
    }, /** @param {unknown} error */ function(error) {
        if (!pendingDiffJobCurrent(job)) return;
        failPendingDiffJob(
            job,
            error instanceof Error ? error.message : String(error)
        );
    });
}

/** @returns {boolean} */
function cancelPendingDiffJob() {
    const runtime = diffRuntime();
    const job = runtime.pendingDiffJob;
    if (job === null) return false;

    DiffUiRuntime.setPendingJob(null);
    if (job.phase === 'worker') {
        diffWorkerStartFrame.cancel();
        if (job.workerJob) job.workerJob.cancel();
    }
    updateDiffSelectionButtonContent();
    return true;
}

/**
 * @param {PendingDiffPayloadJob} payloadJob
 * @param {PlanPayload} payloadA
 * @param {PlanPayload} payloadB
 */
function startPendingDiffWorkerPhase(payloadJob, payloadA, payloadB) {
    if (!pendingDiffJobCurrent(payloadJob)) return;

    /** @type {PendingDiffWorkerJob} */
    const workerJob = {
        phase: 'worker',
        initialChange: payloadJob.initialChange,
        pairKey: payloadJob.pairKey,
        traceGeneration: payloadJob.traceGeneration,
        planA: payloadA.tree,
        planB: payloadB.tree,
        sharedIdentity: payloadJob.sharedIdentity,
        compareFields: payloadJob.compareFields,
        workerJob: null
    };
    DiffUiRuntime.setPendingJob(workerJob);
    diffWorkerStartFrame.schedule(function() {
        if (pendingDiffJobCurrent(workerJob)) startPendingDiffWorker(workerJob);
    });
}

/**
 * @param {string} pairKey
 * @param {number} [initialChange]
 */
function beginPendingDiffJob(pairKey, initialChange) {
    cancelPendingDiffJob();
    const runtime = diffRuntime();
    const a = runtime.diffA;
    const b = runtime.diffB;
    if (a === null || b === null) {
        throw new Error('Cannot start a diff without both selected rules');
    }
    if (!rulesWithinDiffCountLimits(a, b)) {
        throw new Error('Cannot start a plan diff outside the count limits');
    }
    DiffUiRuntime.setError('');

    const store = currentTraceStore();
    const left = TraceStore.ruleForRef(store, a);
    const right = TraceStore.ruleForRef(store, b);
    /** @type {PendingDiffPayloadJob} */
    const job = {
        sharedIdentity: store.stages[a.si].sourceTraceId === store.stages[b.si].sourceTraceId &&
            left.type === 'plan' && right.type === 'plan' && left.series === right.series,
        phase: 'payloads',
        initialChange,
        pairKey,
        traceGeneration: currentTraceGeneration(),
        compareFields: comparisonFieldsForStages(a.si, b.si)
    };
    DiffUiRuntime.setPendingJob(job);
    updateDiffSelectionButtonContent();

    Promise.all([
        diffPlanPayloadPromise(store, a),
        diffPlanPayloadPromise(store, b)
    ]).then(/** @param {[PlanPayload, PlanPayload]} payloads */ function(payloads) {
        startPendingDiffWorkerPhase(job, payloads[0], payloads[1]);
    }, /** @param {unknown} error */ function(error) {
        if (!pendingDiffJobCurrent(job)) return;
        failPendingDiffJob(
            job,
            error instanceof Error ? error.message : String(error)
        );
    });
}

export { beginPendingDiffJob, cancelPendingDiffJob };
