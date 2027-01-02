import { currentTraceGeneration } from './12_runtime.js';

/** @import { FrameSlot, FrameSlotOptions, RenderFrameDiscardReason, RenderFrameJob } from './types/runtime' */
/** @import { RenderFrameWorkOptions } from './types/runtime' */

const frame = { frameId: /** @type {number | null} */ (null), draining: false,
    jobs: /** @type {Map<string, RenderFrameJob>} */ (new Map()) };
function frameRuntime() { return frame; }

/* Generation-scoped animation-frame and timeout scheduling. */

/** @returns {number} */
function runtimeToken() {
    return currentTraceGeneration();
}

/**
 * @param {number} token
 * @returns {boolean}
 */
function runtimeTokenCurrent(token) {
    return token === currentTraceGeneration();
}

/**
 * @param {{ readonly traceGeneration: number }} job
 * @returns {boolean}
 */
function runtimeJobCurrent(job) {
    return job.traceGeneration === currentTraceGeneration();
}

/**
 * @param {FrameRequestCallback} callback
 * @returns {number}
 */
function renderFrameRequest(callback) {
    return window.requestAnimationFrame(callback);
}

/** @param {number} id */
function renderFrameCancel(id) {
    window.cancelAnimationFrame(id);
}

/**
 * @param {() => void} callback
 * @param {number} delay
 * @returns {number}
 */
function scheduleRuntimeTimeout(callback, delay) {
    const generation = currentTraceGeneration();
    return setTimeout(function() {
        if (generation !== currentTraceGeneration()) return;
        callback();
    }, delay);
}

/**
 * @param {RenderFrameJob} job
 * @param {RenderFrameDiscardReason} reason
 */
function discardRenderFrameJob(job, reason) {
    if (job.state !== 'queued') return;
    job.state = 'discarded';
    const jobs = frameRuntime().jobs;
    if (jobs.get(job.key) === job) jobs.delete(job.key);
    job.onDiscard?.(reason);
}

function runRenderFrameJobs() {
    const frame = frameRuntime();
    const jobs = Array.from(frame.jobs.values());
    frame.frameId = null;
    frame.jobs.clear();
    frame.draining = true;
    /** @type {{ readonly error: unknown } | null} */
    let firstFailure = null;
    try {
        for (const job of jobs) {
            if (job.state !== 'queued') continue;
            if (job.traceGeneration !== currentTraceGeneration()) {
                discardRenderFrameJob(job, 'stale');
                continue;
            }
            job.state = 'running';
            try {
                job.run();
            } catch (error) {
                firstFailure ??= { error };
            } finally {
                job.state = 'finished';
            }
        }
    } finally {
        frame.draining = false;
        if (frame.jobs.size > 0) scheduleRenderFrame();
    }
    if (firstFailure !== null) throw firstFailure.error;
}

function scheduleRenderFrame() {
    const frame = frameRuntime();
    if (frame.frameId !== null || frame.draining || frame.jobs.size === 0) return;
    frame.frameId = renderFrameRequest(runRenderFrameJobs);
}

/**
 * @param {string} key
 * @param {() => void} callback
 * @param {RenderFrameWorkOptions} [options]
 * @returns {RenderFrameJob}
 */
function scheduleRenderWork(
    key,
    callback,
    options = {}
) {
    const frame = frameRuntime();

    const existing = frame.jobs.get(key);
    if (existing !== undefined) {
        existing.run = callback;
        existing.traceGeneration = currentTraceGeneration();
        existing.onDiscard = options.onDiscard ?? null;
        return existing;
    }

    /** @type {RenderFrameJob} */
    const job = {
        key,
        traceGeneration: currentTraceGeneration(),
        run: callback,
        onDiscard: options.onDiscard ?? null,
        state: 'queued'
    };
    frame.jobs.set(key, job);
    scheduleRenderFrame();
    return job;
}

/** @param {RenderFrameJob} job */
function cancelRenderFrameWork(job) {
    discardRenderFrameJob(job, 'cancelled');
    const frame = frameRuntime();
    if (frame.jobs.size === 0 && !frame.draining && frame.frameId !== null) {
        renderFrameCancel(frame.frameId);
        frame.frameId = null;
    }
}

function resetRenderFrameRuntime() {
    const frame = frameRuntime();
    if (frame.frameId !== null) renderFrameCancel(frame.frameId);
    for (const job of frame.jobs.values()) discardRenderFrameJob(job, 'reset');
    frame.frameId = null;
    frame.draining = false;
    frame.jobs.clear();
}

/*
 * One owner's single outstanding frame job under a fixed key. The handle clears
 * itself when the job runs or is discarded, so owners never mirror it by hand.
 * `requeueAfterReset` suits work whose input outlives generations (host size):
 * a reset or stale discard requeues the last callback after the reset finishes,
 * never from inside its discard loop. cancel() never requeues.
 */

/**
 * @param {string} key
 * @param {FrameSlotOptions} [options]
 * @returns {FrameSlot}
 */
function createFrameSlot(key, options = {}) {
    /** @type {RenderFrameJob | null} */
    let job = null;
    let cancellations = 0;

    /** @param {() => void} run */
    function schedule(run) {
        if (job !== null) return;
        /** @type {RenderFrameJob} */
        const scheduled = scheduleRenderWork(key, function() {
            if (job === scheduled) job = null;
            run();
        }, {
            onDiscard: function(reason) {
                if (job === scheduled) job = null;
                options.onDiscard?.();
                if (reason === 'cancelled' || options.requeueAfterReset !== true) return;
                const epoch = cancellations;
                window.queueMicrotask(function() {
                    if (epoch === cancellations) schedule(run);
                });
            }
        });
        job = scheduled;
    }

    function cancel() {
        cancellations++;
        const pendingJob = job;
        job = null;
        if (pendingJob !== null) cancelRenderFrameWork(pendingJob);
    }

    return Object.freeze({ pending: () => job !== null, schedule, cancel });
}

/* A feature's transient state: read() returns the live value; reset() replaces it. */

/**
 * @template T
 * @param {() => T} createState
 * @returns {{ readonly read: () => T; readonly reset: () => void }}
 */
function createRuntimeOwner(createState) {
    let state = createState();
    return Object.freeze({
        read: /** @returns {T} */ () => state,
        reset: () => { state = createState(); }
    });
}

export {
    cancelRenderFrameWork,
    createFrameSlot,
    createRuntimeOwner,
    resetRenderFrameRuntime,
    runtimeJobCurrent,
    runtimeToken,
    runtimeTokenCurrent,
    scheduleRenderWork,
    scheduleRuntimeTimeout
};
