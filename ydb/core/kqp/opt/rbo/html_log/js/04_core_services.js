import { traceDataGlobal } from './01_trace_data.js';

/** @import { RuleRef } from './types/model' */
/** @import { TraceLayoutSnapshot } from './types/runtime' */
/** @import { PreviewOperation, TraceBrowserStorageName, TraceDiffCloseOutcome } from './types/services' */
/** @import { TraceDiffExitOutcome, TraceDiffSelectOutcome, TraceDiffSelection } from './types/services' */
/** @import { TraceDiffSession, TraceDiffSide, TraceSearchIndexer, TraceSearchRange } from './types/services' */
/** @import { TraceViewportState, TraceWorkerHost, TraceWorkerPort } from './types/services' */

/**
 * @param {TraceBrowserStorageName} name
 * @returns {Storage | null}
 */
function traceBrowserStorage(name) {
    try {
        return window[name];
    } catch {
        // Storage access can be denied for local files or restricted contexts.
        return null;
    }
}

/**
 * @param {Storage | null} storage
 * @param {string} key
 * @returns {string | null}
 */
function traceStorageGet(storage, key) {
    if (storage === null) return null;
    try {
        return storage.getItem(key);
    } catch {
        return null;
    }
}

/**
 * @param {Storage | null} storage
 * @param {string} key
 * @param {string} value
 */
function traceStorageSet(storage, key, value) {
    if (storage === null) return;
    try {
        storage.setItem(key, value);
    } catch {
        // Persistence is optional when browser storage is unavailable.
    }
}

/**
 * @param {Element | null | undefined} element
 * @param {number | null | undefined} pointerId
 */
function trySetPointerCapture(element, pointerId) {
    if (element === null || element === undefined ||
            pointerId === null || pointerId === undefined) return;
    try {
        element.setPointerCapture(pointerId);
    } catch {
        // The pointer may already have ended; document/window listeners continue the gesture.
    }
}

/**
 * @param {Element | null | undefined} element
 * @param {number | null | undefined} pointerId
 */
function tryReleasePointerCapture(element, pointerId) {
    if (element === null || element === undefined ||
            pointerId === null || pointerId === undefined) return;
    try {
        element.releasePointerCapture(pointerId);
    } catch {
        // Releasing an ended or transferred pointer is harmless.
    }
}

/**
 * @template T
 * @param {PreviewOperation<T>} run
 * @returns {TraceWorkerPort}
 */
function previewPort(run) {
    let stopped = false;
    /** @type {ReturnType<typeof setTimeout>} */
    let timer;
    /** @type {TraceWorkerPort} */
    const port = {
        onmessage: null, onerror: null, onmessageerror: null,
        /** @param {T} request */
        postMessage(request) {
            timer = setTimeout(() => {
                void Promise.resolve().then(() => run(request, () => stopped)).then(value => {
                    if (!stopped) port.onmessage?.(new MessageEvent('message', { data: value }));
                }, /** @param {unknown} error */ (error) => {
                    if (!stopped) port.onerror?.(new ErrorEvent('error', { error, message: String(error) }));
                });
            }, 0);
        },
        terminate() { stopped = true; clearTimeout(timer); }
    };
    return port;
}

let blobWorkersBlocked = false;
let workerWasmBlocked = false;

// Workers and the document can have different WebAssembly permissions.
// Probe the empty module in the decoder's own context, before any requests.
const noWasm = 'trace-decoder-unavailable';
const decoderProbe = 'try { new WebAssembly.Instance(new WebAssembly.Module(new Uint8Array([0,97,115,109,1,0,0,0]))); }' +
    ' catch { self.postMessage(' + JSON.stringify(noWasm) + '); self.close(); }\n';

// Each worker has at most one outstanding request. Some browsers report a
// refused blob asynchronously, with no script location or exception. Retain
// only the first request until startup succeeds. Never retry a task error.

/**
 * @template T
 * @param {TraceWorkerPort} worker
 * @param {PreviewOperation<T>} run
 * @returns {TraceWorkerPort}
 */
function withStartupFallback(worker, run) {
    /** @type {TraceWorkerPort | undefined} */
    let active = worker;
    let started = false;
    /** @type {T | undefined} */
    let pending;
    /** @type {TraceWorkerPort} */
    const port = {
        onmessage: null, onerror: null, onmessageerror: null,
        /** @param {T} request */
        postMessage(request) {
            if (!active) return;
            if (!started) pending = request;
            active.postMessage(request);
        },
        terminate() {
            pending = undefined;
            const previous = active;
            active = undefined;
            previous?.terminate();
        }
    };
    function usePreview() {
        const request = pending;
        port.terminate();
        started = true;
        active = previewPort(run);
        active.onmessage = e => port.onmessage?.(e);
        active.onerror = e => port.onerror?.(e);
        if (request !== undefined) active.postMessage(request);
    }
    worker.onmessage = event => {
        if (active !== worker) return;
        if (!started && event.data === noWasm) {
            workerWasmBlocked = true;
            usePreview();
            return;
        }
        started = true;
        pending = undefined;
        port.onmessage?.(event);
    };
    worker.onmessageerror = event => {
        if (active === worker) port.onmessageerror?.(event);
    };
    worker.onerror = event => {
        if (active !== worker) return;
        if (started || event.error || event.lineno || event.message) return port.onerror?.(event);
        event.preventDefault();
        blobWorkersBlocked = true;
        usePreview();
    };
    return port;
}

// Sandboxed previews can have an HTTP URL or inherit the same restrictions
// through about:srcdoc. A file opened directly can also have an opaque origin
// but supports workers, so keep its decoding and layout off the UI thread.

/**
 * @template TRequest
 * @param {string} source
 * @param {TraceWorkerHost} [host]
 * @param {PreviewOperation<TRequest>} [preview]
 * @param {'brotli'} [decoder]
 * @returns {TraceWorkerPort}
 */
function createTraceBlobWorker(
    source,
    host = traceDataGlobal(),
    preview,
    decoder
) {
    if (preview && (blobWorkersBlocked || typeof host.Worker !== 'function' ||
        globalThis.origin === 'null' && globalThis.location.protocol !== 'file:' ||
        decoder && workerWasmBlocked)) {
        return previewPort(preview);
    }
    const url = host.URL.createObjectURL(
        new host.Blob(decoder && preview ? [decoderProbe, source] : [source], { type: 'text/javascript' })
    );
    // WebKit can fetch the script after the constructor returns. Tie its URL
    // to the worker lifetime, including jobs cancelled before the first reply.
    class TraceBlobWorker extends host.Worker {
        terminate() {
            try { super.terminate(); } finally { host.URL.revokeObjectURL(url); }
        }
    }
    try {
        const worker = new TraceBlobWorker(url);
        return preview ? withStartupFallback(worker, preview) : worker;
    } catch (error) {
        host.URL.revokeObjectURL(url);
        if (preview && error instanceof Error && error.name === 'SecurityError') {
            blobWorkersBlocked = true;
            return previewPort(preview);
        }
        throw error;
    }
}

/** @returns {TraceSearchIndexer} */
function createTraceSearchIndexer() {
    // Fold whole strings in the engine. Only walk source clusters when
    // normalization can change offsets or a hit can split a cluster.
    const CLUSTER = /[\x00-\x7f]+(?![\p{M}\u1161-\u1175\u11a8-\u11c2])|[^\p{M}\u1161-\u1175\u11a8-\u11c2][\p{M}\u1161-\u1175\u11a8-\u11c2]*|[\p{M}\u1161-\u1175\u11a8-\u11c2]+/gu;

    /**
     * @param {string} text
     * @returns {string}
     */
    function fold(text) {
        if (/^[\0-\x7f]*$/.test(text)) return text.toLowerCase();
        return text.normalize('NFC').toLowerCase().replace(/\u03c2/g, '\u03c3');
    }

    /**
     * @param {string} text
     * @param {string} query
     * @param {((start: number, end: number) => void) | null} visit
     * @returns {number}
     */
    function scan(text, query, visit) {
        const needle = fold(query);
        if (!needle.length) return 0;
        const haystack = fold(text);
        // Ranges arrive in order, so one forward cursor suffices even for
        // repeated hits inside one expansion. ASCII runs map one-to-one.
        const clusters = haystack.length !== text.length ||
            /[\p{M}\u0130\u1161-\u1175\u11a8-\u11c2\u{10000}-\u{10ffff}]/u.test(text)
            ? text.matchAll(CLUSTER) : null;
        let source = 0, length = 0, left = 0, right = 0, linear = false;

        /**
         * @param {number} index
         * @param {boolean} end
         * @returns {number}
         */
        function original(index, end) {
            if (clusters === null) return index + Number(end);
            while (index >= right) {
                const cluster = clusters.next().value;
                if (!cluster) throw new Error('Invalid search normalization range');
                source = cluster.index;
                length = cluster[0].length;
                left = right;
                linear = /^[\x00-\x7f]+$/.test(cluster[0]);
                right += linear ? length : fold(cluster[0]).length;
            }
            return source + (linear ? index - left + Number(end) : end ? length : 0);
        }
        let count = 0, offset = 0, previousEnd = 0;
        while (offset < haystack.length) {
            const index = haystack.indexOf(needle, offset);
            if (index < 0) break;
            offset = index + needle.length;
            const start = visit ? original(index, false) : 0;
            const end = original(offset - 1, true);
            if (end <= previousEnd) continue;
            visit?.(Math.max(previousEnd, start), end);
            previousEnd = end;
            count++;
        }
        return count;
    }

    /**
     * @param {string} text
     * @param {string} query
     * @returns {TraceSearchRange[]}
     */
    function matchRanges(text, query) {
        /** @type {TraceSearchRange[]} */
        const ranges = [];
        scan(text, query, (start, end) => ranges.push({ start, end }));
        return ranges;
    }

    /**
     * @param {string} text
     * @param {string} query
     * @returns {Uint32Array}
     */
    function packedRanges(text, query) {
        let offsets = new Uint32Array(128), length = 0;
        scan(text, query, (start, end) => {
            if (length === offsets.length) {
                const grown = new Uint32Array(offsets.length * 2);
                grown.set(offsets);
                offsets = grown;
            }
            offsets[length++] = start;
            offsets[length++] = end;
        });
        return offsets.subarray(0, length);
    }

    /**
     * @param {string} text
     * @param {string} query
     * @returns {number}
     */
    function countOccurrences(text, query) {
        return scan(text, query, null);
    }

    return { countOccurrences, matchRanges, packedRanges };
}

const TraceSearch = createTraceSearchIndexer();

const TraceDiffState = (function() {
    /**
     * @param {RuleRef | null} [a]
     * @param {RuleRef | null} [b]
     * @returns {TraceDiffSession}
     */
    function selecting(a = null, b = null) {
        return { kind: 'selecting', a, b, savedState: null, savedViewport: null };
    }

    /**
     * @param {TraceDiffSession} session
     * @returns {TraceDiffSession}
     */
    function cloneSession(session) {
        return { ...session };
    }

    /**
     * @param {TraceDiffSide} side
     * @returns {TraceDiffSide}
     */
    function oppositeSide(side) {
        return side === 'a' ? 'b' : 'a';
    }

    /**
     * @param {TraceDiffSession} session
     * @param {TraceDiffSide} side
     * @param {RuleRef} ref
     * @returns {TraceDiffSelectOutcome}
     */
    function selectSide(
        session, side, ref
    ) {
        const current = session[side];
        if (current !== null &&
                current.si === ref.si && current.gi === ref.gi && current.ri === ref.ri) {
            if (session.kind === 'active') {
                return { action: 'exit-keep-other', keepWhich: oppositeSide(side), session };
            }
            return { action: 'deselect', clearWhich: side,
                session: clearSelection(session, side).session };
        }
        const next = side === 'a' ? { ...session, a: ref } : { ...session, b: ref };
        return { action: 'select', clearWhich: side,
            shouldShowInline: next.a !== null && next.b !== null, session: next };
    }

    /* Replace both endpoints at once; an active comparison keeps its restore point. */

    /**
     * @param {TraceDiffSession} session
     * @param {RuleRef} a
     * @param {RuleRef} b
     * @returns {TraceDiffSession}
     */
    function selectPair(session, a, b) {
        return { ...session, a, b };
    }

    /**
     * @param {TraceDiffSession} session
     * @param {TraceDiffSelection} which
     * @returns {TraceDiffCloseOutcome}
     */
    function clearSelection(
        session, which
    ) {
        return {
            session: selecting(which === 'b' ? session.a : null, which === 'a' ? session.b : null),
            restoreState: session.savedState,
            restoreViewport: session.savedViewport
        };
    }

    /**
     * @param {TraceDiffSession} session
     * @returns {TraceDiffCloseOutcome}
     */
    function closeSession(session) {
        return clearSelection(session, 'both');
    }

    /**
     * @param {TraceDiffSession} session
     * @param {TraceDiffSide} keepWhich
     * @returns {TraceDiffExitOutcome}
     */
    function exitKeepOther(
        session, keepWhich
    ) {
        const clearWhich = oppositeSide(keepWhich);
        return { ...clearSelection(session, clearWhich), clearWhich };
    }

    /**
     * @param {TraceDiffSession} session
     * @param {TraceLayoutSnapshot | null} savedState
     * @param {TraceViewportState | null} savedViewport
     * @returns {{ readonly session: TraceDiffSession }}
     */
    function beginInline(session, savedState, savedViewport) {
        if (session.kind === 'active') return { session };
        if (session.a === null || session.b === null ||
                savedState === null || savedViewport === null) {
            throw new Error('Inline diff requires two endpoints and a complete restore point');
        }
        return { session: { kind: 'active', a: session.a, b: session.b,
            savedState, savedViewport } };
    }

    return { empty: selecting, beginInline, clearSelection, closeSession,
        cloneSession, exitKeepOther, selectPair, selectSide };
})();

// Move only this scrollport. If the target is clipped, leave a little of
// the surrounding expression visible without crawling to each next letter.

/**
 * @param {HTMLElement} pane
 * @param {number} start
 * @param {number} width
 */
function revealInlineRange(pane, start, width) {
    const left = pane.getBoundingClientRect().left + pane.clientLeft;
    const available = pane.clientWidth;
    const right = left + available;
    const end = start + Math.min(width, available);
    if (start >= left - 1 && end <= right + 1) return;
    const inset = Math.min(128, available * 0.26, Math.max(0, available - width) / 2);
    pane.scrollLeft += start < left ? start - left - inset : end - right + inset;
}

/**
 * @param {string} text
 * @returns {string}
 */
function htmlEscape(text) {
    return text
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;')
        .replace(/'/g, '&#39;');
}

export {
    TraceDiffState,
    TraceSearch,
    createTraceBlobWorker,
    createTraceSearchIndexer,
    htmlEscape,
    revealInlineRange,
    traceBrowserStorage,
    traceStorageGet,
    traceStorageSet,
    tryReleasePointerCapture,
    trySetPointerCapture
};
