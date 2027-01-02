import { TraceDocuments } from './01_trace_document.js';
import { activeTraceRuntime, mountRuntime, setMountRuntime, unloadActiveTraceRuntime } from './12_runtime.js';
import { fullscreenCurrentRule, isFullscreenOpen } from './12_trace_access.js';
import {
    activeTraceIds,
    archiveTraceSelection,
    installTraceRuntime,
    prepareTraceRuntime,
    restoreTraceRuntime,
    saveActiveTraceSelectionToSession,
    traceSelectionForIds
} from './12_trace_selection.js';
import { ViewSessionStore } from './12_view_sessions.js';
import { clearOptimizerTraceAppShell } from './16_html_shell.js';
import { setFullscreenFocus } from './18_rule_ui_fullscreen.js';
import { diffRuntime } from './22_diff_runtime.js';
import { activeDiffPairKey, isFullscreenDiff, setActiveDiffChangeIndex, setDiffPresentation } from './22_diff_state.js';
import { preserveFullscreenInfoScroll, syncFullscreenOverlay } from './19_fullscreen_overlay.js';
import {
    TraceSessions,
    openInitialTraceRule,
    renderLoadedTrace,
    resetTraceDocumentState,
    resetTraceSwitchRuntime,
    restoreTraceDocumentState,
    restoreTraceSessionAfterRender,
    restoreTraceSessionBeforeRender,
    saveActiveTraceSession,
    traceSessionForActiveTrace
} from './27_runtime_reset.js';

/** @import { ColumnNameMode, PreparedTraceDocument, RuleHandle, TraceDocument, TraceId } from './types/model' */
/** @import { TraceRule } from './types/model' */
/** @import { MutableTraceSelection, PreparedTraceReload, TraceDocumentStateCheckpoint } from './types/runtime' */
/** @import { TraceIdentitySelection, TraceReloadOptions, TraceReloadStatePolicy } from './types/runtime' */
/** @import { TraceSession, ViewSessionIdentityIndex } from './types/runtime' */

/* Atomic replacement of the document, model, and mounted projection. */

const TraceReload = (function() {
    /**
     * @param {TraceDocument} root
     * @returns {ViewSessionIdentityIndex}
     */
    function sessionIdentityIndex(root) {
        /** @type {Set<TraceId>} */
        const traces = new Set();
        /** @type {Map<RuleHandle, TraceRule['type']>} */
        const ruleKinds = new Map();
        for (const trace of root.traces) {
            traces.add(trace.id);
            for (const stage of trace.stages) {
                for (const group of stage.groups) {
                    for (const rule of group.rules) ruleKinds.set(rule.handle, rule.type);
                }
            }
        }
        return { traces, ruleKinds };
    }

    /**
     * @param {unknown} options
     * @returns {TraceReloadStatePolicy}
     */
    function statePolicy(options) {
        if (options !== undefined &&
                (typeof options !== 'object' || options === null || Array.isArray(options))) {
            throw new Error('Trace reload options must be an object');
        }
        if (options !== undefined) {
            for (const key of Reflect.ownKeys(options)) {
                if (key !== 'state') {
                    throw new Error('Unknown trace reload option: ' + String(key));
                }
            }
        }
        const policy = options === undefined
            ? 'preserve'
            : (/** @type {{ readonly state?: unknown }} */ (options)).state ?? 'preserve';
        if (policy !== 'preserve' && policy !== 'reset') {
            throw new Error('Unknown trace reload state policy: ' + String(policy));
        }
        return policy;
    }

    /**
     * @param {TraceIdentitySelection} left
     * @param {TraceIdentitySelection} right
     * @returns {boolean}
     */
    function sameTraceIds(left, right) {
        return left.length === right.length && left.every(function(id, index) {
            return id === right[index];
        });
    }

    /**
     * @param {PreparedTraceDocument} replacementDocument
     * @param {TraceReloadOptions | undefined} options
     * @param {MutableTraceSelection} [selection]
     * @returns {PreparedTraceReload}
     */
    function prepare(replacementDocument, options, selection) {
        const preserveState = statePolicy(options) === 'preserve';
        const previousDocument = TraceDocuments.checkpoint();
        const previousRuntime = activeTraceRuntime();
        const traceIds = activeTraceIds();
        const replacementSelection = selection ?? traceSelectionForIds(
            traceIds,
            replacementDocument.root.traces
        ) ?? [0];

        return {
            previousDocument,
            previousRuntime,
            replacementDocument,
            replacementRuntime: prepareTraceRuntime(
                replacementDocument,
                replacementSelection
            ),
            replacementSelection,
            mount: mountRuntime(),
            preserveState
        };
    }

    function restoreMountedProjection() {
        const session = traceSessionForActiveTrace();
        restoreTraceSessionBeforeRender(session);
        renderLoadedTrace(session === null ? 'reset-scroll' : 'restore-session');
        restoreTraceSessionAfterRender(session);
        if (isFullscreenOpen()) {
            document.body.classList.add('fullscreen-active');
            syncFullscreenOverlay();
        }
    }

    /**
     * @param {PreparedTraceReload} plan
     * @param {TraceDocumentStateCheckpoint} checkpoint
     * @param {boolean} columnsOnly
     * @returns {TraceSession | null}
     */
    function restoreCompatibleDocumentState(plan, checkpoint, columnsOnly) {
        if (!plan.preserveState ||
                !sameTraceIds(plan.previousRuntime.traceIds, plan.replacementRuntime.traceIds)) {
            return null;
        }

        restoreTraceDocumentState(checkpoint);
        ViewSessionStore.reconcileDocument(
            columnsOnly ? 'column-names' : sessionIdentityIndex(plan.replacementDocument.root)
        );
        return TraceSessions.get(plan.replacementRuntime.traceIds);
    }

    /** @param {PreparedTraceReload} plan */
    function abandonBrokenProjection(plan) {
        if (plan.mount.state !== 'mounted') return;
        try { plan.mount.listeners.dispose(); } catch { /* Preserve the initiating failure. */ }
        try { clearOptimizerTraceAppShell(); } catch { /* The DOM may be the failed boundary. */ }
        unloadActiveTraceRuntime();
        setMountRuntime({ state: 'idle' });
    }

    /**
     * @param {PreparedTraceReload} plan
     * @param {TraceDocumentStateCheckpoint | null} checkpoint
     */
    function rollback(plan, checkpoint) {
        try {
            if (plan.mount.state === 'mounted') resetTraceSwitchRuntime();
            TraceDocuments.restore(plan.previousDocument);
            if (checkpoint !== null) restoreTraceDocumentState(checkpoint);
            restoreTraceRuntime(plan.previousRuntime);
            if (plan.mount.state === 'mounted') restoreMountedProjection();
        } catch {
            TraceDocuments.restore(plan.previousDocument);
            if (checkpoint !== null) {
                try { restoreTraceDocumentState(checkpoint); } catch {
                    /* The authenticated checkpoint can only fail after corruption. */
                }
            }
            restoreTraceRuntime(plan.previousRuntime);
            abandonBrokenProjection(plan);
        }
    }

    /**
     * @param {PreparedTraceReload} plan
     * @param {'reload' | 'archive' | 'column-names'} [reason]
     */
    function replacePrepared(plan, reason = 'reload') {
        /** @type {TraceDocumentStateCheckpoint | null} */
        let checkpoint = null;

        try {
            if (plan.mount.state === 'mounted') {
                saveActiveTraceSession();
                resetTraceSwitchRuntime(reason === 'archive' ? 'selection' : 'document');
            }
            // The archive is one workspace. Returning to a selection restores
            // its saved layout and comparisons, just like a native trace switch.
            if (reason !== 'archive') checkpoint = resetTraceDocumentState();
            TraceDocuments.commit(plan.replacementDocument);
            installTraceRuntime(plan.replacementRuntime);
            let session = checkpoint
                ? restoreCompatibleDocumentState(plan, checkpoint, reason === 'column-names')
                : traceSessionForActiveTrace();
            if (plan.mount.state === 'mounted') {
                if (reason === 'archive' && !session) session = openInitialTraceRule();
                restoreTraceSessionBeforeRender(session);
                renderLoadedTrace(session === null ? 'reset-scroll' : 'restore-session');
                restoreTraceSessionAfterRender(session);
            }
            saveActiveTraceSelectionToSession(plan.replacementSelection);
        } catch (error) {
            rollback(plan, checkpoint);
            throw error;
        }
    }

    /**
     * @param {unknown} data
     * @param {TraceReloadOptions} [options]
     */
    function replace(data, options) {
        replacePrepared(prepare(TraceDocuments.prepare(data), options));
    }

    /** @param {ColumnNameMode} mode */
    function setColumnNames(mode) {
        const previous = TraceDocuments.columnMode();
        if (mode === previous || !TraceDocuments.hasColumnNames()) return;
        const plan = prepare(TraceDocuments.withColumnNames(mode), { state: 'preserve' });
        const fullscreen = fullscreenCurrentRule();
        const restoreInfo = fullscreen && preserveFullscreenInfoScroll();
        const fullscreenMode = isFullscreenDiff() ? 'diff' : 'rule';
        const { combined, changeCursor } = diffRuntime();
        const changeIndex = changeCursor?.pairKey === activeDiffPairKey() ? changeCursor.index : null;
        const focusId = document.activeElement?.id;
        TraceDocuments.setColumnMode(mode);
        try {
            replacePrepared(plan, 'column-names');
        } catch (error) {
            TraceDocuments.setColumnMode(previous);
            throw error;
        }
        setDiffPresentation(combined);
        if (changeIndex !== null && activeDiffPairKey()) setActiveDiffChangeIndex(changeIndex);
        restoreInfo?.();
        if (fullscreen) setFullscreenFocus(fullscreen.si, fullscreen.gi, fullscreen.ri, fullscreenMode);
        if (focusId) document.getElementById(focusId)?.focus({ preventScroll: true });
    }

    /** @param {readonly number[]} indexes */
    function selectArchive(indexes) {
        const selection = TraceDocuments.archiveSelection();
        if (!selection || indexes.length === selection.indexes.length &&
                indexes.every((value, i) => value === selection.indexes[i])) return;
        const next = TraceDocuments.prepareArchive(indexes);
        replacePrepared(prepare(next, { state: 'reset' }, archiveTraceSelection(next)), 'archive');
    }

    function followArchiveHash() {
        try {
            selectArchive(TraceDocuments.archiveHashSelection());
        } catch {
            // Route invalid entries through the same load-error screen as direct links.
            window.location.reload();
        }
    }

    return Object.freeze({ replace, selectArchive, setColumnNames, followArchiveHash });
})();

export { TraceReload };
