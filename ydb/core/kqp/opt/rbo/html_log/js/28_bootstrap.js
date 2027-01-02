import { TraceDocuments, traceDataRoot } from './01_trace_document.js';
import { TraceLayoutCommandPort } from './07_layout_command_port.js';
import { TraceActions } from './08_actions.js';
import { TraceActionEvents } from './11_action_router.js';
import {
    activeTraceLoaded,
    createRuntimeDisposerOwner,
    mountRuntime,
    runRuntimeCleanup,
    setMountRuntime,
    unloadActiveTraceRuntime
} from './12_runtime.js';
import { fullscreenCurrentRule, isFullscreenOpen } from './12_trace_access.js';
import { activeTraceIds, ensureActiveTraceLoaded } from './12_trace_selection.js';
import {
    clearOptimizerTraceAppShell,
    clearOptimizerTraceLoadError,
    renderOptimizerTraceAppShell,
    renderOptimizerTraceLoadError,
    requiredShellElement
} from './16_html_shell.js';
import { bindArchivePicker, closeSettingsFieldMenu } from './16_top_bar_popovers.js';
import { mountRulePayloadRendering } from './18_rule_payloads.js';
import { onRulePayloadSettled } from './18_rule_render_scheduler.js';
import { TraceLayoutCommit, initTheme } from './20_display_navigation_controls.js';
import { bindDiffMoveArrowEvents } from './22_diff_view_arrows.js';
import { mountRuleVirtualization } from './25_host_resize.js';
import { bindRuleResizeEvents } from './25_rule_resize_drag.js';
import { bindTraceWheelEvent } from './26_trace_wheel.js';
import {
    openInitialTraceRule,
    renderLoadedTrace,
    resetTraceSwitchRuntime,
    restoreTraceSessionAfterRender,
    restoreTraceSessionBeforeRender,
    saveActiveTraceSession,
    traceSessionForActiveTrace
} from './27_runtime_reset.js';
import { TraceReload } from './27_trace_reload.js';
import { executeViewerCommand } from './27_viewer_commands.js';

/** @import { TraceBrotliDecoder } from './types/model' */
/** @import { OptimizerTraceViewerApi, RuntimeDisposerOwner } from './types/runtime' */

/* ══════════════════════════════════════════════════════════════
   Initialization
   ══════════════════════════════════════════════════════════════ */

/** @param {KeyboardEvent} ev */
function handleOptimizerTraceKey(ev) {
    if (ev.isComposing || ev.defaultPrevented) return;
    if (ev.key !== 'Escape') {
        if (ev.metaKey || ev.altKey || ev.ctrlKey || ev.shiftKey ||
            ev.target instanceof window.Element && ev.target.closest('input, textarea, select, [contenteditable], [role="textbox"], dialog')) return;
        if (ev.key === '/') {
            ev.preventDefault();
            TraceActions.topBar.closeTopBarPopovers();
            const box = /** @type {HTMLInputElement} */ (requiredShellElement('search-box'));
            if (!box.getClientRects().length) TraceActions.search.openMobileSearch(undefined);
            box.focus({ preventScroll: true });
            box.select();
            return;
        }
        const ref = fullscreenCurrentRule();
        if (ref && (ev.key === '[' || ev.key === ']')) {
            ev.preventDefault();
            const direction = ev.key === '[' ? 'prev' : 'next';
            if (!TraceActions.diff.navigateDeltaPair(direction, ref.si, ref.gi, ref.ri, ev)) {
                TraceActions.navigation.navigateRuleDirection(direction, ref.si, ref.gi, ref.ri, ev, true);
            }
        }
        return;
    }
    if (closeSettingsFieldMenu() || TraceActions.topBar.closeTopBarPopovers()) {
        ev.preventDefault();
        return;
    }
    if (TraceActions.search.dismissSearch(ev)) return;
    if (isFullscreenOpen()) TraceActions.fullscreen.closeRuleFullscreen(ev);
}

/** @returns {() => void} */
function bindFullscreenDismissal() {
    // Mobile WebKit can redirect the click from a narrow gap to a nearby
    // button. Remember where the tap started, but wait for an actual click
    // so a pan or a cancelled press cannot dismiss the dialog.
    /** @type {boolean | undefined} */
    let backdropTouch;
    /** @param {PointerEvent} ev */
    function press(ev) {
        backdropTouch = ev.isPrimary && ev.pointerType === 'touch' ? TraceActions.fullscreen.isBackdrop(ev) : undefined;
    }
    function cancel() { backdropTouch = undefined; }
    /** @param {MouseEvent} ev */
    function dismiss(ev) {
        const tap = ev.detail > 0 ? backdropTouch : undefined;
        cancel();
        if (!isFullscreenOpen() || !(tap ?? TraceActions.fullscreen.isBackdrop(ev))) return;
        TraceActions.fullscreen.closeRuleFullscreen(ev);
    }
    document.addEventListener('pointerdown', press, true);
    document.addEventListener('pointercancel', cancel, true);
    document.addEventListener('click', dismiss, true);
    return () => {
        document.removeEventListener('pointerdown', press, true);
        document.removeEventListener('pointercancel', cancel, true);
        document.removeEventListener('click', dismiss, true);
    };
}

/** @param {RuntimeDisposerOwner} listeners */
function bindOptimizerTraceEvents(listeners) {
    window.addEventListener('hashchange', TraceReload.followArchiveHash);
    listeners.add(() => window.removeEventListener('hashchange', TraceReload.followArchiveHash));
    listeners.add(mountRulePayloadRendering(onRulePayloadSettled));
    listeners.add(bindArchivePicker());
    const traceEl = /** @type {HTMLElement} */ (requiredShellElement('trace-root'));
    listeners.add(mountRuleVirtualization(traceEl));
    listeners.add(bindTraceWheelEvent(traceEl));
    listeners.add(bindRuleResizeEvents(document, traceEl));
    listeners.add(TraceActionEvents.bind(document));
    listeners.add(bindDiffMoveArrowEvents());

    listeners.add(bindFullscreenDismissal());

    document.addEventListener('click', TraceActions.topBar.closeTopBarPopovers, true);
    listeners.add(function disposeTopBarOutsideClick() {
        document.removeEventListener(
            'click',
            TraceActions.topBar.closeTopBarPopovers,
            true
        );
    });

    window.addEventListener('keydown', handleOptimizerTraceKey);
    listeners.add(function disposeOptimizerTraceEscapeKey() {
        window.removeEventListener('keydown', handleOptimizerTraceKey);
    });
}

// A fresh page shows one plan instead of only collapsed title strips.
function initializeOptimizerTraceDom() {
    const listeners = createRuntimeDisposerOwner();
    try {
        if (TraceDocuments.archiveSelection()) TraceReload.selectArchive(TraceDocuments.archiveHashSelection());
        ensureActiveTraceLoaded();
        renderOptimizerTraceAppShell();
        initTheme(listeners);
        bindOptimizerTraceEvents(listeners);
        const session = traceSessionForActiveTrace() ?? openInitialTraceRule();
        restoreTraceSessionBeforeRender(session);
        renderLoadedTrace(session === null ? 'reset-scroll' : 'restore-session');
        restoreTraceSessionAfterRender(session);
        setMountRuntime({ state: 'mounted', listeners });
    } catch (error) {
        let failure = error;
        try {
            runRuntimeCleanup([
                listeners.dispose,
                () => { if (activeTraceLoaded()) resetTraceSwitchRuntime(); },
                unloadActiveTraceRuntime,
                clearOptimizerTraceAppShell,
                () => setMountRuntime({ state: 'idle' })
            ]);
        } catch (cleanupError) {
            failure = new AggregateError([error, cleanupError], 'Viewer initialization and cleanup failed');
        }
        try { renderOptimizerTraceLoadError(error); } catch {
            // A broken DOM boundary must not replace the original failure.
        }
        throw failure;
    }
}

function waitForOptimizerTraceDom() {
    function mountAfterDomReady() {
        document.removeEventListener('DOMContentLoaded', mountAfterDomReady);
        setMountRuntime({ state: 'idle' });
        initializeOptimizerTraceDom();
    }

    document.addEventListener('DOMContentLoaded', mountAfterDomReady);
    setMountRuntime({
        state: 'waiting-dom',
        cancelDomReady: function cancelOptimizerTraceDomReady() {
            document.removeEventListener('DOMContentLoaded', mountAfterDomReady);
        }
    });
}

/** @returns {OptimizerTraceViewerApi} */
function mountOptimizerTraceViewer() {
    const mount = mountRuntime();
    switch (mount.state) {
    case 'mounted':
    case 'waiting-dom':
        return OptimizerTraceViewer;
    case 'idle':
        if (document.readyState === 'loading') waitForOptimizerTraceDom();
        else initializeOptimizerTraceDom();
        return OptimizerTraceViewer;
    }
}

function destroyOptimizerTraceViewer() {
    const mount = mountRuntime();
    switch (mount.state) {
    case 'idle':
        clearOptimizerTraceLoadError();
        return;
    case 'waiting-dom':
        mount.cancelDomReady();
        unloadActiveTraceRuntime();
        setMountRuntime({ state: 'idle' });
        break;
    case 'mounted':
        runRuntimeCleanup([
            saveActiveTraceSession,
            resetTraceSwitchRuntime,
            mount.listeners.dispose,
            clearOptimizerTraceAppShell,
            unloadActiveTraceRuntime,
            () => setMountRuntime({ state: 'idle' })
        ]);
        break;
    }
}

/** @type {OptimizerTraceViewerApi} */
const OptimizerTraceViewer = Object.freeze({
    execute: executeViewerCommand,
    selectedTraceIds: () => Object.freeze([...activeTraceIds()]),
    destroy: destroyOptimizerTraceViewer,
    getTraceData: traceDataRoot,
    mount: mountOptimizerTraceViewer,
    reload: TraceReload.replace
});

(/** @type {typeof globalThis & { OptimizerTraceViewer: OptimizerTraceViewerApi }} */ (globalThis)).OptimizerTraceViewer = OptimizerTraceViewer;

delete (/** @type {typeof globalThis & { OptimizerTraceBrotliDecoder?: TraceBrotliDecoder }} */ (globalThis)).OptimizerTraceBrotliDecoder;

// Supply font bytes already embedded in the report directly to the CSS Font
// Loading API. Rendering offline or in a file preview needs no font request.
if (typeof FontFace === 'function') {
    for (const [family, encoded] of embeddedTraceFonts) {
        const bytes = Uint8Array.from(atob(encoded), character => character.charCodeAt(0));
        const face = new FontFace(family, bytes, { weight: '100 900', style: 'normal', display: 'block' });
        document.fonts.add(face);
    }
}

TraceLayoutCommandPort.connect(TraceLayoutCommit);
OptimizerTraceViewer.mount();

export {};
