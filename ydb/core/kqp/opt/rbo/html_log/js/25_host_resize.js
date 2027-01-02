import { InfoTargetController } from './09_info_target_controller.js';
import { TraceActionHover } from './11_action_hover.js';
import { createFrameSlot, runtimeToken } from './12_runtime_jobs.js';
import { currentRuleWidthPx, invalidateStageHeaderMeasurements } from './13_layout_model.js';
import { invalidateTraceLayout } from './13_layout_updates.js';
import { updateVirtualRange } from './14_virtual_scroll_projection.js';
import {
    cancelVirtualRowsRefresh,
    onTraceVirtualScroll,
    refreshVirtualRowsNow,
    scheduleVirtualRowsRefresh
} from './14_virtual_update.js';
import { withLayoutViewportStability } from './15_trace_viewport_anchor.js';
import { refreshTracePickerWidth } from './16_html_shell.js';
import { projectMountedInfoPanelHeights } from './18_rule_panel_projection.js';
import { scheduleVisibleRuleRenderScan } from './18_rule_render_scheduler.js';
import { applyPreferredRuleWidth, projectedRuleWidth } from './25_rule_resize_drag.js';
import { invalidateTraceScrollbarGeometry, refreshTraceScrollbarGeometry } from './26_trace_scrollbar.js';

/** @import { TraceLayoutRange } from './types/layout' */
/** @import { RuntimeDisposer } from './types/runtime' */

/* ═════════════════════════════════════════════════════════════
   Mounted viewport bindings: scroll, host/window resize, font loading
   ═════════════════════════════════════════════════════════════ */

/**
 * @param {HTMLElement} traceEl
 * @param {TraceLayoutRange} [previous]
 */
function onTraceVirtualResize(traceEl, previous) {
    TraceActionHover.hideTimelineHints();
    if (projectedRuleWidth(traceEl) !== currentRuleWidthPx()) {
        withLayoutViewportStability(function() {
            applyPreferredRuleWidth(traceEl);
        }, previous);
    }
    updateVirtualRange();
    invalidateTraceScrollbarGeometry();
    refreshTraceScrollbarGeometry();
    scheduleVirtualRowsRefresh();
    scheduleVisibleRuleRenderScan();
    projectMountedInfoPanelHeights();
    InfoTargetController.syncInfoControls(document);
}

// Host size outlives generations: a trace switch or reload that discards the
// pending job must not drop the measurement.
const hostResizeFrame = createFrameSlot('trace-viewport-resize', { requeueAfterReset: true });

/**
 * @param {HTMLElement} traceEl
 * @returns {RuntimeDisposer}
 */
function mountRuleVirtualization(traceEl) {
    let mounted = true;
    let width = traceEl.clientWidth;
    let height = traceEl.clientHeight;
    // When the viewport grows past the old canvas width, the browser
    // clamps scrollLeft before delivering resize. Preserve the last visible
    // boundary from the old viewport until the new rule widths are applied.
    let left = traceEl.scrollLeft;
    let generation = runtimeToken();
    const rememberScroll = function() {
        if (width !== traceEl.clientWidth) return;
        left = traceEl.scrollLeft;
        generation = runtimeToken();
    };
    const handleScroll = function() {
        rememberScroll();
        onTraceVirtualScroll();
    };
    const handleResize = function() {
        const previous = runtimeToken() === generation && traceEl.clientWidth > width &&
            left > traceEl.scrollLeft && left + traceEl.clientWidth > traceEl.scrollWidth
            ? { left, right: left + width } : undefined;
        if ((traceEl.clientWidth <= 1010) !== (width <= 1010)) refreshTracePickerWidth();
        width = traceEl.clientWidth;
        height = traceEl.clientHeight;
        if (width > 0 && height > 0) {
            onTraceVirtualResize(traceEl, previous);
            rememberScroll();
        }
    };
    const handleFontsLoaded = function() {
        refreshTracePickerWidth();
        withLayoutViewportStability(function() {
            invalidateStageHeaderMeasurements();
            invalidateTraceLayout();
            refreshVirtualRowsNow();
        });
    };
    // Embedders can resize/show their host without resizing the browser window.
    // Geometry writes belong in the next frame, not ResizeObserver delivery.
    const viewportObserver = new ResizeObserver(function() {
        if (traceEl.clientWidth !== width || traceEl.clientHeight !== height) {
            hostResizeFrame.schedule(handleResize);
        }
    });
    viewportObserver.observe(traceEl);
    traceEl.addEventListener('scroll', handleScroll, { passive: true });
    window.addEventListener('resize', handleResize);
    document.fonts.addEventListener('loadingdone', handleFontsLoaded);
    // Initial font loading may finish before this listener is mounted.
    void document.fonts.ready.then(function() {
        if (mounted) handleFontsLoaded();
    });
    return function disposeRuleVirtualization() {
        mounted = false;
        traceEl.removeEventListener('scroll', handleScroll);
        window.removeEventListener('resize', handleResize);
        document.fonts.removeEventListener('loadingdone', handleFontsLoaded);
        viewportObserver.disconnect();
        hostResizeFrame.cancel();
        cancelVirtualRowsRefresh();
    };
}

export { mountRuleVirtualization };
