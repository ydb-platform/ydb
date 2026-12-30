import { pointerDragActive } from './11_pointer_drag.js';
import { traceScrollWidthValue } from './14_virtual_scroll_projection.js';
import { setTraceScrollLeft } from './14_virtual_update.js';
import { resetWheelScrollRuntime, scrollingRuntime, wheelInertiaFrame } from './26_scroll_state.js';
import { cancelTraceScrollbarGesture } from './26_trace_scrollbar.js';

/** @import { LegacyWheelEvent, NestedWheelScrollInfo, TraceScrollDirection, TraceWheelAxis } from './types/layout' */
/** @import { TraceWheelGesture, TraceWheelRuntimeState } from './types/layout' */

/* Horizontal wheel input and nested-scroll arbitration. */

const WHEEL_LINE_PX = 36;
const WHEEL_DELTA_PIXEL = 0;
const WHEEL_DELTA_LINE = 1;
const WHEEL_DELTA_PAGE = 2;
const WHEEL_LINES_PER_NOTCH = 3;
const WHEEL_PIXEL_NOTCH_PX = 100;
const WHEEL_PAGE_NOTCHES = 6;
const WHEEL_COARSE_NOTCH_PX = 108;
const WHEEL_MAX_NOTCHES_PER_EVENT = 3;
const WHEEL_FRAME_MS = 1000 / 60;
const WHEEL_COARSE_BASE_GAIN = 0.24;
const WHEEL_COARSE_BURST_GAIN = 0.11;
const WHEEL_COARSE_MAX_GAIN = 0.64;
const WHEEL_COARSE_DISTANCE_GAIN = 1 / (1 - 0.72);
const WHEEL_COARSE_SMOOTH_DECAY = 0.84;
const WHEEL_COARSE_STOP = 1;
const WHEEL_COARSE_MAX_PENDING = 960;
const WHEEL_COARSE_MAX_STEP = 68;
const WHEEL_BURST_WINDOW_MS = 160;
const WHEEL_GESTURE_GAP_MS = 200;

/**
 * @param {WheelEvent} event
 * @param {HTMLElement} traceEl
 * @returns {number}
 */
function normalizedWheelDeltaY(event, traceEl) {
    if (event.deltaMode === WHEEL_DELTA_LINE) {
        return event.deltaY * WHEEL_LINE_PX;
    }
    if (event.deltaMode === WHEEL_DELTA_PAGE) {
        return event.deltaY * traceEl.clientWidth;
    }
    return event.deltaY;
}

/**
 * @param {WheelEvent} event
 * @param {HTMLElement} traceEl
 * @returns {number}
 */
function normalizedWheelDeltaX(event, traceEl) {
    if (event.deltaMode === WHEEL_DELTA_LINE) {
        return event.deltaX * WHEEL_LINE_PX;
    }
    if (event.deltaMode === WHEEL_DELTA_PAGE) {
        return event.deltaX * traceEl.clientWidth;
    }
    return event.deltaX;
}

/**
 * @param {WheelEvent} event
 * @returns {number}
 */
function legacyWheelDelta(event) {
    return (/** @type {LegacyWheelEvent} */ (event)).wheelDelta ?? 0;
}

/**
 * @param {WheelEvent} event
 * @returns {boolean}
 */
function isCoarseWheelEvent(event) {
    if (event.deltaMode !== WHEEL_DELTA_PIXEL) return true;
    // Trackpads also emit large, integral pixel deltas. Only an explicit notch
    // hint warrants synthetic acceleration; pixel input already has momentum.
    return event.deltaX === 0 && Math.abs(event.deltaY) >= 40 &&
        wheelDeltaNotches(event) !== null;
}

// An event that moves only along the other axis starts a new gesture.
const WHEEL_AXIS_IDLE = 0.5;
const WHEEL_AXIS_SWITCH = 2;

/**
 * @param {WheelEvent} event
 * @param {TraceWheelAxis} axis
 * @returns {boolean}
 */
function wheelEventLeavesAxis(event, axis) {
    if (event.shiftKey) return false;
    const along = axis === 'horizontal' ? event.deltaX : event.deltaY;
    const across = axis === 'horizontal' ? event.deltaY : event.deltaX;
    return Math.abs(along) < WHEEL_AXIS_IDLE && Math.abs(across) >= WHEEL_AXIS_SWITCH;
}

/**
 * @param {WheelEvent} event
 * @param {HTMLElement} traceEl
 * @returns {TraceWheelGesture}
 */
function wheelGestureForEvent(event, traceEl) {
    const previous = scrollingRuntime().wheel.gesture;
    const elapsed = previous === null ? Infinity : event.timeStamp - previous.lastEventTime;
    const axis = event.shiftKey || Math.abs(event.deltaX) > 2 * Math.abs(event.deltaY)
        ? 'horizontal' : 'vertical';
    const nested = nestedWheelScrollTarget(event, axis);
    // A gesture keeps its axis and owner while content passes the pointer, but
    // not when the input turns to the other axis or the pointer moved from
    // one pane into another one.
    const continuing = previous !== null && elapsed >= 0 && elapsed < WHEEL_GESTURE_GAP_MS &&
        previous.deltaMode === event.deltaMode && previous.shiftKey === event.shiftKey &&
        !wheelEventLeavesAxis(event, previous.axis) &&
        !(previous.target !== traceEl && nested !== null && nested !== previous.target);
    if (continuing) return { ...previous, lastEventTime: event.timeStamp };
    const delta = wheelDeltaForAxis(event, traceEl, axis);
    // A graph pans itself on any axis; other panes own only what they can scroll.
    const owner = nested !== null && (isGraphWheelTarget(nested) || wheelScrollInfo(axis, nested, delta)?.scrollable)
        ? nested : traceEl;
    return {
        axis,
        target: owner,
        coarse: isCoarseWheelEvent(event),
        deltaMode: event.deltaMode,
        shiftKey: event.shiftKey,
        lastEventTime: event.timeStamp
    };
}

/**
 * @param {number} notches
 * @returns {number}
 */
function clampWheelNotches(notches) {
    return Math.max(
        -WHEEL_MAX_NOTCHES_PER_EVENT,
        Math.min(WHEEL_MAX_NOTCHES_PER_EVENT, notches)
    );
}

/**
 * @param {number} delta
 * @returns {TraceScrollDirection}
 */
function wheelDeltaDirection(delta) {
    if (delta < 0) return -1;
    if (delta > 0) return 1;
    return 0;
}

/**
 * @param {number} notches
 * @returns {number}
 */
function snapWheelNotches(notches) {
    const direction = wheelDeltaDirection(notches);
    const absolute = Math.abs(notches);
    if (absolute >= 0.85 && absolute <= 1.25) return direction;
    if (absolute >= 1.75 && absolute <= 2.25) return direction * 2;
    if (absolute >= 2.75 && absolute <= 3.25) return direction * 3;
    return notches;
}

/**
 * @param {WheelEvent} event
 * @returns {number | null}
 */
function wheelDeltaNotches(event) {
    const wheelDelta = legacyWheelDelta(event);
    if (Math.abs(wheelDelta) < 120 ||
            Math.abs(Math.abs(wheelDelta) % 120) >= 0.001) {
        return null;
    }
    if (event.deltaY !== 0 &&
            wheelDeltaDirection(event.deltaY) === wheelDeltaDirection(wheelDelta)) {
        return null;
    }
    return -wheelDelta / 120;
}

/**
 * @param {WheelEvent} event
 * @returns {number}
 */
function coarseWheelNotches(event) {
    const legacyNotches = wheelDeltaNotches(event);
    if (legacyNotches !== null) {
        return clampWheelNotches(snapWheelNotches(legacyNotches));
    }
    if (event.deltaMode === WHEEL_DELTA_LINE) {
        return clampWheelNotches(
            snapWheelNotches(event.deltaY / WHEEL_LINES_PER_NOTCH)
        );
    }
    if (event.deltaMode === WHEEL_DELTA_PAGE) {
        return clampWheelNotches(event.deltaY * WHEEL_PAGE_NOTCHES);
    }
    return clampWheelNotches(
        snapWheelNotches(event.deltaY / WHEEL_PIXEL_NOTCH_PX)
    );
}

/**
 * @param {TraceWheelRuntimeState} wheel
 * @param {WheelEvent} event
 * @param {number} deltaY
 * @returns {number}
 */
function coarseWheelGainForEvent(wheel, event, deltaY) {
    const direction = wheelDeltaDirection(deltaY);
    const lastEventTime = wheel.lastEventTime;
    if (direction === 0 || direction !== wheel.direction || lastEventTime === null ||
            event.timeStamp - lastEventTime > WHEEL_BURST_WINDOW_MS) {
        wheel.burst = 0;
    } else {
        wheel.burst++;
    }

    wheel.direction = direction;
    wheel.lastEventTime = event.timeStamp;
    return Math.min(
        WHEEL_COARSE_MAX_GAIN,
        WHEEL_COARSE_BASE_GAIN + wheel.burst * WHEEL_COARSE_BURST_GAIN
    );
}

/**
 * @param {TraceWheelRuntimeState} wheel
 * @param {WheelEvent} event
 * @param {number} notches
 * @returns {number}
 */
function coarseWheelScrollDistance(wheel, event, notches) {
    const delta = notches * WHEEL_COARSE_NOTCH_PX *
        coarseWheelGainForEvent(wheel, event, notches);
    return delta * WHEEL_COARSE_DISTANCE_GAIN;
}

/**
 * @param {number} remaining
 * @returns {number}
 */
function clampWheelScrollRemaining(remaining) {
    return Math.max(
        -WHEEL_COARSE_MAX_PENDING,
        Math.min(WHEEL_COARSE_MAX_PENDING, remaining)
    );
}

/**
 * @param {number} remaining
 * @param {number} frameScale
 * @returns {number}
 */
function wheelScrollStepForFrame(remaining, frameScale) {
    const progress = 1 - Math.pow(WHEEL_COARSE_SMOOTH_DECAY, frameScale);
    const step = remaining * progress;
    const maxStepScale = Math.max(0.5, Math.min(1.5, frameScale));
    const maxStep = WHEEL_COARSE_MAX_STEP * maxStepScale;
    return Math.max(-maxStep, Math.min(maxStep, step));
}

/**
 * @param {HTMLElement} traceEl
 * @param {number} delta
 * @returns {boolean}
 */
function applyTraceWheelDelta(traceEl, delta) {
    // Engines snap scrollLeft to whole pixels. Carry the unsnapped position so
    // fractional deltas neither vanish nor round asymmetrically per event.
    const wheel = scrollingRuntime().wheel;
    const actual = traceEl.scrollLeft;
    const precise = wheel.preciseScrollLeft;
    const before = precise !== null && Math.abs(precise - actual) < 1 ? precise : actual;
    const max = Math.max(0, traceScrollWidthValue(traceEl) - traceEl.clientWidth);
    const next = Math.max(0, Math.min(max, before + delta));
    wheel.preciseScrollLeft = next;
    setTraceScrollLeft(traceEl, next, max, 'input');
    return next !== before;
}

/**
 * @param {HTMLElement} target
 * @returns {boolean}
 */
function isGraphWheelTarget(target) {
    return target.classList.contains('plan-graph-viewport');
}

/**
 * @param {WheelEvent} event
 * @param {TraceWheelAxis} axis
 * @returns {HTMLElement | null}
 */
function nestedWheelScrollTarget(event, axis) {
    const target = /** @type {Element} */ (event.target);
    if (axis === 'horizontal') {
        // A wide value, diagram or tab list owns its horizontal gesture.
        // Leave vertical scrolling with the panel that contains the widget.
        const widget = /** @type {HTMLElement | null} */ (target.closest(
            '.info-text-unwrapped, .info-table-wrap, .info-graph-model, .info-tabs, .info-switcher-selector'
        ));
        if (widget && widget.scrollWidth > widget.clientWidth) return widget;
    }

    const direct = /** @type {HTMLElement | null} */ (target.closest(
        '.plan-graph-viewport, .rule-tree-wrap, .info-tab-panel'
    ));
    if (direct !== null) return direct;

    const infoPanel = /** @type {HTMLElement | null} */ (target.closest('.rule-info-panel'));
    if (infoPanel === null) return null;
    if (!infoPanel.classList.contains('info-panel-tabbed')) return infoPanel;
    const tabPanel = /** @type {HTMLElement | null} */ (infoPanel.querySelector('.info-tab-panel'));
    if (tabPanel === null) {
        throw new Error('Tabbed rule information panel has no tab body');
    }
    return tabPanel;
}

/**
 * @param {TraceWheelAxis} axis
 * @param {HTMLElement} target
 * @param {number} delta
 * @returns {NestedWheelScrollInfo | null}
 */
function wheelScrollInfo(axis, target, delta) {
    const direction = wheelDeltaDirection(delta);
    if (direction === 0) return null;

    const position = axis === 'vertical' ? target.scrollTop : target.scrollLeft;
    const extent = axis === 'vertical' ? target.scrollHeight : target.scrollWidth;
    const viewport = axis === 'vertical' ? target.clientHeight : target.clientWidth;
    const max = Math.max(0, extent - viewport);
    const scrollable = max > 0.5;
    return {
        scrollable,
        canMove: scrollable &&
            (direction < 0 ? position > 0.5 : position < max - 0.5)
    };
}

/**
 * @param {WheelEvent} event
 * @param {HTMLElement} traceEl
 * @param {TraceWheelAxis} axis
 * @returns {number}
 */
function wheelDeltaForAxis(event, traceEl, axis) {
    const deltaX = normalizedWheelDeltaX(event, traceEl);
    const deltaY = normalizedWheelDeltaY(event, traceEl);
    return axis === 'vertical' ? deltaY : event.shiftKey && deltaX === 0 ? deltaY : deltaX;
}

/** @param {HTMLElement} traceEl */
function scheduleWheelInertia(traceEl) {
    wheelInertiaFrame.schedule(function runWheelScrollInertia() {
        const wheel = scrollingRuntime().wheel;
        if (Math.abs(wheel.remaining) < WHEEL_COARSE_STOP) {
            wheel.remaining = 0;
            wheel.lastFrameTime = null;
            return;
        }

        const now = performance.now();
        const elapsed = Math.max(
            1,
            Math.min(
                50,
                wheel.lastFrameTime === null
                    ? WHEEL_FRAME_MS
                    : now - wheel.lastFrameTime
            )
        );
        wheel.lastFrameTime = now;
        const step = wheelScrollStepForFrame(
            wheel.remaining,
            elapsed / WHEEL_FRAME_MS
        );
        if (!applyTraceWheelDelta(traceEl, step)) {
            wheel.remaining = 0;
            wheel.lastFrameTime = null;
            return;
        }

        wheel.remaining -= step;
        scheduleWheelInertia(traceEl);
    });
}

/**
 * @param {WheelEvent} event
 * @param {HTMLElement} traceEl
 * @param {TraceWheelGesture} gesture
 */
function handleTraceWheel(event, traceEl, gesture) {
    const delta = wheelDeltaForAxis(event, traceEl, gesture.axis);
    if (isGraphWheelTarget(gesture.target)) {
        resetWheelScrollRuntime();
        cancelTraceScrollbarGesture();
        // The graph's own listener pans it. If the pointer left the graph
        // mid-gesture, nothing else takes the remaining events.
        if (!(event.target instanceof window.Node) || !gesture.target.contains(event.target)) {
            event.preventDefault();
            event.stopPropagation();
        }
        return;
    }
    if (gesture.target !== traceEl) {
        resetWheelScrollRuntime();
        cancelTraceScrollbarGesture();
        const target = gesture.target;
        const info = wheelScrollInfo(gesture.axis, target, delta);
        if (!target.isConnected || target.getClientRects().length === 0 || !info?.canMove) {
            event.preventDefault();
        } else if (!(event.target instanceof window.Node) || !target.contains(event.target)) {
            // Retain the starting pane if the pointer leaves it mid-gesture.
            if (gesture.axis === 'horizontal') target.scrollLeft += delta;
            else target.scrollTop += delta;
            event.preventDefault();
        }
        return;
    }
    if (gesture.axis === 'horizontal') {
        resetWheelScrollRuntime();
        cancelTraceScrollbarGesture();
        // Native hit testing would let a newly mounted or newly exposed tree
        // take over the ongoing timeline gesture as content passes the pointer.
        applyTraceWheelDelta(traceEl, delta);
        event.preventDefault();
        return;
    }

    // Extremely short previews allow native vertical scrolling to expose
    // the toolbar. Shift-wheel and horizontal gestures still move the timeline.
    if (traceEl.clientHeight < 240 && traceEl.scrollHeight > traceEl.clientHeight) {
        resetWheelScrollRuntime();
        cancelTraceScrollbarGesture();
        return;
    }

    const wheel = scrollingRuntime().wheel;
    if (gesture.coarse) {
        const notches = coarseWheelNotches(event);
        const direction = wheelDeltaDirection(notches);
        if (wheel.direction !== 0 && direction !== wheel.direction) {
            wheel.remaining = 0;
            wheel.lastFrameTime = null;
        }
        wheel.remaining = clampWheelScrollRemaining(
            wheel.remaining + coarseWheelScrollDistance(wheel, event, notches)
        );
        cancelTraceScrollbarGesture();
        scheduleWheelInertia(traceEl);
    } else {
        resetWheelScrollRuntime();
        cancelTraceScrollbarGesture();
        applyTraceWheelDelta(traceEl, delta);
    }
    event.preventDefault();
}

/** @param {WheelEvent} event */
function onTraceWheel(event) {
    if (event.ctrlKey || event.metaKey) {
        resetWheelScrollRuntime();
        cancelTraceScrollbarGesture();
        return;
    }
    if (event.deltaX === 0 && event.deltaY === 0) return;
    if (pointerDragActive('rule-resize')) {
        // The resize guide previews the grabbed cell in screen space; moving
        // the timeline underneath would detach both from the pointer.
        resetWheelScrollRuntime();
        event.preventDefault();
        return;
    }
    const traceEl = /** @type {HTMLElement} */ (event.currentTarget);
    const gesture = wheelGestureForEvent(event, traceEl);
    handleTraceWheel(event, traceEl, gesture);
    // Listening in the capture phase, the timeline keeps the gestures it owns
    // even when a graph slides under the pointer.
    if (gesture.target === traceEl) event.stopPropagation();
    // Handlers may clear inertia; the input gesture still owns its axis and
    // device classification until a pause or explicit scrolling action.
    scrollingRuntime().wheel.gesture = gesture;
}

/**
 * @param {HTMLElement} target
 * @returns {() => void}
 */
function bindTraceWheelEvent(target) {
    target.addEventListener('wheel', onTraceWheel, { passive: false, capture: true });

    return function disposeTraceWheelEvent() {
        target.removeEventListener('wheel', onTraceWheel, { capture: true });
        resetWheelScrollRuntime();
    };
}

export { bindTraceWheelEvent };
