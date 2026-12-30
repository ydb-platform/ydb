import { tryReleasePointerCapture, trySetPointerCapture } from './04_core_services.js';
import { createFrameSlot } from './12_runtime_jobs.js';
import { requiredShellElement } from './16_html_shell.js';
import { resetWheelScrollRuntime, scrollingRuntime } from './26_scroll_state.js';

/** @import { TraceScrollbarDragGesture, TraceScrollbarElements, TraceScrollbarGeometry } from './types/layout' */
/** @import { TraceScrollbarGesture, TraceScrollbarTrackGesture } from './types/layout' */

/* Custom horizontal scrollbar projection and gestures. */

const scrollbarPositionFrame = createFrameSlot('trace-scrollbar-position', {
    onDiscard: function() {
        scrollingRuntime().scrollbar.pendingActive = false;
    }
});
const trackPressFrame = createFrameSlot('trace-scrollbar-track-press');

const TRACE_SCROLLBAR_MIN_THUMB_PX = 36;
const TRACE_SCROLLBAR_IDLE_MS = 760;
const TRACE_SCROLLBAR_KEY_STEP_PX = 72;
const TRACE_SCROLLBAR_PAGE_RATIO = 0.88;
const TRACE_SCROLLBAR_TRACK_FRAME_MS = 1000 / 60;
const TRACE_SCROLLBAR_TRACK_SMOOTH_PAGE_MS = 140;
const TRACE_SCROLLBAR_TRACK_TARGET_MS = 260;

/**
 * @param {TraceScrollbarElements['scrollTo']} scrollTo
 * @returns {TraceScrollbarElements}
 */
function createTraceScrollbarElements(scrollTo) {
    const traceEl = /** @type {HTMLElement} */ (requiredShellElement('trace-root'));
    const viewport = traceEl.parentElement;
    if (viewport === null || !viewport.classList.contains('trace-viewport')) {
        throw new Error('Generated trace root is outside its trace viewport');
    }
    const bar = /** @type {HTMLDivElement | null} */ (viewport.querySelector('.trace-scrollbar'));
    if (bar === null) {
        throw new Error('Generated trace viewport is missing its scrollbar');
    }
    const thumb = /** @type {HTMLDivElement | null} */ (bar.querySelector('.trace-scrollbar-thumb'));
    if (thumb === null) {
        throw new Error('Generated trace scrollbar is missing its thumb');
    }

    return { traceEl, bar, thumb, scrollTo };
}

/** @param {HTMLElement} traceEl */
function clearTraceScrollbarActivity(traceEl) {
    const scrollbar = scrollingRuntime().scrollbar;
    if (scrollbar.activityTimer !== null) {
        clearTimeout(scrollbar.activityTimer);
        scrollbar.activityTimer = null;
    }
    traceEl.classList.remove('trace-scrollbar-active');
}

/** @param {HTMLElement} traceEl */
function setTraceScrollbarActive(traceEl) {
    const scrollbar = scrollingRuntime().scrollbar;
    if (scrollbar.activityTimer !== null) {
        clearTimeout(scrollbar.activityTimer);
    }
    // Every scroll event lands here; re-adding the class would still rewrite
    // the attribute.
    if (!traceEl.classList.contains('trace-scrollbar-active')) {
        traceEl.classList.add('trace-scrollbar-active');
    }
    scrollbar.activityTimer = setTimeout(function deactivateTraceScrollbar() {
        scrollbar.activityTimer = null;
        traceEl.classList.remove('trace-scrollbar-active');
    }, TRACE_SCROLLBAR_IDLE_MS);
}

/**
 * @param {TraceScrollbarElements} elements
 * @returns {TraceScrollbarGeometry}
 */
function measureTraceScrollbarGeometry(elements) {
    const clientWidth = elements.traceEl.clientWidth;
    const scrollWidth = elements.traceEl.scrollWidth;
    const maxScroll = Math.max(0, scrollWidth - clientWidth);
    const scrollable = maxScroll > 1;
    elements.bar.hidden = !scrollable;

    const trackWidth = scrollable ? elements.bar.clientWidth : 0;
    const thumbWidth = scrollable
        ? Math.min(
            trackWidth,
            Math.max(
                TRACE_SCROLLBAR_MIN_THUMB_PX,
                trackWidth * clientWidth / scrollWidth
            )
        )
        : 0;
    return {
        clientWidth,
        trackLeft: scrollable ? elements.bar.getBoundingClientRect().left : 0,
        maxScroll,
        scrollable,
        thumbTravel: Math.max(0, trackWidth - thumbWidth),
        thumbWidth
    };
}

/**
 * @param {TraceScrollbarElements} elements
 * @param {TraceScrollbarGeometry} geometry
 * @param {boolean} active
 */
function applyTraceScrollbarPosition(elements, geometry, active) {
    if (!geometry.scrollable) return;

    const scrollLeft = Math.max(
        0,
        Math.min(geometry.maxScroll, elements.traceEl.scrollLeft)
    );
    const thumbLeft = geometry.maxScroll > 0 && geometry.thumbTravel > 0
        ? geometry.thumbTravel * scrollLeft / geometry.maxScroll
        : 0;
    elements.thumb.style.transform =
        'translate3d(' + thumbLeft + 'px, 0, 0)';
    elements.bar.setAttribute('aria-valuenow', String(Math.round(scrollLeft)));
    if (active) setTraceScrollbarActive(elements.traceEl);
}

/**
 * @param {TraceScrollbarElements} elements
 * @param {boolean} active
 * @returns {TraceScrollbarGeometry}
 */
function installTraceScrollbarGeometry(elements, active) {
    const geometry = measureTraceScrollbarGeometry(elements);
    const gesture = scrollingRuntime().scrollbar.gesture;
    // A resize/font notification can invalidate the cache without changing the
    // input coordinate system. Only changed geometry revokes an owned gesture.
    if (gesture !== null && (gesture.maxScroll !== geometry.maxScroll ||
            (gesture.kind === 'drag'
                ? gesture.thumbTravel !== geometry.thumbTravel || gesture.trackLeft !== geometry.trackLeft
                : gesture.pageScroll !== geometry.clientWidth * TRACE_SCROLLBAR_PAGE_RATIO))) {
        cancelTraceScrollbarGesture();
    }
    scrollingRuntime().scrollbar.geometry = geometry;
    elements.bar.setAttribute('aria-valuemax', String(Math.round(geometry.maxScroll)));
    elements.bar.setAttribute('aria-hidden', geometry.scrollable ? 'false' : 'true');

    if (!geometry.scrollable) {
        elements.bar.setAttribute('aria-valuenow', '0');
        cancelTraceScrollbarGesture();
        clearTraceScrollbarActivity(elements.traceEl);
        return geometry;
    }

    elements.thumb.style.width = geometry.thumbWidth + 'px';
    applyTraceScrollbarPosition(elements, geometry, active);
    return geometry;
}

/**
 * @param {TraceScrollbarElements} elements
 * @returns {TraceScrollbarGeometry}
 */
function currentTraceScrollbarGeometry(elements) {
    return scrollingRuntime().scrollbar.geometry ??
        installTraceScrollbarGeometry(elements, false);
}

function invalidateTraceScrollbarGeometry() {
    scrollingRuntime().scrollbar.geometry = null;
}

function cancelTraceScrollbarFrame() {
    scrollingRuntime().scrollbar.pendingActive = false;
    scrollbarPositionFrame.cancel();
}

function refreshTraceScrollbarGeometry() {
    cancelTraceScrollbarFrame();
    const elements = scrollingRuntime().scrollbar.elements;
    if (elements === null) return;
    installTraceScrollbarGeometry(elements, false);
}

function flushTraceScrollbarPosition() {
    const scrollbar = scrollingRuntime().scrollbar;
    const active = scrollbar.pendingActive;
    scrollbar.pendingActive = false;
    const elements = scrollbar.elements;
    if (elements !== null) installTraceScrollbarGeometry(elements, active);
}

/** @param {boolean} active */
function updateTraceScrollbar(active) {
    const elements = scrollingRuntime().scrollbar.elements;
    if (elements === null) return;

    const scrollbar = scrollingRuntime().scrollbar;
    if (scrollbar.geometry !== null) {
        applyTraceScrollbarPosition(elements, scrollbar.geometry, active);
        return;
    }

    scrollbar.pendingActive ||= active;
    scrollbarPositionFrame.schedule(flushTraceScrollbarPosition);
}

/**
 * @param {TraceScrollbarGeometry} geometry
 * @param {number} trackX
 * @returns {number}
 */
function traceScrollbarTargetScrollForTrackClick(geometry, trackX) {
    if (geometry.thumbTravel === 0) return 0;

    const targetThumbLeft = Math.max(
        0,
        Math.min(
            geometry.thumbTravel,
            trackX - geometry.thumbWidth / 2
        )
    );
    return targetThumbLeft * geometry.maxScroll / geometry.thumbTravel;
}

/** @param {Event} event */
function traceScrollbarStopEvent(event) {
    event.preventDefault();
    event.stopPropagation();
}

function addTraceScrollbarGestureListeners() {
    document.addEventListener('pointermove', onTraceScrollbarPointerMove, true);
    document.addEventListener('pointerup', finishTraceScrollbarGesture, true);
    document.addEventListener('pointercancel', finishTraceScrollbarGesture, true);
}

function removeTraceScrollbarGestureListeners() {
    document.removeEventListener('pointermove', onTraceScrollbarPointerMove, true);
    document.removeEventListener('pointerup', finishTraceScrollbarGesture, true);
    document.removeEventListener('pointercancel', finishTraceScrollbarGesture, true);
}

/** @param {TraceScrollbarGesture} gesture */
function beginTraceScrollbarGesture(gesture) {
    const scrollbar = scrollingRuntime().scrollbar;
    scrollbar.gesture = gesture;
    gesture.elements.traceEl.classList.add('trace-scrollbar-pressing');
    gesture.elements.traceEl.classList.toggle(
        'trace-scrollbar-dragging',
        gesture.kind === 'drag'
    );
    trySetPointerCapture(gesture.elements.bar, gesture.pointerId);
    addTraceScrollbarGestureListeners();
}

function cancelTraceScrollbarGesture() {
    const scrollbar = scrollingRuntime().scrollbar;
    const gesture = scrollbar.gesture;
    if (gesture === null) return;

    scrollbar.gesture = null;
    if (gesture.kind === 'track') trackPressFrame.cancel();
    removeTraceScrollbarGestureListeners();
    tryReleasePointerCapture(gesture.elements.bar, gesture.pointerId);
    gesture.elements.traceEl.classList.remove(
        'trace-scrollbar-pressing',
        'trace-scrollbar-dragging'
    );
}

/** @param {PointerEvent} event */
function finishTraceScrollbarGesture(event) {
    const gesture = scrollingRuntime().scrollbar.gesture;
    if (gesture === null || gesture.pointerId !== event.pointerId) return;
    cancelTraceScrollbarGesture();
    traceScrollbarStopEvent(event);
}

/**
 * @param {TraceScrollbarTrackGesture} gesture
 * @param {number} stepScroll
 * @returns {boolean}
 */
function traceScrollbarStepTowardTrackPress(gesture, stepScroll) {
    const traceEl = gesture.elements.traceEl;
    const current = Math.max(
        0,
        Math.min(gesture.maxScroll, traceEl.scrollLeft)
    );
    const reached = gesture.direction > 0
        ? current >= gesture.targetScrollLeft - 0.01
        : current <= gesture.targetScrollLeft + 0.01;
    if (reached) return true;

    const next = gesture.direction > 0
        ? Math.min(gesture.targetScrollLeft, current + stepScroll)
        : Math.max(gesture.targetScrollLeft, current - stepScroll);
    const changed = gesture.elements.scrollTo(next);
    return !changed || Math.abs(next - gesture.targetScrollLeft) <= 0.01;
}

/** @param {TraceScrollbarTrackGesture} gesture */
function scheduleTraceScrollbarTrackFrame(gesture) {
    trackPressFrame.schedule(function moveTowardTrackPress() {
        if (scrollingRuntime().scrollbar.gesture !== gesture) return;

        const now = performance.now();
        const elapsed = Math.max(
            1,
            Math.min(
                50,
                gesture.lastFrameTime === null
                    ? TRACE_SCROLLBAR_TRACK_FRAME_MS
                    : now - gesture.lastFrameTime
            )
        );
        gesture.lastFrameTime = now;
        const pageStep = gesture.pageScroll * elapsed /
            TRACE_SCROLLBAR_TRACK_SMOOTH_PAGE_MS;
        const targetStep = gesture.distance * elapsed /
            TRACE_SCROLLBAR_TRACK_TARGET_MS;
        if (traceScrollbarStepTowardTrackPress(
            gesture,
            Math.max(pageStep, targetStep)
        )) {
            return;
        }
        scheduleTraceScrollbarTrackFrame(gesture);
    });
}

/**
 * @param {TraceScrollbarElements} elements
 * @param {TraceScrollbarGeometry} geometry
 * @param {number} trackX
 * @param {PointerEvent} event
 */
function startTraceScrollbarTrackGesture(elements, geometry, trackX, event) {
    const targetScrollLeft = traceScrollbarTargetScrollForTrackClick(
        geometry,
        trackX
    );
    const currentScrollLeft = Math.max(
        0,
        Math.min(geometry.maxScroll, elements.traceEl.scrollLeft)
    );
    if (Math.abs(targetScrollLeft - currentScrollLeft) <= 0.01) return;

    /** @type {TraceScrollbarTrackGesture} */
    const gesture = {
        kind: 'track',
        elements,
        pointerId: event.pointerId,
        direction: targetScrollLeft > currentScrollLeft ? 1 : -1,
        distance: Math.abs(targetScrollLeft - currentScrollLeft),
        maxScroll: geometry.maxScroll,
        pageScroll: geometry.clientWidth * TRACE_SCROLLBAR_PAGE_RATIO,
        targetScrollLeft,
        lastFrameTime: null
    };
    beginTraceScrollbarGesture(gesture);
    scheduleTraceScrollbarTrackFrame(gesture);
}

/**
 * @param {TraceScrollbarElements} elements
 * @param {TraceScrollbarGeometry} geometry
 * @param {number} currentThumbLeft
 * @param {PointerEvent} event
 */
function startTraceScrollbarDragGesture(elements, geometry, currentThumbLeft, event) {
    /** @type {TraceScrollbarDragGesture} */
    const gesture = {
        kind: 'drag',
        elements,
        pointerId: event.pointerId,
        grabOffset: Math.max(
            0,
            Math.min(
                geometry.thumbWidth,
                event.clientX - geometry.trackLeft - currentThumbLeft
            )
        ),
        maxScroll: geometry.maxScroll,
        thumbTravel: geometry.thumbTravel,
        trackLeft: geometry.trackLeft
    };
    beginTraceScrollbarGesture(gesture);
}

/** @param {PointerEvent} event */
function onTraceScrollbarPointerDown(event) {
    if (event.button !== 0 || scrollingRuntime().scrollbar.gesture !== null) return;

    const elements = scrollingRuntime().scrollbar.elements;
    if (elements === null) {
        throw new Error('Scrollbar pointer event has no installed owner');
    }

    invalidateTraceScrollbarGeometry();
    const geometry = currentTraceScrollbarGeometry(elements);
    if (!geometry.scrollable) return;

    const currentScrollLeft = Math.max(
        0,
        Math.min(geometry.maxScroll, elements.traceEl.scrollLeft)
    );
    const currentThumbLeft = geometry.maxScroll > 0 && geometry.thumbTravel > 0
        ? geometry.thumbTravel * currentScrollLeft / geometry.maxScroll
        : 0;

    traceScrollbarStopEvent(event);
    resetWheelScrollRuntime();
    setTraceScrollbarActive(elements.traceEl);
    if (event.target === elements.thumb) {
        applyTraceScrollbarPosition(elements, geometry, false);
        startTraceScrollbarDragGesture(
            elements,
            geometry,
            currentThumbLeft,
            event
        );
        return;
    }

    const trackX = event.clientX - elements.bar.getBoundingClientRect().left;
    if (trackX < currentThumbLeft ||
            trackX > currentThumbLeft + geometry.thumbWidth) {
        startTraceScrollbarTrackGesture(elements, geometry, trackX, event);
    }
}

/** @param {PointerEvent} event */
function onTraceScrollbarPointerMove(event) {
    const gesture = scrollingRuntime().scrollbar.gesture;
    if (gesture === null || gesture.kind !== 'drag' ||
            event.pointerId !== gesture.pointerId) {
        return;
    }

    const thumbLeft = Math.max(
        0,
        Math.min(
            gesture.thumbTravel,
            event.clientX - gesture.trackLeft - gesture.grabOffset
        )
    );
    const next = gesture.thumbTravel > 0
        ? thumbLeft * gesture.maxScroll / gesture.thumbTravel
        : 0;
    gesture.elements.scrollTo(next);
    traceScrollbarStopEvent(event);
}

/** @param {KeyboardEvent} event */
function onTraceScrollbarKeyDown(event) {
    const elements = scrollingRuntime().scrollbar.elements;
    if (elements === null) {
        throw new Error('Scrollbar keyboard event has no installed owner');
    }

    const geometry = currentTraceScrollbarGeometry(elements);
    if (!geometry.scrollable) return;

    let next = elements.traceEl.scrollLeft;
    switch (event.key) {
        case 'ArrowLeft':
            next -= TRACE_SCROLLBAR_KEY_STEP_PX;
            break;
        case 'ArrowRight':
            next += TRACE_SCROLLBAR_KEY_STEP_PX;
            break;
        case 'PageUp':
            next -= geometry.clientWidth * TRACE_SCROLLBAR_PAGE_RATIO;
            break;
        case 'PageDown':
            next += geometry.clientWidth * TRACE_SCROLLBAR_PAGE_RATIO;
            break;
        case 'Home':
            next = 0;
            break;
        case 'End':
            next = geometry.maxScroll;
            break;
        default:
            return;
    }

    traceScrollbarStopEvent(event);
    resetWheelScrollRuntime();
    cancelTraceScrollbarGesture();
    elements.scrollTo(next);
}

/** @param {TraceScrollbarElements['scrollTo']} scrollTo */
function initTraceScrollbar(scrollTo) {
    const scrollbar = scrollingRuntime().scrollbar;
    if (scrollbar.elements !== null) {
        throw new Error('Trace scrollbar is already initialized');
    }
    const elements = createTraceScrollbarElements(scrollTo);
    scrollbar.elements = elements;
    elements.bar.addEventListener('pointerdown', onTraceScrollbarPointerDown);
    elements.bar.addEventListener('lostpointercapture', finishTraceScrollbarGesture);
    elements.bar.addEventListener('keydown', onTraceScrollbarKeyDown);
}

function teardownTraceScrollbar() {
    const scrollbar = scrollingRuntime().scrollbar;
    cancelTraceScrollbarFrame();
    cancelTraceScrollbarGesture();

    const elements = scrollbar.elements;
    if (elements !== null) {
        elements.bar.removeEventListener('pointerdown', onTraceScrollbarPointerDown);
        elements.bar.removeEventListener(
            'lostpointercapture',
            finishTraceScrollbarGesture
        );
        elements.bar.removeEventListener('keydown', onTraceScrollbarKeyDown);
        clearTraceScrollbarActivity(elements.traceEl);
    }

    scrollbar.elements = null;
    scrollbar.geometry = null;
    scrollbar.pendingActive = false;
}

export {
    cancelTraceScrollbarGesture,
    initTraceScrollbar,
    invalidateTraceScrollbarGeometry,
    refreshTraceScrollbarGeometry,
    teardownTraceScrollbar,
    updateTraceScrollbar
};
