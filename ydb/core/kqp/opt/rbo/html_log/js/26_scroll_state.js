import { createFrameSlot, createRuntimeOwner } from './12_runtime_jobs.js';

/** @import { TraceScrollingRuntimeState } from './types/layout' */

/* Wheel and custom-scrollbar transient state. */

const TraceScrollingRuntime = createRuntimeOwner(/** @returns {TraceScrollingRuntimeState} */ function createState() {
    return {
        wheel: {
            gesture: null,
            remaining: 0,
            lastFrameTime: null,
            lastEventTime: null,
            burst: 0,
            direction: 0,
            preciseScrollLeft: null
        },
        scrollbar: {
            elements: null,
            geometry: null,
            pendingActive: false,
            activityTimer: null,
            gesture: null
        }
    };
});

/** @returns {TraceScrollingRuntimeState} */
function scrollingRuntime() {
    return TraceScrollingRuntime.read();
}

const wheelInertiaFrame = createFrameSlot('wheel-scroll-inertia', {
    onDiscard: function discardWheelScrollInertia() {
        const wheel = scrollingRuntime().wheel;
        wheel.remaining = 0;
        wheel.lastFrameTime = null;
    }
});

function resetWheelScrollRuntime() {
    const wheel = scrollingRuntime().wheel;
    wheel.remaining = 0;
    wheel.lastFrameTime = null;
    wheelInertiaFrame.cancel();
    wheel.lastEventTime = null;
    wheel.burst = 0;
    wheel.direction = 0;
    wheel.gesture = null;
}

export { TraceScrollingRuntime, resetWheelScrollRuntime, scrollingRuntime, wheelInertiaFrame };
