import { currentUiState } from './12_runtime.js';
import { diffRuntime } from './22_diff_runtime.js';

/** @import { TraceActionEvent } from './types/actions' */

function createTraceActionContext() {
    function diffState() { return diffRuntime(); }
    function uiState() { return currentUiState(); }

    /**
     * @param {string} id
     * @returns {HTMLElement | null}
     */
    function byId(id) { return document.getElementById(id); }

    /**
     * @param {TraceActionEvent} ev
     * @returns {Element | null}
     */
    function eventTargetElement(ev) {
        return ev?.target instanceof window.Element ? ev.target : null;
    }

    /** @param {TraceActionEvent} ev */
    function stopEvent(ev) {
        ev?.stopPropagation();
    }

    /** @param {TraceActionEvent} ev */
    function consumeEvent(ev) {
        stopEvent(ev);
        ev?.preventDefault();
    }

    return Object.freeze({
        byId,
        consumeEvent,
        diffState,
        eventTargetElement,
        stopEvent,
        uiState
    });
}

/** @typedef {ReturnType<typeof createTraceActionContext>} TraceActionContext */

export { createTraceActionContext };
