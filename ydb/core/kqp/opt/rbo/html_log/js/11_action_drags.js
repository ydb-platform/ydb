import { tryReleasePointerCapture, trySetPointerCapture } from './04_core_services.js';
import { InfoTargetController } from './09_info_target_controller.js';
import { TraceActionBoundary } from './11_action_contracts.js';
import { cancelPointerDrag, claimPointerDrag, pointerDragActive } from './11_pointer_drag.js';
import { ruleRef } from './12_trace_access.js';
import { clampPinnedFieldWidth } from './12_trace_field_preferences.js';
import {
    INFO_PANEL_RESIZE_MIN_HEIGHT,
    infoPanelResizeMaxHeight,
    projectMountedInfoPanelHeights,
    projectPreferredInfoPanelHeight
} from './18_rule_panel_projection.js';
import { setRuleInfoPanelPreferredHeight } from './18_rule_panel_state.js';
import { scheduleDiffMoveArrows } from './22_diff_view_arrows.js';

/** @import { ActionEventRuntimeState, PinnedFieldReorderDrag, PinnedFieldResizeDrag } from './types/actions' */
/** @import { RuleRef } from './types/model' */

/* Pointer-drag state, gesture projection, and cleanup ownership. */

const TraceActionDrags = (function() {
    const PINNED_FIELD_REORDER_DRAG_THRESHOLD_PX = 4;

    /** @returns {ActionEventRuntimeState} */
    function createState() {
        return {
            pinnedFieldResizeDrag: null,
            pinnedFieldReorderDrag: null,
            infoPanelDrag: null
        };
    }

    let state = createState();

    /** @returns {ActionEventRuntimeState} */
    function runtime() {
        return state;
    }

    function resetRuntime() {
        state = createState();
    }

    /**
     * @param {PointerEvent} ev
     * @returns {HTMLElement | null}
     */
    function pinnedFieldResizeHandle(ev) {
        return /** @type {HTMLElement | null | undefined} */ (TraceActionBoundary.eventElement(ev.target)?.closest(
            '.pinned-header-resize'
        )) ?? null;
    }

    /**
     * @param {PointerEvent} ev
     * @returns {HTMLElement | null}
     */
    function pinnedFieldReorderCell(ev) {
        const target = TraceActionBoundary.eventElement(ev.target);
        if (target === null || pinnedFieldResizeHandle(ev) !== null) return null;
        if (target.closest('.pinned-header-unpin') !== null) return null;
        return /** @type {HTMLElement | null} */ (target.closest('.pinned-header-cell[data-pinned-field-key]'));
    }

    /** @param {PinnedFieldReorderDrag} drag */
    function clearPinnedFieldReorderClasses(drag) {
        const cells = /** @type {NodeListOf<HTMLElement>} */ (drag.header.querySelectorAll('.pinned-header-cell'));
        for (const cell of cells) {
            cell.classList.remove(
                'pinned-field-drag-source',
                'pinned-field-drop-before',
                'pinned-field-drop-after'
            );
        }
    }

    /**
     * @param {PinnedFieldReorderDrag} drag
     * @param {number} clientX
     * @returns {number}
     */
    function pinnedFieldDropIndexFromPointer(drag, clientX) {
        const cells = /** @type {NodeListOf<HTMLElement>} */ (drag.header.querySelectorAll(
            '.pinned-header-cell[data-pinned-field-index]'
        ));
        for (let i = 0; i < cells.length; i++) {
            const rect = cells[i].getBoundingClientRect();
            if (clientX < rect.left + rect.width / 2) return i;
        }
        return cells.length;
    }

    /**
     * @param {PinnedFieldReorderDrag} drag
     * @param {number} dropIndex
     * @returns {boolean}
     */
    function pinnedFieldDropIndexWouldMove(drag, dropIndex) {
        return dropIndex !== drag.startIndex && dropIndex !== drag.startIndex + 1;
    }

    /**
     * @param {PinnedFieldReorderDrag} drag
     * @param {number} dropIndex
     */
    function updatePinnedFieldReorderPreview(drag, dropIndex) {
        clearPinnedFieldReorderClasses(drag);
        drag.cell.classList.add('pinned-field-drag-source');
        if (!pinnedFieldDropIndexWouldMove(drag, dropIndex)) return;

        const cells = /** @type {NodeListOf<HTMLElement>} */ (drag.header.querySelectorAll(
            '.pinned-header-cell[data-pinned-field-index]'
        ));
        if (dropIndex <= 0) {
            cells[0].classList.add('pinned-field-drop-before');
            return;
        }
        if (dropIndex >= cells.length) {
            cells[cells.length - 1].classList.add('pinned-field-drop-after');
            return;
        }
        cells[dropIndex].classList.add('pinned-field-drop-before');
    }

    /**
     * @param {PointerEvent} ev
     * @param {boolean} commit
     * @returns {{ key: string; index: number } | null}
     */
    function endPinnedFieldReorderDrag(ev, commit) {
        const drag = runtime().pinnedFieldReorderDrag;
        if (drag === null || ev.pointerId !== drag.pointerId) return null;
        const shouldCommit = commit && drag.active &&
            pinnedFieldDropIndexWouldMove(drag, drag.dropIndex);
        cancelPinnedFieldReorderDrag();
        return shouldCommit ? { key: drag.key, index: drag.dropIndex } : null;
    }

    function cancelPinnedFieldReorderDrag() {
        const drag = runtime().pinnedFieldReorderDrag;
        if (drag === null) return;
        clearPinnedFieldReorderClasses(drag);
        document.body.classList.remove('pinned-field-reordering');
        runtime().pinnedFieldReorderDrag = null;
        drag.release();
        tryReleasePointerCapture(drag.cell, drag.pointerId);
    }

    /**
     * @param {number} index
     * @param {number} width
     */
    function applyPinnedFieldResizePreview(index, width) {
        const px = clampPinnedFieldWidth(width) + 'px';
        const cells = /** @type {NodeListOf<HTMLElement>} */ (document.querySelectorAll(
            '[data-pinned-field-index="' + String(index) + '"]'
        ));
        for (const cell of cells) {
            cell.style.setProperty('--pinned-field-width', px);
        }
    }

    /** @param {PointerEvent} ev */
    function handlePinnedFieldResizePointerDown(ev) {
        if (ev.button !== 0) return;
        const handle = pinnedFieldResizeHandle(ev);
        if (handle === null) return;
        if (pointerDragActive()) return;
        const cell = /** @type {HTMLElement | null} */ (handle.closest('.pinned-header-cell'));
        if (cell === null) throw new Error('Pinned field resize handle has no header cell');
        const key = TraceActionBoundary.requiredAttr(handle, 'data-pinned-field-key');
        const index = TraceActionBoundary.intAttr(handle, 'data-pinned-field-index');

        ev.preventDefault();
        ev.stopPropagation();
        const startWidth = cell.getBoundingClientRect().width;
        /** @type {PinnedFieldResizeDrag} */
        const drag = {
            ...claimPointerDrag('pinned-resize', () => finishPinnedFieldResizeDrag(true)),
            handle,
            key,
            index,
            pointerId: ev.pointerId,
            startX: ev.clientX,
            startWidth,
            currentWidth: startWidth
        };
        runtime().pinnedFieldResizeDrag = drag;
        handle.classList.add('resizing');
        document.body.classList.add('pinned-field-resizing');
        trySetPointerCapture(handle, ev.pointerId);
    }

    /** @param {PointerEvent} ev */
    function handlePinnedFieldResizePointerMove(ev) {
        const drag = runtime().pinnedFieldResizeDrag;
        if (drag === null || ev.pointerId !== drag.pointerId) return;
        ev.preventDefault();
        drag.currentWidth = clampPinnedFieldWidth(drag.startWidth + ev.clientX - drag.startX);
        applyPinnedFieldResizePreview(drag.index, drag.currentWidth);
    }

    /**
     * @param {PointerEvent} ev
     * @returns {{ key: string; width: number } | null}
     */
    function handlePinnedFieldResizePointerUp(ev) {
        const drag = runtime().pinnedFieldResizeDrag;
        if (drag === null || ev.pointerId !== drag.pointerId) return null;
        finishPinnedFieldResizeDrag(false);
        return { key: drag.key, width: drag.currentWidth };
    }

    /** @param {PointerEvent} ev */
    function handlePinnedFieldResizePointerCancel(ev) {
        const drag = runtime().pinnedFieldResizeDrag;
        if (drag === null || ev.pointerId !== drag.pointerId) return;
        finishPinnedFieldResizeDrag(true);
    }

    /** @param {boolean} restorePreview */
    function finishPinnedFieldResizeDrag(restorePreview) {
        const drag = runtime().pinnedFieldResizeDrag;
        if (drag === null) return;
        drag.handle.classList.remove('resizing');
        document.body.classList.remove('pinned-field-resizing');
        runtime().pinnedFieldResizeDrag = null;
        drag.release();
        tryReleasePointerCapture(drag.handle, drag.pointerId);
        if (restorePreview) applyPinnedFieldResizePreview(drag.index, drag.startWidth);
    }

    /** @param {PointerEvent} ev */
    function handlePinnedFieldReorderPointerDown(ev) {
        if (ev.button !== 0) return;
        const cell = pinnedFieldReorderCell(ev);
        if (cell === null) return;
        if (pointerDragActive()) return;
        const header = /** @type {HTMLElement | null} */ (cell.closest('.tree-pinned-header'));
        if (header === null) throw new Error('Pinned field cell has no header');
        const key = TraceActionBoundary.requiredAttr(cell, 'data-pinned-field-key');
        const index = TraceActionBoundary.intAttr(cell, 'data-pinned-field-index');

        /** @type {PinnedFieldReorderDrag} */
        const drag = {
            ...claimPointerDrag('pinned-reorder', cancelPinnedFieldReorderDrag),
            cell,
            header,
            key,
            pointerId: ev.pointerId,
            startX: ev.clientX,
            startY: ev.clientY,
            startIndex: index,
            dropIndex: index,
            active: false
        };
        runtime().pinnedFieldReorderDrag = drag;
        trySetPointerCapture(cell, ev.pointerId);
    }

    /** @param {PointerEvent} ev */
    function handlePinnedFieldReorderPointerMove(ev) {
        const drag = runtime().pinnedFieldReorderDrag;
        if (drag === null || ev.pointerId !== drag.pointerId) return;

        const dx = ev.clientX - drag.startX;
        const dy = ev.clientY - drag.startY;
        if (!drag.active) {
            if (Math.sqrt(dx * dx + dy * dy) < PINNED_FIELD_REORDER_DRAG_THRESHOLD_PX) return;
            drag.active = true;
            document.body.classList.add('pinned-field-reordering');
        }

        ev.preventDefault();
        drag.dropIndex = pinnedFieldDropIndexFromPointer(drag, ev.clientX);
        updatePinnedFieldReorderPreview(drag, drag.dropIndex);
    }

    /**
     * @param {PointerEvent} ev
     * @returns {{ key: string; index: number } | null}
     */
    function handlePinnedFieldReorderPointerUp(ev) {
        return endPinnedFieldReorderDrag(ev, true);
    }

    /** @param {PointerEvent} ev */
    function handlePinnedFieldReorderPointerCancel(ev) {
        endPinnedFieldReorderDrag(ev, false);
    }

    /**
     * @param {Event} ev
     * @returns {{ resizer: HTMLElement; panel: HTMLElement; ref: RuleRef } | null}
     */
    function infoResizeTarget(ev) {
        const resizer = /** @type {HTMLElement | null | undefined} */ (TraceActionBoundary.eventElement(ev.target)?.closest('.info-panel-resizer'));
        if (!resizer || pointerDragActive()) return null;
        const panel = resizer.nextElementSibling;
        if (!(panel instanceof window.HTMLElement) || !panel.matches('.rule-info-panel, .combined-details')) {
            throw new Error('Info panel resizer has no rule info panel');
        }
        const ref = ruleRef(TraceActionBoundary.intAttr(panel, 'data-rule-si'),
            TraceActionBoundary.intAttr(panel, 'data-rule-gi'), TraceActionBoundary.intAttr(panel, 'data-rule-ri'));
        return { resizer, panel, ref };
    }

    /**
     * @param {RuleRef} ref
     * @param {number | null} height
     */
    function applyInfoHeight(ref, height) {
        setRuleInfoPanelPreferredHeight(ref, height);
        // The same rule can be visible in both sides of a comparison and
        // in the underlying trace. Only the combined row owns its height.
        const match = '[data-rule-si="' + ref.si + '"][data-rule-gi="' + ref.gi + '"][data-rule-ri="' + ref.ri + '"]';
        for (const panel of /** @type {NodeListOf<HTMLElement>} */ (document.querySelectorAll('.info-panel-resizer + ' + match))) {
            projectPreferredInfoPanelHeight(panel, height);
            InfoTargetController.syncInfoControls(panel);
        }
        scheduleDiffMoveArrows();
    }

    /** @param {KeyboardEvent | MouseEvent} ev */
    function handleInfoResizerAction(ev) {
        const target = infoResizeTarget(ev);
        if (!target) return;
        const { panel, ref, resizer } = target;
        /** @type {number | null} */
        let height = null;
        if (ev instanceof window.KeyboardEvent) {
            if (ev.ctrlKey || ev.altKey || ev.metaKey) return;
            const max = infoPanelResizeMaxHeight(panel, resizer);
            const current = panel.getBoundingClientRect().height;
            switch (ev.key) {
            case 'ArrowUp': height = clampInfoPanelResizeHeight(current + 24, max); break;
            case 'ArrowDown': height = clampInfoPanelResizeHeight(current - 24, max); break;
            case 'Home': height = clampInfoPanelResizeHeight(0, max); break;
            case 'End': height = max; break;
            case 'Enter': break;
            default: return;
            }
        }
        ev.preventDefault();
        applyInfoHeight(ref, height);
    }

    /** @param {PointerEvent} ev */
    function handleInfoResizerPointerDown(ev) {
        if (ev.button !== 0) return;
        const target = infoResizeTarget(ev);
        if (!target) return;
        const { panel, ref, resizer } = target;
        const startHeightStyle = panel.style.height;
        const startMaxHeightStyle = panel.style.maxHeight;
        const startH = panel.getBoundingClientRect().height;
        ev.preventDefault();
        trySetPointerCapture(resizer, ev.pointerId);
        resizer.classList.add('resizing');
        panel.style.height = startH + 'px';
        panel.style.maxHeight = 'none';
        runtime().infoPanelDrag = {
            ...claimPointerDrag('info-resize', () => finishInfoPanelDrag(false)),
            resizer,
            panel,
            ref,
            pointerId: ev.pointerId,
            startY: ev.clientY,
            startH,
            maxH: infoPanelResizeMaxHeight(panel, resizer),
            startHeightStyle,
            startMaxHeightStyle
        };
    }

    /**
     * @param {number} height
     * @param {number} maxHeight
     * @returns {number}
     */
    function clampInfoPanelResizeHeight(height, maxHeight) {
        return Math.min(maxHeight, Math.max(INFO_PANEL_RESIZE_MIN_HEIGHT, height));
    }

    /** @param {PointerEvent} ev */
    function handleInfoResizerPointerMove(ev) {
        const drag = runtime().infoPanelDrag;
        if (drag === null || ev.pointerId !== drag.pointerId) return;
        const delta = drag.startY - ev.clientY;
        const newH = clampInfoPanelResizeHeight(
            drag.startH + delta,
            drag.maxH
        );
        drag.panel.style.height = newH + 'px';
        scheduleDiffMoveArrows();
    }

    /** @param {PointerEvent} ev */
    function handleInfoResizerPointerUp(ev) {
        const drag = runtime().infoPanelDrag;
        if (drag === null || ev.pointerId !== drag.pointerId) return;
        finishInfoPanelDrag(true);
    }

    /** @param {PointerEvent} ev */
    function handleInfoResizerPointerCancel(ev) {
        const drag = runtime().infoPanelDrag;
        if (drag === null || ev.pointerId !== drag.pointerId) return;
        finishInfoPanelDrag(false);
    }

    /** @param {boolean} saveHeight */
    function finishInfoPanelDrag(saveHeight) {
        const drag = runtime().infoPanelDrag;
        if (drag === null) return;
        runtime().infoPanelDrag = null;
        drag.release();
        drag.resizer.classList.remove('resizing');
        const height = drag.panel.getBoundingClientRect().height;
        if (saveHeight && Math.abs(height - drag.startH) >= 2) {
            applyInfoHeight(drag.ref, height);
        } else {
            drag.panel.style.height = drag.startHeightStyle;
            drag.panel.style.maxHeight = drag.startMaxHeightStyle;
            projectMountedInfoPanelHeights(drag.panel);
        }
        tryReleasePointerCapture(drag.resizer, drag.pointerId);
        scheduleDiffMoveArrows();
    }

    /** @param {PointerEvent} ev */
    function handleOwnedLostPointerCapture(ev) {
        handlePinnedFieldResizePointerCancel(ev);
        handlePinnedFieldReorderPointerCancel(ev);
        handleInfoResizerPointerCancel(ev);
    }

    return Object.freeze({
        cancelOwnedDrags: cancelPointerDrag,
        handleInfoResizerAction,
        handleInfoResizerPointerCancel,
        handleInfoResizerPointerDown,
        handleInfoResizerPointerMove,
        handleInfoResizerPointerUp,
        handleOwnedLostPointerCapture,
        handlePinnedFieldReorderPointerCancel,
        handlePinnedFieldReorderPointerDown,
        handlePinnedFieldReorderPointerMove,
        handlePinnedFieldReorderPointerUp,
        handlePinnedFieldResizePointerCancel,
        handlePinnedFieldResizePointerDown,
        handlePinnedFieldResizePointerMove,
        handlePinnedFieldResizePointerUp,
        resetRuntime
    });
})();

export { TraceActionDrags };
