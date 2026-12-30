import { planGraphIndex } from './01_plan_graph.js';
import { RuleRefs, TraceStore } from './02_trace_store.js';
import { currentTraceStore } from './12_trace_access.js';
import { planGraphViewForContainer } from './17_plan_runtime.js';
import { treeMaterializerForContainer } from './17_tree_runtime.js';
import { activeDiffResultForRender } from './22_diff_state.js';
import { diffRuntime } from './22_diff_runtime.js';
import { InfoTargetController } from './09_info_target_controller.js';
import { TraceActionBoundary } from './11_action_contracts.js';
import { createFrameSlot, scheduleRuntimeTimeout } from './12_runtime_jobs.js';

/** @import { CollapsedLabelLens, DelayedInfoTargetHover } from './types/actions' */
/** @import { PlanNodeId, RuleRef } from './types/model' */

/* Collapsed-label and info-target hover projection ownership. */

const TraceActionHover = (function() {
    /** @type {HTMLElement | null} */
    let collapsedLabelLensSource = null;
    /** @type {CollapsedLabelLens | null} */
    let collapsedLabelLens = null;
    const collapsedLabelLensFrame = createFrameSlot('focused-collapsed-label-lens');
    /** @type {HTMLElement | null} */
    let focusedLabelSource = null;
    const INFO_TARGET_CONTROL_HOVER_DELAY_MS = 200;
    const COLLAPSED_RULE_LENS_ANCHOR_Y = 16;
    const COLLAPSED_STAGE_LENS_ANCHOR_Y = 17;
    /** @type {DelayedInfoTargetHover | null} */
    let delayedInfoTargetHover = null;

    /**
     * @param {EventTarget | null} target
     * @returns {HTMLElement | null}
     */
    function collapsedLabelSource(target) {
        return /** @type {HTMLElement | null | undefined} */ (TraceActionBoundary.eventElement(target)?.closest(
            '.stage-col, .rule-cell.collapsed'
        )) ?? null;
    }

    /**
     * @param {HTMLElement} source
     * @returns {HTMLElement}
     */
    function collapsedLabelTextEl(source) {
        /** @type {string} */
        let selector;
        if (source.classList.contains('stage-col')) {
            selector = '.stage-col-text[data-search-label]';
        } else {
            selector = '.rule-col-text[data-search-label]';
        }
        const label = /** @type {HTMLElement | null} */ (source.querySelector(selector));
        if (label === null) throw new Error('Collapsed trace label is missing');
        return label;
    }

    /**
     * @param {HTMLElement} source
     * @returns {string}
     */
    function collapsedLabelText(source) {
        const text = collapsedLabelTextEl(source).dataset.searchLabel;
        if (text === undefined) throw new Error('Collapsed trace label has no search label');
        return text;
    }

    /** @returns {CollapsedLabelLens} */
    function ensureCollapsedLabelLens() {
        if (collapsedLabelLens !== null) return collapsedLabelLens;

        const overlay = document.createElement('div');
        overlay.className = 'collapsed-label-overlay';
        overlay.setAttribute('aria-hidden', 'true');

        const element = document.createElement('div');
        element.className = 'collapsed-label-lens';
        element.hidden = true;
        const label = document.createElement('span');
        element.appendChild(label);
        overlay.appendChild(element);
        document.body.appendChild(overlay);

        collapsedLabelLens = { overlay, element, label };
        return collapsedLabelLens;
    }

    /**
     * @param {number} value
     * @param {number} min
     * @param {number} max
     * @returns {number}
     */
    function clampNumber(value, min, max) {
        if (max < min) return min;
        return Math.max(min, Math.min(max, value));
    }

    /**
     * @param {HTMLElement} source
     * @param {DOMRect} sourceRect
     * @returns {number}
     */
    function collapsedLabelAnchorY(source, sourceRect) {
        if (source.classList.contains('stage-col')) {
            return sourceRect.top + COLLAPSED_STAGE_LENS_ANCHOR_Y;
        }
        return sourceRect.top + COLLAPSED_RULE_LENS_ANCHOR_Y;
    }

    /**
     * @param {HTMLElement} source
     * @param {HTMLDivElement} lens
     * @param {HTMLElement} traceEl
     * @returns {boolean}
     */
    function positionCollapsedLabelLens(source, lens, traceEl) {
        if (source.getClientRects().length === 0) return false;

        const sourceRect = source.getBoundingClientRect();
        const traceRect = traceEl.getBoundingClientRect();
        const gap = 10;

        lens.style.transform = 'translate(-9999px, -9999px)';
        lens.hidden = false;
        const lensRect = lens.getBoundingClientRect();
        const lensWidth = Math.ceil(lensRect.width);
        const lensHeight = Math.ceil(lensRect.height);

        const sourceLeft = sourceRect.left;
        const sourceRight = sourceRect.right;
        const anchorY = collapsedLabelAnchorY(source, sourceRect);
        const viewportLeft = traceRect.left + gap;
        const viewportRight = traceRect.right - gap;
        const viewportTop = gap;
        const viewportBottom = window.innerHeight - gap;

        let left = sourceRight + gap;
        if (left + lensWidth > viewportRight) left = sourceLeft - lensWidth - gap;
        left = clampNumber(left, viewportLeft, viewportRight - lensWidth);

        let top = anchorY - lensHeight / 2;
        top = clampNumber(top, viewportTop, viewportBottom - lensHeight);

        lens.style.transform = 'translate(' + Math.round(left) + 'px, ' + Math.round(top) + 'px)';
        return true;
    }

    /** @param {HTMLElement} source */
    function showCollapsedLabelLens(source) {
        const text = collapsedLabelText(source);
        if (!text) {
            hideCollapsedLabelLens();
            return;
        }

        const traceEl = /** @type {HTMLElement | null} */ (source.closest('.trace'));
        if (traceEl === null) throw new Error('Collapsed trace label is outside the trace');
        const lens = ensureCollapsedLabelLens();

        collapsedLabelLensSource = source;
        lens.label.textContent = text;
        lens.element.setAttribute('title', text);
        if (!positionCollapsedLabelLens(source, lens.element, traceEl)) hideCollapsedLabelLens();
    }

    /** @param {HTMLElement} source */
    function scheduleFocusedCollapsedLabelLens(source) {
        // The latest focus target wins within one frame.
        focusedLabelSource = source;
        collapsedLabelLensFrame.schedule(function() {
            const focused = focusedLabelSource;
            focusedLabelSource = null;
            if (focused === null || !focused.isConnected ||
                !focused.contains(document.activeElement)) return;
            showCollapsedLabelLens(focused);
        });
    }

    /** @param {HTMLElement} [source] */
    function hideCollapsedLabelLens(source) {
        if (source !== undefined && source !== collapsedLabelLensSource) return;
        if (collapsedLabelLens !== null) collapsedLabelLens.element.hidden = true;
        collapsedLabelLensSource = null;
    }

    function removeCollapsedLabelLens() {
        collapsedLabelLensFrame.cancel();
        focusedLabelSource = null;
        hideCollapsedLabelLens();
        collapsedLabelLens?.overlay.remove();
        collapsedLabelLens = null;
        collapsedLabelLensSource = null;
    }

    function hideTimelineHints() {
        focusedLabelSource = null;
        hideCollapsedLabelLens();
    }

    /** @param {PointerEvent} ev */
    function handlePointerMove(ev) {
        if (ev.buttons || ev.pointerType === 'touch') {
            previewPeers(null);
            return;
        }
        const source = collapsedLabelSource(ev.target);
        if (source && source !== collapsedLabelLensSource) showCollapsedLabelLens(source);
    }

    /** @returns {boolean} */
    function cancelDelayedInfoTargetHover() {
        if (delayedInfoTargetHover === null) return false;
        clearTimeout(delayedInfoTargetHover.timer);
        delayedInfoTargetHover = null;
        return true;
    }

    /** @param {EventTarget | null} target */
    function enterInfoTarget(target) {
        // Highlight at once. Only move a hidden destination after a short
        // pause so crossing a tab strip or a diagram cannot make the plan jump.
        const host = InfoTargetController.handleInfoTargetMouseOver(target);
        if (!host) return;
        cancelDelayedInfoTargetHover();
        /** @type {DelayedInfoTargetHover} */
        const state = { host, timer: 0 };
        state.timer = scheduleRuntimeTimeout(function() {
            if (delayedInfoTargetHover !== state) return;
            delayedInfoTargetHover = null;
            InfoTargetController.previewInfoTarget(host);
        }, INFO_TARGET_CONTROL_HOVER_DELAY_MS);
        delayedInfoTargetHover = state;
    }

    /** @param {MouseEvent | FocusEvent} ev */
    function leaveInfoTarget(ev) {
        const host = delayedInfoTargetHover?.host;
        if (host && host.contains(TraceActionBoundary.eventElement(ev.target)) &&
                !host.contains(TraceActionBoundary.eventElement(ev.relatedTarget))) {
            cancelDelayedInfoTargetHover();
        }
        InfoTargetController.handleInfoTargetMouseOut(ev.target, ev.relatedTarget);
    }

    const peerFrame = createFrameSlot('operator-hover');
    /** @type {HTMLElement | null} */
    let hoverSource = null;
    /** @type {HTMLElement[]} */
    const peers = [];

    /**
     * @param {EventTarget | null} target
     * @returns {HTMLElement | null}
     */
    function operatorRow(target) {
        return /** @type {HTMLElement | null | undefined} */ (TraceActionBoundary.eventElement(target)?.closest(
            '.tree-node-row[data-node-id], .plan-graph-card[data-node-id]')) ?? null;
    }
    /** @param {HTMLElement} row */
    function mountedOperator(row) {
        const container = row.closest('.rule-tree-wrap');
        if (!container) return null;
        const view = planGraphViewForContainer(container) ?? treeMaterializerForContainer(container)?.state;
        const node = view && planGraphIndex(view.tree).nodes.get(/** @type {PlanNodeId} */ (row.dataset.nodeId));
        return node ? { node, ref: view.ref, container } : null;
    }
    function clearPeers() {
        for (const row of peers) row.classList.remove('operator-peer');
        peers.length = 0;
    }
    // Scan only rendered rows of the two relevant IDs, once per frame.
    // No decodes, layout measurements, reveal calls or per-plan listeners.
    function showPeers() {
        clearPeers();
        if (!hoverSource?.isConnected || hoverSource.closest('[inert]')) return;
        const source = mountedOperator(hoverSource);
        if (!source) return;
        const store = currentTraceStore();
        const { diffA, diffB } = diffRuntime();
        const result = activeDiffResultForRender();
        const same = /** @param {RuleRef} ref @param {RuleRef | null} other */ (ref, other) => RuleRefs.same(other, ref.si, ref.gi, ref.ri);
        const side = same(source.ref, diffA) ? 'a' : same(source.ref, diffB) ? 'b' : null;
        const other = side === 'a' ? diffB : diffA;
        const match = side && result?.[side].nodes.get(source.node.id)?.match;
        const target = match == null ? null : result?.matches[match][side === 'a' ? 'b' : 'a'];
        const ids = new Set([source.node.id]);
        if (target) ids.add(target);
        const series = TraceStore.planSeries(store, source.ref);
        const root = hoverSource.closest('.fullscreen-rule, #trace-root');
        if (!root) return;
        for (const id of ids) {
            for (const row of /** @type {NodeListOf<HTMLElement>} */ (root.querySelectorAll('[data-node-id="' + window.CSS.escape(id) + '"]'))) {
                const peer = mountedOperator(row);
                if (!peer || source.container === peer.container) continue;
                // The explicit matcher also works across queries and local IDs.
                if (side && same(peer.ref, other)) {
                    if (target !== id) continue;
                } else if (source.node.generatedId || peer.node.generatedId || id !== source.node.id ||
                    source.node.op !== peer.node.op || TraceStore.planSeries(store, peer.ref) !== series) continue;
                row.classList.add('operator-peer');
                peers.push(row);
            }
        }
    }
    /** @param {HTMLElement | null} source */
    function previewPeers(source) {
        if (hoverSource === source) return;
        hoverSource = source;
        peerFrame.schedule(showPeers);
    }

    /** @param {MouseEvent} ev */
    function handleMouseOver(ev) {
        previewPeers(ev.buttons ? null : operatorRow(ev.target));
        if (!ev.buttons) enterInfoTarget(ev.target);
    }

    /** @param {MouseEvent} ev */
    function handleMouseOut(ev) {
        if (hoverSource) previewPeers(ev.buttons ? null : operatorRow(ev.relatedTarget));
        const labelSource = collapsedLabelSource(ev.target);
        if (labelSource !== null) {
            const labelRelated = TraceActionBoundary.eventElement(ev.relatedTarget);
            if (labelRelated === null || !labelSource.contains(labelRelated)) {
                hideCollapsedLabelLens(labelSource);
            }
        }

        leaveInfoTarget(ev);
    }

    /** @param {FocusEvent} ev */
    function handleFocusIn(ev) {
        if (document.activeElement?.matches(':focus-visible')) enterInfoTarget(ev.target);
        const labelSource = collapsedLabelSource(ev.target);
        if (labelSource !== null && document.activeElement?.matches(':focus-visible')) {
            showCollapsedLabelLens(labelSource);
            scheduleFocusedCollapsedLabelLens(labelSource);
        } else {
            hideCollapsedLabelLens();
        }
    }

    /** @param {FocusEvent} ev */
    function handleFocusOut(ev) {
        leaveInfoTarget(ev);
        const labelSource = collapsedLabelSource(ev.target);
        if (labelSource === null) return;
        const related = TraceActionBoundary.eventElement(ev.relatedTarget);
        if (related !== null && labelSource.contains(related)) return;
        hideCollapsedLabelLens(labelSource);
    }

    function resetProjection() {
        peerFrame.cancel();
        hoverSource = null;
        clearPeers();
        cancelDelayedInfoTargetHover();
        removeCollapsedLabelLens();
    }

    return Object.freeze({
        cancelDelayedInfoTargetHover,
        handleFocusIn,
        handleFocusOut,
        handleMouseOut,
        handleMouseOver,
        handlePointerMove,
        hideTimelineHints,
        resetProjection
    });
})();

export { TraceActionHover };
