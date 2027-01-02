import { syncGraphControls, toggleGraphSize } from './10_info_graph_navigation.js';
import { scheduleRenderWork } from './12_runtime_jobs.js';
import {
    planGraphTargetViewsForSource,
    planGraphViewForContainer,
    planTargetView,
    visiblePlanNodeElements
} from './17_plan_runtime.js';
import { syncDiagramCaption, syncDiagramComparisons } from './18_rule_graph_changes.js';
import { scheduleTreeOutline } from './17_tree_outline.js';

/** @import { ActiveInfoHighlight, ChangeHighlightEntry, InfoTargetContext, InfoTargetSet } from './types/details' */
/** @import { InfoGraphTarget, PlanNodeId, RuleRef } from './types/model' */
/** @import { PlanTargetView } from './types/plans' */
/** @import { TreeIdScope, TreeTarget } from './types/tree' */

/* Operators of the comparison's current change, per mounted plan view. */

const InfoTargetController = (function() {
    const targetHighlightClass = 'info-target-highlighted';
    /** @type {Set<Element>} */
    let activeTargetElements = new Set();
    /** @type {Set<Element>} */
    let activeReceivers = new Set();
    /** @type {Set<Element>} */
    let activePreviews = new Set();
    /** @type {ActiveInfoHighlight | null} */
    let activeHighlightRequest = null;
    /** @type {Map<string, ActiveInfoHighlight>} */
    const selectedTargets = new Map();
    // Keep the current change independent so leaving a preview restores
    // its outline, even if the virtual window changed during the preview.
    const changeHighlightClass = 'diff-change-current';
    /** @type {readonly ChangeHighlightEntry[]} */
    let changeEntries = [];
    /** @type {Set<Element>} */
    let changeElements = new Set();

    /**
     * @param {EventTarget | null} target
     * @returns {Element | null}
     */
    function eventElement(target) {
        if (target === null || !('closest' in target)) return null;
        return /** @type {Element} */ (target);
    }

    /**
     * @param {EventTarget | null} target
     * @returns {Node | null}
     */
    function eventNode(target) {
        if (target === null || !('nodeType' in target)) return null;
        return /** @type {Node} */ (target);
    }

    /**
     * @param {EventTarget | null} target
     * @returns {Element | null}
     */
    function closestInfoTargetHost(target) {
        return eventElement(target)?.closest('[data-info-targets]') ?? null;
    }

    /**
     * @param {Element} host
     * @returns {InfoGraphTarget[]}
     */
    function targetsFromHost(host) {
        const value = host.getAttribute('data-info-targets');
        if (value === null) throw new Error('Info target host is missing its targets');
        return /** @type {InfoGraphTarget[]} */ (JSON.parse(value));
    }

    /**
     * @param {Element} host
     * @returns {InfoGraphTarget | null}
     */
    function primaryTargetFromHost(host) {
        const value = host.getAttribute('data-info-primary-target');
        return value === null ? null : /** @type {InfoGraphTarget} */ (JSON.parse(value));
    }

    /**
     * @param {Element} host
     * @returns {TreeIdScope}
     */
    function idScopeFromHost(host) {
        const value = host.getAttribute('data-info-id-scope');
        return value === null ? '' : /** @type {TreeIdScope} */ (value);
    }

    /**
     * @param {Element} host
     * @param {string} name
     * @returns {number}
     */
    function coordinateFromHost(host, name) {
        const value = host.getAttribute(name);
        if (value === null) throw new Error('Info target is missing ' + name);
        return Number(value);
    }

    /**
     * @param {Element} host
     * @returns {InfoTargetContext}
     */
    function contextFromHost(host) {
        return {
            si: coordinateFromHost(host, 'data-si'),
            gi: coordinateFromHost(host, 'data-gi'),
            ri: coordinateFromHost(host, 'data-ri'),
            idScope: idScopeFromHost(host)
        };
    }

    /**
     * @param {InfoGraphTarget} target
     * @returns {string}
     */
    function targetKey(target) {
        return target.type + ':' + target.nodeId;
    }

    /**
     * @param {Element} host
     * @returns {InfoTargetSet}
     */
    function allHostTargets(host) {
        const primary = primaryTargetFromHost(host);
        /** @type {TreeTarget[]} */
        const result = [];
        /** @type {Set<string>} */
        const seen = new Set();
        /** @param {InfoGraphTarget} target */
        function append(target) {
            const key = targetKey(target);
            if (seen.has(key)) return;
            seen.add(key);
            result.push(target);
        }
        if (primary !== null) append(primary);
        for (const target of targetsFromHost(host)) append(target);
        if (result.length === 0) throw new Error('Info target host has no targets');
        const producer = host.getAttribute('data-info-producer');
        if (producer && result.length === 2) {
            const [a, b] = result;
            const [from, to] = a.nodeId === producer ? [a, b] : [b, a];
            from.connection = to.connection = { from: from.nodeId, to: to.nodeId };
        }
        return { primary, targets: result };
    }

    /**
     * @param {InfoTargetContext} context
     * @returns {string}
     */
    function treeContainerId(context) {
        const key = context.si + '-' + context.gi + '-' + context.ri;
        switch (context.idScope) {
            case '':
                return 'tree-' + key;
            case 'fs':
                return 'tree-fs-' + key;
            case 'fsdiff-a':
                return 'tree-fs-' + key + '-a';
            case 'fsdiff-b':
                return 'tree-fs-' + key + '-b';
        }
    }

    /**
     * @param {InfoTargetContext} context
     * @returns {PlanTargetView | null}
     */
    function targetTree(context) {
        return planTargetView(document.getElementById(treeContainerId(context))) ??
            planGraphTargetViewsForSource(context, context.idScope).at(0) ?? null;
    }

    /**
     * @param {Element} host
     * @param {boolean} active
     */
    function markCurrent(host, active) {
        if (host.classList.contains('info-target-current') === active) return;
        host.classList.toggle('info-target-current', active);
        syncDiagramCaption(host, active);
    }

    /**
     * @param {Set<Element>} previous
     * @param {Set<Element>} next
     * @param {string} name
     */
    function syncMarks(previous, next, name) {
        /** @type {Set<HTMLElement>} */
        const roots = new Set();

        /**
         * @param {Element} element
         * @param {boolean} on
         */
        function toggle(element, on) {
            element.classList.toggle(name, on);
            const root = /** @type {HTMLElement | null} */ (element.closest('.tree-root, .plan-graph-wrap'));
            if (root) roots.add(root);
        }
        for (const el of previous) if (!next.has(el)) toggle(el, false);
        for (const el of next) if (!previous.has(el)) toggle(el, true);
        for (const root of roots) {
            if (root.classList.contains('tree-root')) scheduleTreeOutline(root);
            else if (name === targetHighlightClass) planGraphViewForContainer(root)?.refresh();
        }
    }

    // Hover replaces the selection in its own pane only. Re-resolve the
    // producer's targets whenever the virtual window changes.
    function applyTargetHighlights() {
        if (!activeHighlightRequest && !selectedTargets.size && !activeTargetElements.size) return;
        /** @type {Set<Element>} */
        const next = new Set();
        /** @type {Set<Element>} */
        const receivers = new Set();
        /** @param {ActiveInfoHighlight} request */
        function collect(request) {
            const view = targetTree(request.context);
            if (!view) return;
            if (request.pendingReveal) schedulePendingReveal(request);
            if (request.targets[0].connection) {
                for (const target of request.targets) {
                    for (const element of view.visibleTargetElements([target])) {
                        next.add(element);
                        if (target.connection?.to === target.nodeId) receivers.add(element);
                    }
                }
            } else {
                for (const element of view.visibleTargetElements(request.targets)) next.add(element);
            }
        }
        const preview = activeHighlightRequest;
        if (preview) collect(preview);
        const previews = new Set(next);
        const key = preview && treeContainerId(preview.context);
        for (const [pane, pinned] of selectedTargets) {
            // The pressed control remains pinned while the preview owns the
            // ink on both ends of the link. Other panes keep their own ink.
            const current = pane !== key && !pinned.paused;
            markCurrent(pinned.host, current);
            if (current) collect(pinned);
        }
        syncMarks(activePreviews, previews, 'info-target-preview');
        activePreviews = previews;
        syncMarks(activeReceivers, receivers, 'info-target-receiver');
        activeReceivers = receivers;
        syncMarks(activeTargetElements, next, targetHighlightClass);
        activeTargetElements = next;
    }

    /** @param {Element} [host] */
    function clearTargetHighlights(host, commit = false) {
        if (!activeHighlightRequest) return;
        if (host !== undefined && activeHighlightRequest.host !== host) return;
        const previous = activeHighlightRequest;
        activeHighlightRequest = null;
        markCurrent(previous.host, false);
        previous.host.classList.remove('info-target-preview');
        previous.finishPreview?.(commit);
        // A click promotes the preview in selectHost, without painting the
        // old pin or tearing down the current targets in between.
        if (!commit) applyTargetHighlights();
    }

    /**
     * @param {Element} host
     * @param {boolean} selected
     */
    function markSelected(host, selected) {
        host.classList.toggle('info-target-selected', selected);
        if (!selected) markCurrent(host, false);
        const control = host.matches('button, [role="button"]') ? host : host.querySelector(':scope > .info-target-action');
        control?.setAttribute('aria-pressed', String(selected));
    }

    /**
     * @param {Element} host
     * @param {InfoTargetContext} context
     * @param {InfoTargetSet} model
     * @param {ActiveInfoHighlight['pendingReveal']} [pendingReveal]
     * @returns {ActiveInfoHighlight}
     */
    function selectHost(host, context, model,
        pendingReveal) {
        const key = treeContainerId(context);
        const previous = selectedTargets.get(key);
        if (previous) markSelected(previous.host, false);
        targetTree(context)?.clearPick();
        const request = { targets: model.targets, context, host, pendingReveal: pendingReveal ?? null };
        selectedTargets.set(key, request);
        markSelected(host, true);
        applyTargetHighlights();
        return request;
    }

    /** @param {Element} host */
    function selectInitialLink(host, reveal = true) {
        const context = contextFromHost(host);
        if (selectedTargets.has(treeContainerId(context))) return;
        const model = allHostTargets(host);
        selectHost(host, context, model, reveal ?
            view => view.revealTarget(model.targets[0], 'context', undefined, model.targets) : undefined);
    }

    // The info panel can mount before its plan. Replay the original action
    // once, preserving keyboard focus rules for user and authored links.
    /** @param {ActiveInfoHighlight} request */
    function schedulePendingReveal(request) {
        const { context, host } = request;
        const key = treeContainerId(context);
        scheduleRenderWork('initial-info-link:' + key, () => {
            if (selectedTargets.get(key) !== request || !host.isConnected || host.closest('[inert]')) return;
            const view = targetTree(context);
            if (!view) return;
            const reveal = request.pendingReveal;
            request.pendingReveal = null;
            reveal?.(view);
        });
    }

    /**
     * @param {Element | null} [within]
     * @returns {boolean}
     */
    function clearSelection(within) {
        let changed = false;
        for (const [key, request] of selectedTargets) {
            if (within && !within.contains(request.host)) continue;
            markSelected(request.host, false);
            selectedTargets.delete(key);
            changed = true;
        }
        if (activeHighlightRequest && (!within || within.contains(activeHighlightRequest.host))) {
            clearTargetHighlights();
            return true;
        }
        if (changed) applyTargetHighlights();
        return changed;
    }

    // Tracing an input directly in Graph temporarily replaces the pinned
    // diagram or note in that pane, just like previewing another note.

    /**
     * @param {Element} container
     * @param {boolean} active
     */
    function previewGraphConnection(container, active) {
        if (!selectedTargets.size) return;
        const pane = container.closest('.rule-exp-wrap');
        if (!pane) return;
        for (const request of selectedTargets.values()) {
            if (!pane.contains(request.host)) continue;
            request.paused = active;
            applyTargetHighlights();
            return;
        }
    }

    function applyChangeHighlights() {
        if (changeEntries.length === 0 && changeElements.size === 0) return;
        /** @type {Set<Element>} */
        const next = new Set();
        for (const entry of changeEntries) {
            const container = document.getElementById(entry.containerId);
            if (!container) continue;
            for (const element of visiblePlanNodeElements(container, entry.nodeIds)) next.add(element);
        }
        syncMarks(changeElements, next, changeHighlightClass);
        changeElements = next;
    }

    /** @param {readonly ChangeHighlightEntry[]} entries */
    function setChangeHighlight(entries) {
        changeEntries = entries;
        applyChangeHighlights();
    }

    function reapplyActiveTargetHighlights() {
        applyChangeHighlights();
        for (const [key, request] of selectedTargets) {
            if (!request.host.isConnected) selectedTargets.delete(key);
        }
        if (activeHighlightRequest && !activeHighlightRequest.host.isConnected) clearTargetHighlights();
        else applyTargetHighlights();
    }

    /**
     * @param {EventTarget | null} target
     * @returns {Element | null}
     */
    function handleInfoTargetMouseOver(target) {
        const host = closestInfoTargetHost(target);
        if (host === null || activeHighlightRequest?.host === host) return null;
        clearTargetHighlights();
        const context = contextFromHost(host);
        if (selectedTargets.get(treeContainerId(context))?.host === host) return null;
        const model = allHostTargets(host);
        activeHighlightRequest = { targets: model.targets, context, host };
        markCurrent(host, true);
        host.classList.add('info-target-preview');
        applyTargetHighlights();
        return host.getAttribute('data-info-target-hover-mode') === 'highlight' ? null : host;
    }

    /**
     * @param {readonly HTMLElement[]} elements
     * @returns {boolean}
     */
    function hasVisibleTarget(elements) {
        const first = elements.at(0);
        const pane = first?.closest('.plan-graph-viewport, .large-tree-container');
        if (!pane) return false;
        const bounds = pane.getBoundingClientRect();
        const header = pane.querySelector('.tree-pinned-header.visible')?.getBoundingClientRect();
        const top = header?.bottom ?? bounds.top;
        const right = bounds.left + pane.clientLeft + pane.clientWidth;
        const bottom = bounds.top + pane.clientTop + pane.clientHeight;
        return elements.some(element => {
            const box = (element.querySelector('.tree-label') ?? element).getBoundingClientRect();
            return box.top >= top - 1 && box.bottom <= bottom + 1 &&
                box.left >= bounds.left - 1 && box.left + Math.min(box.width, 56) <= right + 1;
        });
    }

    /** @param {Element} host */
    function previewInfoTarget(host) {
        const request = activeHighlightRequest;
        if (!request || request.host !== host || !host.isConnected || host.closest('[inert]') ||
                !host.getClientRects().length || !window.getSelection()?.isCollapsed) return;
        // A tab or subtree may cover more than one screen. Avoid panning
        // away from useful context just to show a different member.
        const view = targetTree(request.context);
        if (!view) return;
        const elements = view.visibleTargetElements(request.targets);
        if ((request.targets.length > 1 || elements.length > 1) && hasVisibleTarget(elements)) return;
        const preview = view.previewTarget(request.targets[0]);
        if (activeHighlightRequest === request) request.finishPreview = preview;
        else preview?.(false);
    }

    /**
     * @param {EventTarget | null} target
     * @param {EventTarget | null} relatedTarget
     */
    function handleInfoTargetMouseOut(target, relatedTarget) {
        const host = closestInfoTargetHost(target);
        const relatedNode = eventNode(relatedTarget);
        if (host === null || (relatedNode !== null && host.contains(relatedNode))) return;
        clearTargetHighlights(host);
    }

    function reset() {
        clearSelection();
        setChangeHighlight([]);
    }

    /**
     * @param {Element} host
     * @param {Event} event
     * @param {(ref: RuleRef) => void} showTree
     */
    function handleInfoTargetClick(host, event, showTree) {
        // Text drags can end with a click. Leave native selection and copy
        // intact, including selections that cross a widget boundary.
        const selection = window.getSelection();
        if (event instanceof window.MouseEvent && event.detail > 0 && selection && !selection.isCollapsed &&
                (host.contains(selection.anchorNode) || host.contains(selection.focusNode) ||
                    selection.containsNode(host, true))) return;
        event.preventDefault();
        event.stopPropagation();
        const definition = /** @type {PlanNodeId | null} */ (host.getAttribute('data-definition'));
        const owner = definition ? host.closest('[data-symbol-source]') : host;
        if (!owner) return;
        const context = contextFromHost(owner);
        const key = treeContainerId(context);
        // A text representation has no operator anchors. An explicit link
        // opens the structural view. Merely hovering must never change modes.
        if (document.getElementById(key)?.dataset.planMode === 'text') showTree(context);
        else if (!definition && selectedTargets.get(key)?.host === host) {
            clearTargetHighlights();
            clearSelection(host);
            return;
        }
        const symbol = host.getAttribute('data-symbol-id');
        const target = definition ? { type: /** @type {const} */ ('node'), nodeId: definition, ...(symbol && { symbol }) } : null;
        const hostTargets = target ? { targets: [target], primary: target } : allHostTargets(host);
        const primary = hostTargets.primary ?? hostTargets.targets[0];
        const view = targetTree(context);
        clearTargetHighlights(undefined, !!view && activeHighlightRequest?.host === host);
        // The info pane can become interactive before its virtual plan
        // mounts. Keep the click and reveal it when the plan becomes ready.
        // A label can scroll out of the virtual window during its own jump.
        const origin = definition ? host.closest('.rule-tree-wrap') ?? host : host;
        const previousFocus = document.activeElement;
        const request = selectHost(origin, context, hostTargets, view ? undefined : reveal);
        if (view) reveal(view);
        /** @param {PlanTargetView} plan */
        function reveal(plan) {
            plan.revealTarget(primary, definition ? 'definition' : 'context', element => {
                // A pending plan can finish after the user tabs or clicks elsewhere.
                if (selectedTargets.get(key) !== request || !origin.isConnected || document.activeElement !== previousFocus) return;
                if (!element.hasAttribute('tabindex')) element.tabIndex = -1;
                element.focus({ preventScroll: true });
            }, definition ? undefined : hostTargets.targets);
        }
    }

    /** @param {ParentNode} root */
    function syncInfoControls(root) {
        syncGraphControls(root);
        syncDiagramComparisons(root);
        const selected = '.info-tab-item.active, .info-switcher-option.active';
        for (const tab of /** @type {NodeListOf<HTMLElement>} */ (root.querySelectorAll(selected))) {
            const strip = /** @type {HTMLElement | null} */ (tab.closest('[role="tablist"]'));
            if (!strip || strip.scrollWidth <= strip.clientWidth) continue;
            // Pinned tabs can have their own offset parent. Compare both
            // boxes in viewport coordinates and scroll only the tab strip.
            const host = strip.getBoundingClientRect();
            const item = tab.getBoundingClientRect();
            const left = item.left - host.left - 3;
            const right = item.right - host.right + 3;
            if (left < 0 || item.width + 6 > host.width) strip.scrollLeft += left;
            else if (right > 0) strip.scrollLeft += right;
        }
    }

    return {
        clearSelection,
        toggleGraphSize,
        handleInfoTargetClick,
        handleInfoTargetMouseOut,
        handleInfoTargetMouseOver,
        previewInfoTarget,
        previewGraphConnection,
        reapplyActiveTargetHighlights,
        releaseInfoHosts: clearSelection,
        selectInitialLink,
        reset,
        syncInfoControls,
        setChangeHighlight
    };
})();

export { InfoTargetController };
