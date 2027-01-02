import { planGraphIndex } from './01_plan_graph.js';
import { htmlEscape, revealInlineRange } from './04_core_services.js';
import { InfoTargetController } from './09_info_target_controller.js';
import { traceNodeFieldAvailableMap } from './12_trace_access.js';
import {
    activePinnedFieldKeys,
    activePinnedFieldWidthTotal,
    pinnedFieldWidthForKey
} from './12_trace_field_preferences.js';
import { reconcileTreeProjection } from './17_tree_dom.js';
import {
    TREE_MAX_MOUNTED_ROWS,
    TREE_VIRTUAL_OVERSCAN_PX,
    TreeExpansionLimitError,
    setTreeSessionFieldRowsCollapsed,
    setTreeSessionNodeCollapsed,
    treeRowModelFieldRowsVisible,
    treeOccurrenceId,
    treeEstimateTextWidth,
    treeSessionForRule
} from './17_tree_model.js';
import {
    buildTreeProjection,
    buildTreeRows,
    treePinnedHeaderHtml,
    treeRowIndexAtOffset,
    treeRowKey
} from './17_tree_projection.js';
import { mountTreeReferences } from './17_tree_references.js';
import { clearPlanSelection, graphSession } from './17_plan_view_state.js';
import { scheduleTreeOutline } from './17_tree_outline.js';
import { TreeMaterializers, treeMaterializerForContainer } from './17_tree_runtime.js';
import { reactivateActiveSearchMatchForRule } from './21_search_projection.js';

/** @import { PlanNode, PlanNodeId, RuleRef } from './types/model' */
/** @import { PlanDiffRenderOptions } from './types/plans' */
/** @import { TreeActionContext, TreeAnchor, TreeAnchorKey, TreeBuildOptions, TreeIdScope } from './types/tree' */
/** @import { TreeMaterializer, TreeNodeRow, TreeProjection, TreeRenderState, TreeRow } from './types/tree' */
/** @import { TreeRowKey, TreeRowModel, TreeRowRange, TreeScrollBlock, TreeSession, TreeTarget } from './types/tree' */
/** @import { TreeTargetRange, TreeViewportRange } from './types/tree' */

/* Virtual plan-tree view lifecycle, materialization, actions, anchors, and targeting. */

/** @param {...Element} roots */
function disposeTreeMaterializersInSubtree(...roots) {
    /** @type {TreeMaterializer[]} */
    const retiring = [];
    TreeMaterializers.forEach(function(materializer) {
        const container = materializer.state.container;
        if (roots.some(root => root.contains(container))) retiring.push(materializer);
    });
    // Capture every anchor before any disposal writes: one layout, not one per tree.
    for (const materializer of retiring) saveTreeMaterializerPaneAnchor(materializer.state);
    for (const materializer of retiring) TreeMaterializers.dispose(materializer);
}

function disposeAllTreeMaterializers() {
    TreeMaterializers.forEach(TreeMaterializers.dispose);
}

// Row widths depend on a comparison's decorations (changed-field chips).
/** @type {WeakMap<object, number>} */
const decorationIdentities = new WeakMap();
let nextDecorationIdentity = 1;

/**
 * @param {TreeRenderState['rowDecorations']} decorations
 * @returns {number}
 */
function decorationIdentity(decorations) {
    if (decorations === null) return 0;
    let identity = decorationIdentities.get(decorations);
    if (identity === undefined) decorationIdentities.set(decorations, identity = nextDecorationIdentity++);
    return identity;
}

/**
 * @param {TreeSession} session
 * @param {boolean} showFields
 * @param {boolean} showPinned
 * @param {number} pinnedWidth
 * @param {TreeRenderState['rowDecorations']} decorations
 * @returns {string}
 */
function virtualTreeRowModelSignature(session, showFields, showPinned, pinnedWidth, decorations) {
    return JSON.stringify([
        showFields,
        showPinned,
        activePinnedFieldKeys(),
        pinnedWidth,
        session.version,
        decorationIdentity(decorations)
    ]);
}

/**
 * @param {TreeRenderState} state
 * @returns {TreeRowModel}
 */
function buildVirtualTreeRows(state, recover = false) {
    const pinnedWidth = state.showPinned ? activePinnedFieldWidthTotal() : 0;
    const signature = virtualTreeRowModelSignature(
        state.session,
        state.showFields,
        state.showPinned,
        pinnedWidth,
        state.rowDecorations
    );
    if (state.rowModelSignature === signature) return state.rowModel;
    const build = recover ? buildRestoredTreeRows : buildTreeRows;
    const before = state.session.version;
    const model = build(state.tree, state.session, {
        showFields: state.showFields,
        showPinned: state.showPinned,
        pinnedWidth: pinnedWidth,
        rowDecorations: state.rowDecorations
    });
    state.rowModel = model;
    state.rowModelSignature = virtualTreeRowModelSignature(state.session, state.showFields, state.showPinned, pinnedWidth,
        state.rowDecorations);
    if (state.session.version !== before) TreeMaterializers.get(state.rootEl)?.references.notify(
        'Shared expansions were reset to keep the displayed graph within the row limit.'
    );
    state.renderedStart = -1;
    state.renderedEnd = -1;
    return model;
}

/**
 * @param {HTMLElement} container
 * @param {PlanNode} tree
 * @param {RuleRef} ref
 * @param {string} ruleKeyValue
 * @param {TreeAnchorKey} anchorKey
 * @param {TreeIdScope} idScope
 * @param {boolean} showFields
 * @param {boolean} showPinned
 * @param {string} query
 * @param {PlanDiffRenderOptions} [renderOptions]
 * @returns {TreeMaterializer}
 */
function renderVirtualTree(
    container,
    tree,
    ref,
    ruleKeyValue,
    anchorKey,
    idScope,
    showFields,
    showPinned,
    query,
    renderOptions
) {
    const previousMaterializer = TreeMaterializers.get(container);
    const previous = previousMaterializer ? previousMaterializer.state : null;
    if (previous) saveTreeMaterializerPaneAnchor(previous);

    const session = treeSessionForRule(ref);
    const pinnedWidth = showPinned ? activePinnedFieldWidthTotal() : 0;
    const rowDecorations = renderOptions ? renderOptions.rowDecorations : null;
    const signature = virtualTreeRowModelSignature(
        session,
        showFields,
        showPinned,
        pinnedWidth,
        rowDecorations
    );
    const sessionVersion = session.version;
    const model = previous &&
        previous.tree === tree &&
        previous.session === session &&
        previous.rowModelSignature === signature
        ? previous.rowModel
        : buildRestoredTreeRows(tree, session, {
            showFields: showFields,
            showPinned: showPinned,
            pinnedWidth: pinnedWidth,
            rowDecorations: rowDecorations
        });
    if (previousMaterializer) TreeMaterializers.dispose(previousMaterializer);

    // Share the first line with the floating tools when the heading fits.
    // The width remains valid through resizes without any layout reads.
    const head = showPinned && pinnedWidth ? pinnedWidth + 64 : treeEstimateTextWidth(tree.l) + 56;
    container.parentElement?.style.setProperty('--tree-head-width', head + 'px');
    container.classList.add('large-tree-container');
    container.innerHTML =
        treePinnedHeaderHtml(ruleKeyValue, showPinned, model.minWidth, renderOptions?.peerPinned) +
        '<div class="tree-root large-tree-root' +
        (showPinned ? ' pinned-active' : '') +
        '" id="treeroot-' + htmlEscape(ruleKeyValue) +
        '" style="height:' + model.totalHeight +
        'px;min-width:' + model.minWidth + 'px">' +
        '<div class="tree-virtual-rows"></div>' +
        '<svg class="tree-outlines" aria-hidden="true" focusable="false"></svg></div>';

    const root = /** @type {HTMLElement | null} */ (container.querySelector('.tree-root'));
    const rows = root ? /** @type {HTMLElement | null} */ (root.querySelector('.tree-virtual-rows')) : null;
    if (!root || !rows) throw new Error('Tree render shell is incomplete');

    /** @type {TreeRenderState} */
    let state;
    /** @type {EventListener} */
    const scrollListener = function() {
        const preview = state.previewScroll;
        if (preview && (container.scrollTop !== preview.top || container.scrollLeft !== preview.left)) {
            state.previewScroll = null;
        }
        saveTreeMaterializerPaneAnchor(state);
        renderVirtualTreeVisibleRows(state, false);
    };
    const resizeObserver = new ResizeObserver(function() {
        if (state.showPinned && treePaneHasGeometry(state)) {
            const offset = initialColumnOffset(container, pinnedWidth);
            if (offset !== state.columnOffset) {
                const previous = state.columnOffset;
                state.columnOffset = offset;
                // Keep the first field in place if the reader scrolled back to it.
                if (!previous || container.scrollLeft) container.scrollLeft += offset - previous;
                saveTreeMaterializerPaneAnchor(state);
            }
        }
        renderVirtualTreeVisibleRows(state, false);
        if (root.querySelector('.tree-outlines path')) scheduleTreeOutline(root);
    });
    state = {
        referenceBack: null,
        tree: tree,
        ref: ref,
        anchorKey: anchorKey,
        idScope: idScope,
        container: container,
        session: session,
        pick: graphSession(ref, anchorKey, idScope !== '').pick,
        showFields: showFields,
        showPinned: showPinned,
        columnOffset: initialColumnOffset(container, pinnedWidth),
        columnJump: /** @type {HTMLButtonElement | null | undefined} */ (container.parentElement?.querySelector('.tree-column-jump')) ?? null,
        query: query,
        rowDecorations: rowDecorations,
        availableFields: traceNodeFieldAvailableMap(),
        rowModel: model,
        rowModelSignature: virtualTreeRowModelSignature(session, showFields, showPinned, pinnedWidth, rowDecorations),
        renderedStart: -1,
        renderedEnd: -1,
        parentByNodeId: null,
        rootEl: root,
        rowsEl: rows,
        paneAnchor: null,
        previewScroll: null,
        parkedFocus: null,
        currentNodeId: null
    };
    const noteCurrentRow = /** @param {Event} event */ (event) => {
        const element = event.target instanceof window.Element ? event.target.closest('[data-tree-row]') : null;
        const row = element ? state.rowModel.rows[Number(element.getAttribute('data-tree-row'))] : undefined;
        if (row) state.currentNodeId = row.node.id;
    };
    // Row DOM is replaced with the shell, which releases these listeners.
    rows.addEventListener('pointerdown', noteCurrentRow);
    rows.addEventListener('focusin', noteCurrentRow);
    const materializer = createTreeMaterializer(state, resizeObserver, scrollListener);
    TreeMaterializers.attach(materializer);
    container.addEventListener('scroll', scrollListener, { passive: true });
    resizeObserver.observe(container);
    state.rootEl.style.minWidth = state.rowModel.minWidth + 'px';
    restoreTreeMaterializerPaneAnchor(state);
    // A focused review takes precedence over the first automatic change.
    const initial = state.pick.selected ?? (anchorKey !== 'plain' ? renderOptions?.initialFocus?.[0] : undefined);
    if (initial !== undefined && state.paneAnchor === null &&
            treePaneHasGeometry(state) && planGraphIndex(tree).nodes.has(initial)) {
        materializer.revealTarget({ type: 'node', nodeId: initial, ...(state.pick.symbol && { symbol: state.pick.symbol }) }, 'center');
    }
    renderVirtualTreeVisibleRows(state, true);
    if (sessionVersion !== session.version) materializer.references.notify(
        'Shared expansions were reset to keep the displayed graph within the row limit.'
    );
    saveTreeMaterializerPaneAnchor(state);
    return materializer;
}

/**
 * @param {PlanNode} tree
 * @param {TreeSession} session
 * @param {TreeBuildOptions} options
 * @returns {TreeRowModel}
 */
function buildRestoredTreeRows(tree, session, options) {
    try {
        return buildTreeRows(tree, session, options);
    } catch (error) {
        if (!(error instanceof TreeExpansionLimitError)) throw error;
        // A preserving reload or field preference change can make old local
        // expansions too large. Keep the compact graph and all primary state.
        session.expandedReferences.clear();
        const primaryKeys = new Set(Array.from(planGraphIndex(tree).nodes.keys(), id => treeOccurrenceId(id)));
        for (const key of session.openFieldRows) if (!primaryKeys.has(key)) session.openFieldRows.delete(key);
        session.version++;
        return buildTreeRows(tree, session, options);
    }
}

/* Leave the operator and its first few levels visible on a narrow pane.
 * Start on a column boundary and leave the full table scrollable. */

/**
 * @param {HTMLElement} container
 * @param {number} width
 * @returns {number}
 */
function initialColumnOffset(container, width) {
    if (!width || !container.clientWidth) return 0;
    // Give operators room even when a producer pins several numeric columns.
    // Keep at least one column visible on a phone when it fits.
    const plan = Math.max(180, Math.min(325, container.clientWidth * 0.56));
    const excess = width - Math.max(0, container.clientWidth - plan);
    if (excess <= 0) return 0;
    let offset = 0;
    for (const key of activePinnedFieldKeys()) {
        offset += pinnedFieldWidthForKey(key);
        if (offset >= excess) break;
    }
    return offset + (/** @type {HTMLElement | null} */ (container.querySelector('.pinned-header-cell'))?.offsetLeft ?? 0);
}

/** @param {TreeRenderState} state */
function updateColumnJump(state) {
    const button = state.columnJump;
    if (!button) return;
    if (button.hidden !== !state.columnOffset) button.hidden = !state.columnOffset;
    if (button.hidden) return;
    const columns = state.container.scrollLeft >= state.columnOffset / 2;
    const label = columns ? 'Show pinned columns' : 'Show plan';
    if (button.title === label) return;
    button.title = label;
    button.setAttribute('aria-label', label);
    button.dataset.destination = columns ? 'columns' : 'plan';
    button.textContent = columns ? '← Columns' : 'Plan →';
}

/**
 * @param {TreeRenderState} state
 * @returns {number}
 */
function treePinnedHeaderHeight(state) {
    const header = /** @type {HTMLElement | null} */ (state.container.querySelector('.tree-pinned-header.visible'));
    if (!header) return 0;
    return header.offsetHeight;
}

/**
 * @param {TreeRenderState} state
 * @returns {TreeViewportRange}
 */
function treeMaterializerViewportRange(state) {
    const rootTop = state.rootEl.offsetTop;
    const occlusion = treePinnedHeaderHeight(state);
    const top = Math.max(0, state.container.scrollTop + occlusion - rootTop);
    const height = Math.max(
        0,
        state.container.clientHeight - occlusion
    );
    return {
        top: Math.min(state.rowModel.totalHeight, top),
        bottom: Math.min(state.rowModel.totalHeight, top + height)
    };
}

/**
 * @param {TreeRenderState} state
 * @returns {TreeProjection}
 */
function currentTreeProjection(state) {
    return buildTreeProjection(
        state.rowModel,
        treeMaterializerViewportRange(state),
        TREE_VIRTUAL_OVERSCAN_PX,
        TREE_MAX_MOUNTED_ROWS
    );
}

/**
 * @param {TreeRenderState} state
 * @param {boolean} force
 */
function renderVirtualTreeVisibleRows(state, force) {
    if (!treePaneHasGeometry(state)) return;
    if (state.paneAnchor !== treeSessionAnchor(state.session, state.anchorKey)) {
        restoreTreeMaterializerPaneAnchor(state);
    }
    updateColumnJump(state);
    const back = state.referenceBack;
    if (back && !state.previewScroll) {
        const index = state.rowModel.rowIndexByKey.get(back.destination);
        const row = index === undefined ? undefined : state.rowModel.rows[index];
        const viewport = treeMaterializerViewportRange(state);
        if (!row || row.top >= viewport.bottom || row.top + row.height <= viewport.top ||
                !treeAnchorWouldMove(state, back.anchor)) state.referenceBack = null;
    }
    const projection = currentTreeProjection(state);
    if (!force &&
            state.renderedStart === projection.start &&
            state.renderedEnd === projection.end &&
            !projection.error) {
        TreeMaterializers.get(state.rootEl)?.references.refresh();
        return;
    }
    const active = document.activeElement;
    const focusedRow = active && state.rowsEl.contains(active) ? active.closest('[data-tree-row]') : null;
    // DOM row indexes name the current model only while a window is rendered.
    const parked = active && focusedRow ? {
        key: state.renderedStart < 0 ? null : treeRowKey(state.rowModel.rows[Number(focusedRow.getAttribute('data-tree-row'))]),
        index: Array.from(focusedRow.querySelectorAll(TREE_FOCUSABLE)).indexOf(active)
    } : null;
    reconcileTreeProjection(state, projection, force);
    state.renderedStart = projection.start;
    state.renderedEnd = projection.end;
    if (parked && !active?.isConnected) {
        // A removed row takes focus to <body>, which ends keyboard scrolling of
        // this pane. The pane holds focus until that row is mounted again.
        state.parkedFocus = parked;
        state.container.tabIndex = -1;
        focusRecycledTreeRow(state, state.container);
    }
    restoreParkedTreeRowFocus(state);
    InfoTargetController.reapplyActiveTargetHighlights();
    reactivateActiveSearchMatchForRule(state.ref.si, state.ref.gi, state.ref.ri);
    TreeMaterializers.get(state.rootEl)?.references.refresh();
    if (state.pick.selected !== null || state.pick.connection || state.rootEl.classList.contains('text-selecting') ||
            state.rootEl.querySelector('.tree-outlines path')) scheduleTreeOutline(state.rootEl);
}

const TREE_FOCUSABLE = 'button, [tabindex="0"]';

// Firefox and WebKit can clear the selection on either focus transfer.
// Use the range boundaries for Select All. WebKit normalizes anchorNode
// and focusNode to the visible rows even when the range spans the root.

/**
 * @param {TreeRenderState} state
 * @param {HTMLElement} target
 */
function focusRecycledTreeRow(state, target) {
    const selection = window.getSelection();
    const range = selection && !selection.isCollapsed && selection.rangeCount === 1
        ? selection.getRangeAt(0) : null;
    const owned = range && state.rootEl.contains(range.commonAncestorContainer);
    const reversed = owned && selection?.anchorNode === range.endContainer && selection.anchorOffset === range.endOffset;
    target.focus({ preventScroll: true });
    if (!owned || !selection?.isCollapsed) return;
    const { startContainer, startOffset, endContainer, endOffset } = range;
    if (reversed) selection.setBaseAndExtent(endContainer, endOffset, startContainer, startOffset);
    else selection.setBaseAndExtent(startContainer, startOffset, endContainer, endOffset);
}

/** @param {TreeRenderState} state */
function restoreParkedTreeRowFocus(state) {
    const parked = state.parkedFocus;
    if (parked === null) return;
    if (document.activeElement !== state.container) {
        state.parkedFocus = null;
        return;
    }
    const index = parked.key === null ? -1 : findTreeRowIndexByKey(state, parked.key);
    const target = /** @type {HTMLElement | undefined} */ (state.rowsEl.querySelector('[data-tree-row="' + index + '"]')
        ?.querySelectorAll(TREE_FOCUSABLE)[parked.index]);
    if (!target) return;
    state.parkedFocus = null;
    focusRecycledTreeRow(state, target);
}

/**
 * @param {TreeRenderState} state
 * @param {TreeRowRange} range
 * @returns {TreeViewportRange}
 */
function treeMaterializerRowRangeBounds(state, range) {
    const first = state.rowModel.rows[range.start];
    const last = state.rowModel.rows[range.end - 1];
    return {
        top: first.top,
        bottom: last.top + last.height
    };
}

/**
 * @param {TreeRenderState} state
 * @param {ResizeObserver} resizeObserver
 * @param {EventListener} scrollListener
 * @returns {TreeMaterializer}
 */
function createTreeMaterializer(state, resizeObserver, scrollListener) {
    /** @type {TreeMaterializer} */
    const materializer = {
        state: state,
        resizeObserver: resizeObserver,
        scrollListener: scrollListener,
        references: mountTreeReferences(state),
        clearPick() {
            if (!clearPlanSelection(state.pick)) return false;
            scheduleTreeOutline(state.rootEl);
            return true;
        },
        visibleTargetRange: /** @param {TreeTarget} target @returns {TreeTargetRange | null} */ function(target) {
            return treeMaterializerVisibleTargetRange(materializer, target);
        },
        previewTarget: target => previewTreeTarget(materializer, target),
        revealTarget: /** @param {TreeTarget} target @param {TreeScrollBlock} block @param {readonly TreeTarget[]} [group] @returns {TreeTargetRange} */ function(
            target,
            block,
            group
        ) {
            return treeMaterializerRevealTarget(materializer, target, block, group);
        }
    };
    return materializer;
}

/**
 * @param {Element} actionElement
 * @returns {RuleRef}
 */
function treeMaterializedRuleRef(actionElement) {
    const root = actionElement.closest('.tree-root');
    // The pinned header sits beside the row root, inside the same pane.
    const materializer = root === null
        ? treeMaterializerForContainer(actionElement.closest('.rule-tree-wrap'))
        : TreeMaterializers.get(root) ?? null;
    if (materializer === null || (root !== null && materializer.state.rootEl !== root)) {
        throw new Error('Tree action is detached from its render state');
    }
    return materializer.state.ref;
}

/**
 * @param {Element} actionElement
 * @returns {TreeActionContext}
 */
function treeMaterializedActionContext(actionElement) {
    const row = actionElement.closest('[data-tree-row]');
    const root = actionElement.closest('.tree-root');
    const materializer = root && TreeMaterializers.get(root);
    const rowIndexText = row && row.getAttribute('data-tree-row');
    if (!row || !root || !materializer || rowIndexText === null) {
        throw new Error('Tree action is detached from its render state');
    }
    const state = materializer.state;
    const rowIndex = Number(rowIndexText);
    if (!Number.isInteger(rowIndex) || rowIndex < 0 ||
            rowIndex >= state.rowModel.rows.length) {
        throw new Error('Tree action references an unknown row');
    }
    const modelRow = state.rowModel.rows[rowIndex];
    return {
        materializer: materializer,
        state: state,
        ref: state.ref,
        row: modelRow,
        idScope: state.idScope
    };
}

/**
 * @param {TreeMaterializer} materializer
 * @param {TreeRowRange} range
 * @param {TreeScrollBlock} block
 * @param {string} [symbol]
 */
function treeMaterializerScrollRangeIntoView(
    materializer,
    range,
    block,
    primary = range.start,
    symbol
) {
    const state = materializer.state;
    const container = state.container;
    const bounds = treeMaterializerRowRangeBounds(state, range);
    const viewport = treeMaterializerViewportRange(state);
    let targetTop = bounds.top;
    if (block === 'center') {
        const viewportHeight = Math.max(
            0,
            container.clientHeight - treePinnedHeaderHeight(state)
        );
        targetTop = Math.max(
            0,
            (bounds.top + bounds.bottom - viewportHeight) / 2
        );
    } else {
        const height = Math.max(0, container.clientHeight - treePinnedHeaderHeight(state));
        const inset = block === 'nearest' ? 0 : Math.min(96, Math.max(0, height - (bounds.bottom - bounds.top)) / 4);
        targetTop = bounds.top < viewport.top ? bounds.top - inset : bounds.bottom + inset - height;
    }
    const rootTop = state.rootEl.offsetTop;
    const rawTop = rootTop + targetTop - treePinnedHeaderHeight(state);
    const maxTop = Math.max(
        0,
        container.scrollHeight - container.clientHeight
    );
    if (block === 'center' || bounds.top < viewport.top || bounds.bottom > viewport.bottom) {
        container.scrollTop = Math.max(0, Math.min(maxTop, rawTop));
    }
    renderVirtualTreeVisibleRows(state, false);
    if (block === 'context' || symbol) revealTreeLabel(state, primary, symbol);
    saveTreeMaterializerPaneAnchor(state);
}

// Keep the operator visible, even when its full expression is much wider
// than the pane. Never ask the browser to scroll the enclosing timeline.

/**
 * @param {TreeRenderState} state
 * @param {number} index
 * @param {string} [symbol]
 */
function revealTreeLabel(state, index, symbol) {
    const { rowsEl, container } = state;
    const label = /** @type {HTMLElement | null} */ (rowsEl.querySelector('[data-tree-row="' + index + '"] .tree-label'));
    if (!label) return;
    const token = symbol && label.querySelector('[data-symbol-id="' + window.CSS.escape(symbol) + '"]');
    if (token) {
        const rect = token.getBoundingClientRect();
        revealInlineRange(container, rect.left, rect.width);
        return;
    }
    const box = label.getBoundingClientRect();
    const operator = label.querySelector('.syntax-operator')?.getBoundingClientRect();
    const opening = Math.min(box.width, 104, container.clientWidth / 2, operator ? operator.right - box.left : 68);
    revealInlineRange(container, box.left, opening);
}

/**
 * @param {TreeMaterializer} materializer
 * @param {TreeTarget} target
 * @returns {((commit: boolean) => void) | null}
 */
function previewTreeTarget(materializer, target) {
    const { state } = materializer;
    const { container, rowsEl } = state;
    const range = materializer.visibleTargetRange(target);
    // Expanding a folded branch or recycling a focused row requires a click.
    if (!range || rowsEl.contains(document.activeElement) || !treePaneHasGeometry(state)) return null;
    const left = container.scrollLeft, top = container.scrollTop;
    const preview = { left, top };
    state.previewScroll = preview;
    treeMaterializerScrollRangeIntoView(materializer, { start: range.start, end: range.start + 1 }, 'context');
    preview.left = container.scrollLeft;
    preview.top = container.scrollTop;
    if (preview.top === top && preview.left === left) {
        state.previewScroll = null;
        return null;
    }
    return commit => {
        if (state.previewScroll !== preview) return;
        state.previewScroll = null;
        if (TreeMaterializers.get(state.rootEl) !== materializer || !container.isConnected) return;
        if (!commit && container.scrollLeft === preview.left && container.scrollTop === preview.top) {
            container.scrollLeft = left;
            container.scrollTop = top;
            renderVirtualTreeVisibleRows(state, false);
        }
        saveTreeMaterializerPaneAnchor(state);
    };
}

/**
 * @param {TreeRenderState} state
 * @returns {ReadonlyMap<PlanNodeId, PlanNodeId | null>}
 */
function treeParentByIdLookup(state) {
    if (!state.parentByNodeId) {
        state.parentByNodeId = planGraphIndex(state.tree).parents;
    }
    return state.parentByNodeId;
}

/**
 * @param {ReadonlyMap<PlanNodeId, PlanNodeId | null>} lookup
 * @param {PlanNodeId} nodeId
 * @returns {PlanNodeId | null}
 */
function treeLookupParentId(lookup, nodeId) {
    const parentId = lookup.get(nodeId);
    if (parentId === undefined) {
        throw new Error('Tree target references an unknown node');
    }
    return parentId;
}

// If an exchange consumes a shared input, navigate to the use immediately
// under this consumer. The definition may belong to a different branch.

/**
 * @param {TreeRenderState} state
 * @param {TreeTarget} target
 * @returns {PlanNodeId | null}
 */
function connectionReferenceParent(state, target) {
    const link = target.connection;
    if (!link || link.from !== target.nodeId) return null;
    const graph = planGraphIndex(state.tree);
    if (graph.parents.get(link.from) === link.to) return null;
    return graph.references.get(link.from)?.some(site => site.parentId === link.to) ? link.to : null;
}

// A linked stage can name many nodes on the same path. Open each folded
// ancestor once, then rebuild the window once, irrespective of target order.

/**
 * @param {TreeRenderState} state
 * @param {readonly TreeTarget[]} targets
 * @returns {boolean}
 */
function expandTreeAncestors(state, targets) {
    const { session } = state;
    const parents = treeParentByIdLookup(state);
    /** @type {Set<PlanNodeId>} */
    const visited = new Set();
    let changed = false;
    for (const target of targets) {
        const parent = connectionReferenceParent(state, target);
        if (parent === null && state.rowModel.nodeIndexById.has(target.nodeId)) continue;
        let id = parent ?? treeLookupParentId(parents, target.nodeId);
        while (id !== null && !visited.has(id)) {
            visited.add(id);
            if (session.collapsed.delete(treeOccurrenceId(id))) changed = true;
            id = treeLookupParentId(parents, id);
        }
    }
    if (changed) session.version++;
    return changed;
}

/** @param {TreeRenderState} state */
function treeMaterializerRebuildRows(state, recover = false) {
    buildVirtualTreeRows(state, recover);
    state.rootEl.style.height = state.rowModel.totalHeight + 'px';
    state.rootEl.style.minWidth = state.rowModel.minWidth + 'px';
}

/**
 * @param {TreeMaterializer} materializer
 * @param {TreeTarget} target
 * @returns {TreeTargetRange | null}
 */
function treeMaterializerVisibleTargetRange(materializer, target) {
    const state = materializer.state;
    const nodeId = target.nodeId;
    const parent = connectionReferenceParent(state, target);
    const ownerIndex = parent === null ? state.rowModel.nodeIndexById.get(nodeId)
        : state.rowModel.rowIndexByKey.get(`node:${treeOccurrenceId(nodeId, [parent, nodeId, 0])}`);
    if (ownerIndex === undefined) return null;
    const ownerRow = /** @type {TreeNodeRow} */ (state.rowModel.rows[ownerIndex]);
    const end = target.type === 'subtree' ? ownerRow.subtreeEnd : ownerIndex + 1;
    return { start: ownerIndex, end: end, nodeId: nodeId };
}

/**
 * @param {TreeMaterializer} materializer
 * @param {TreeTarget} target
 * @param {TreeScrollBlock} block
 * @param {readonly TreeTarget[]} [group]
 * @returns {TreeTargetRange}
 */
function treeMaterializerRevealTarget(materializer, target, block, group) {
    const { state } = materializer;
    const origin = block === 'definition' ? captureTreeMaterializerAnchor(state) : null;
    saveTreeMaterializerPaneAnchor(state);
    if (expandTreeAncestors(state, group ?? [target])) treeMaterializerRebuildRows(state, true);
    const range = materializer.visibleTargetRange(target);
    if (!range) throw new Error('Revealed tree target is not visible');
    const primary = { start: range.start, end: range.start + 1 };
    let span = primary;
    if (group) {
        let start = range.start, end = range.end;
        let firstUse = range.start, lastUse = range.end;
        for (const member of group) {
            const part = materializer.visibleTargetRange(member);
            if (!part) continue;
            start = Math.min(start, part.start);
            end = Math.max(end, part.end);
            if (member.type !== 'node' || member.connection) continue;
            const uses = state.rowModel.repeatedRows.get(member.nodeId);
            if (uses) {
                firstUse = Math.min(firstUse, uses.start);
                lastUse = Math.max(lastUse, uses.end);
            }
        }
        // Prefer all highlighted uses, then the definitions, then the primary
        // operator. A connection always targets just its specific occurrence.
        const height = state.container.clientHeight - treePinnedHeaderHeight(state);
        const withUses = { start: Math.min(start, firstUse), end: Math.max(end, lastUse) };
        for (const candidate of [withUses, { start, end }]) {
            const { top, bottom } = treeMaterializerRowRangeBounds(state, candidate);
            if (bottom - top <= height) {
                span = candidate;
                break;
            }
        }
    }
    treeMaterializerScrollRangeIntoView(materializer, span, origin ? 'context' : block, range.start, target.symbol);
    if (origin && treeAnchorWouldMove(state, origin)) {
        state.referenceBack = { anchor: origin, focusKey: null, destination: treeRowKey(state.rowModel.rows[range.start]) };
        renderVirtualTreeVisibleRows(state, false);
    }
    return range;
}

/** @param {TreeMaterializer} materializer */
function applyTreeMaterializerRowsChanged(materializer) {
    const state = materializer.state;
    treeMaterializerRebuildRows(state);
    restoreTreeMaterializerPaneAnchor(state);
    renderVirtualTreeVisibleRows(state, true);
    saveTreeMaterializerPaneAnchor(state);
}

/** @param {TreeActionContext} context */
function toggleTreeNodeWithMaterializer(context) {
    const materializer = context.materializer;
    const state = context.state;
    if (context.row.kind !== 'node') return;
    const row = context.row;
    const focused = treeFocusedRowKey(state, row);
    saveTreeMaterializerPaneAnchor(state);
    setTreeSessionNodeCollapsed(
        state.session,
        row.occurrenceId,
        !row.collapsed,
        row.reference
    );
    try {
        applyTreeMaterializerRowsChanged(materializer);
        materializer.references.notify('');
    } catch (error) {
        if (!(error instanceof TreeExpansionLimitError)) throw error;
        setTreeSessionNodeCollapsed(state.session, row.occurrenceId, row.collapsed, row.reference);
        materializer.references.notify(error.message);
    }
    restoreTreeRowFocus(state, focused, '.tree-toggle');
}

/** @param {TreeActionContext} context */
function toggleTreeFieldRowsWithMaterializer(context) {
    const materializer = context.materializer;
    const state = context.state;
    const row = context.row.kind === 'node' ? context.row : /** @type {TreeNodeRow} */ (state.rowModel.rows[context.row.nodeRowIndex]);
    const showFields = state.showFields && !row.reference;
    const focused = treeFocusedRowKey(state, row);
    saveTreeMaterializerPaneAnchor(state);
    const visible = treeRowModelFieldRowsVisible(
        state.session,
        row.occurrenceId,
        showFields
    );
    setTreeSessionFieldRowsCollapsed(
        state.session,
        row.occurrenceId,
        showFields,
        visible
    );
    try {
        applyTreeMaterializerRowsChanged(materializer);
        materializer.references.notify('');
    } catch (error) {
        if (!(error instanceof TreeExpansionLimitError)) throw error;
        setTreeSessionFieldRowsCollapsed(state.session, row.occurrenceId, showFields, !visible);
        materializer.references.notify(error.message);
    }
    restoreTreeRowFocus(state, focused, '.tree-label.clickable');
}

// Toggles replace the row window; keep keyboard focus on the toggled row.

/**
 * @param {TreeRenderState} state
 * @param {TreeRow} row
 * @returns {TreeRowKey | null}
 */
function treeFocusedRowKey(state, row) {
    return state.rowsEl.contains(document.activeElement) ? treeRowKey(row) : null;
}

/**
 * @param {TreeRenderState} state
 * @param {TreeRowKey | null} key
 * @param {string} selector
 */
function restoreTreeRowFocus(state, key, selector) {
    if (key === null || state.rowsEl.contains(document.activeElement)) return;
    /** @type {HTMLElement | null} */ (state.rowsEl.querySelector('[data-tree-row="' + findTreeRowIndexByKey(state, key) + '"] ' + selector))
        ?.focus({ preventScroll: true });
}

/**
 * @param {Element} actionElement
 * @param {'menu' | 'goto' | 'back'} action
 */
function treeReferenceAction(actionElement, action) {
    const root = actionElement.closest('.tree-root');
    const materializer = root === null ? undefined : TreeMaterializers.get(root);
    if (!materializer) throw new Error('Reference action is detached from its tree');
    const state = materializer.state;
    if (action === 'menu') {
        const row = treeMaterializedActionContext(actionElement).row;
        if (row.kind !== 'node' || row.sharedIndex === null) throw new Error('Reference menu requires a shared row');
        materializer.references.openMenu(row, /** @type {HTMLElement} */ (actionElement));
        return;
    }
    materializer.references.closeMenu();
    if (action === 'back') {
        const back = state.referenceBack;
        if (!back) return;
        state.referenceBack = null;
        setTreeSessionAnchor(state.session, state.anchorKey, back.anchor);
        restoreTreeMaterializerPaneAnchor(state);
        renderVirtualTreeVisibleRows(state, false);
        focusTreeReferenceRow(state, back.focusKey === null ? findTreeAnchorRowIndex(state, back.anchor) :
            findTreeRowIndexByKey(state, back.focusKey));
        return;
    }
    const graph = planGraphIndex(state.tree);
    // DOM text is only a lookup key; the graph validates it as a node ID.
    const nodeId = graph.nodes.get(/** @type {PlanNodeId} */ (actionElement.getAttribute('data-shared-node')))?.id;
    const siteIndex = Number(actionElement.getAttribute('data-reference-site'));
    const sourceKey = /** @type {TreeRowKey | null} */ (actionElement.getAttribute('data-source-row'));
    if (nodeId === undefined || !Number.isInteger(siteIndex)) throw new Error('Reference target is incomplete');
    state.referenceBack = null;
    /** @type {TreeRowKey | null} */
    let destination = null;
    const back = {
        anchor: captureTreeMaterializerAnchor(state),
        focusKey: sourceKey !== null && state.rowModel.rowIndexByKey.has(sourceKey) ? sourceKey : null
    };
    if (siteIndex < 0) {
        const range = materializer.revealTarget({ type: 'node', nodeId }, 'nearest');
        destination = treeRowKey(state.rowModel.rows[range.start]);
        focusTreeReferenceRow(state, range.start, true);
    } else {
        const site = graph.references.get(nodeId)?.[siteIndex];
        if (!site) throw new Error('Reference target names an unknown use');
        const { parentId, childIndex } = site;
        materializer.revealTarget({ type: 'node', nodeId: parentId }, 'nearest');
        setTreeSessionNodeCollapsed(state.session, treeOccurrenceId(parentId), false);
        treeMaterializerRebuildRows(state, true);
        restoreTreeMaterializerPaneAnchor(state);
        renderVirtualTreeVisibleRows(state, true);
        const parentIndex = state.rowModel.nodeIndexById.get(parentId);
        let input = 0;
        for (let i = (parentIndex ?? 0) + 1; i < state.rowModel.rows.length; i++) {
            const row = state.rowModel.rows[i];
            if (row.kind !== 'node' || row.parentNodeRowIndex !== parentIndex) continue;
            if (input++ !== childIndex) continue;
            treeMaterializerScrollRangeIntoView(materializer, { start: i, end: i + 1 }, 'nearest');
            destination = treeRowKey(row);
            focusTreeReferenceRow(state, i, true);
            break;
        }
    }
    if (destination !== null && treeAnchorWouldMove(state, back.anchor)) {
        state.referenceBack = { ...back, destination };
    }
    renderVirtualTreeVisibleRows(state, false);
}

/**
 * @param {TreeRenderState} state
 * @param {number} index
 */
function focusTreeReferenceRow(state, index, reveal = false) {
    const row = /** @type {HTMLElement | null} */ (state.rowsEl.querySelector('[data-tree-row="' + index + '"]'));
    const target = /** @type {HTMLElement | null | undefined} */ (row?.querySelector('.tree-reference-badge')) ??
        /** @type {HTMLElement | null | undefined} */ (row?.querySelector('.tree-toggle:not(.leaf)'));
    if (!target) return;
    target.focus({ preventScroll: true });
    // Back restores an exact anchor. Only a forward jump may adjust it.
    if (!reveal) return;
    const { container } = state;
    const pane = container.getBoundingClientRect();
    const left = pane.left + container.clientLeft;
    const badge = target.getBoundingClientRect();
    const start = target.parentElement?.getBoundingClientRect().left ?? badge.left;
    const end = Math.min(badge.right + 96, target.nextElementSibling?.getBoundingClientRect().right ?? badge.right);
    const right = left + container.clientWidth - 10;
    const shift = Math.min(start - left - 6, Math.max(0, end - right));
    if (Math.abs(shift) > 1) container.scrollLeft += shift;
    saveTreeMaterializerPaneAnchor(state);
}

/**
 * @param {TreeRenderState} state
 * @param {TreeRowKey} key
 * @returns {number}
 */
function findTreeRowIndexByKey(state, key) {
    const index = state.rowModel.rowIndexByKey.get(key);
    return index === undefined ? -1 : index;
}

/**
 * @param {TreeRenderState} state
 * @param {TreeAnchor} anchor
 * @returns {number}
 */
function findTreeAnchorRowIndex(state, anchor) {
    let index = findTreeRowIndexByKey(state, anchor.rowKey);
    if (index >= 0) return index;
    for (const key of anchor.ancestorRowKeys ?? []) {
        index = findTreeRowIndexByKey(state, key);
        if (index >= 0) return index;
    }
    const lookup = treeParentByIdLookup(state);
    /** @type {PlanNodeId | null} */
    let nodeId = anchor.nodeId;
    while (nodeId !== null) {
        const nodeIndex = state.rowModel.nodeIndexById.get(nodeId);
        if (nodeIndex !== undefined) return nodeIndex;
        // A preserving reload may replace this node. Unknown session IDs are
        // inert; only explicit navigation to an unknown node is an error.
        nodeId = lookup.get(nodeId) ?? null;
    }
    return -1;
}

/**
 * @param {TreeRenderState} state
 * @returns {TreeAnchor}
 */
function captureTreeMaterializerAnchor(state) {
    const rows = state.rowModel.rows;
    const viewport = treeMaterializerViewportRange(state);
    const index = Math.min(
        rows.length - 1,
        treeRowIndexAtOffset(rows, viewport.top)
    );
    const row = rows[index];
    let ancestor = row.kind === 'node' ? row : /** @type {TreeNodeRow} */ (rows[row.nodeRowIndex]);
    /** @type {TreeRowKey[]} */
    const ancestorRowKeys = [treeRowKey(ancestor)];
    while (ancestor.parentNodeRowIndex >= 0) {
        ancestor = /** @type {TreeNodeRow} */ (rows[ancestor.parentNodeRowIndex]);
        ancestorRowKeys.push(treeRowKey(ancestor));
    }
    return {
        rowKey: treeRowKey(row),
        nodeId: row.node.id,
        ancestorRowKeys,
        // A sticky header's margin can put the first row below the viewport
        // origin. Retain that gap so returning to scrollTop=0 is exact.
        offsetPx: state.container.scrollTop + treePinnedHeaderHeight(state) - state.rootEl.offsetTop - row.top,
        scrollLeft: Math.max(0, state.container.scrollLeft),
        columnOffset: state.columnOffset
    };
}

/**
 * @param {TreeSession} session
 * @param {TreeAnchorKey} anchorKey
 * @returns {TreeAnchor | null}
 */
function treeSessionAnchor(session, anchorKey) {
    if (anchorKey === 'plain') return session.plainAnchor;
    const pair = anchorKey.slice(0, -2);
    return session.diffAnchors?.key === pair
        ? session.diffAnchors[anchorKey.endsWith(':a') ? 'a' : 'b'] : null;
}

/**
 * @param {TreeSession} session
 * @param {TreeAnchorKey} anchorKey
 * @param {TreeAnchor} anchor
 */
function setTreeSessionAnchor(session, anchorKey, anchor) {
    if (anchorKey === 'plain') {
        session.plainAnchor = anchor;
        return;
    }
    const pair = anchorKey.slice(0, -2);
    if (session.diffAnchors?.key !== pair) session.diffAnchors = { key: pair, a: null, b: null };
    session.diffAnchors[anchorKey.endsWith(':a') ? 'a' : 'b'] = anchor;
}

/** @param {TreeRenderState} state */
function saveTreeMaterializerPaneAnchor(state) {
    if (state.previewScroll || !treePaneHasGeometry(state) || state.container.closest('[inert]') !== null) return;
    // Do not let an old inline projection overwrite a newer fullscreen anchor.
    // It must apply the session's position before becoming a scroll source.
    if (state.paneAnchor !== treeSessionAnchor(state.session, state.anchorKey)) return;
    const anchor = captureTreeMaterializerAnchor(state);
    setTreeSessionAnchor(state.session, state.anchorKey, anchor);
    state.paneAnchor = anchor;
}

/**
 * @param {TreeRenderState} state
 * @returns {boolean}
 */
function treePaneHasGeometry(state) {
    return state.container.isConnected &&
        state.container.getClientRects().length > 0 &&
        state.container.clientWidth > 0 && state.container.clientHeight > 0;
}

/**
 * @param {TreeRenderState} state
 * @param {TreeAnchor} anchor
 * @returns {{ top: number; left: number } | null}
 */
function treeAnchorScrollPosition(state, anchor) {
    const index = findTreeAnchorRowIndex(state, anchor);
    if (index < 0) return null;
    const row = state.rowModel.rows[index];
    const rootTop = state.rootEl.offsetTop;
    const rawTop = rootTop + row.top +
        Math.min(row.height - 1, anchor.offsetPx) -
        treePinnedHeaderHeight(state);
    const maxTop = Math.max(
        0,
        state.container.scrollHeight - state.container.clientHeight
    );
    return {
        top: Math.max(0, Math.min(maxTop, rawTop)),
        left: Math.max(0, Math.min(state.container.scrollWidth - state.container.clientWidth,
            anchor.scrollLeft + state.columnOffset - anchor.columnOffset))
    };
}

/**
 * @param {TreeRenderState} state
 * @param {TreeAnchor} anchor
 * @returns {boolean}
 */
function treeAnchorWouldMove(state, anchor) {
    const position = treeAnchorScrollPosition(state, anchor);
    return position !== null && (Math.abs(position.top - state.container.scrollTop) > 1 ||
        Math.abs(position.left - state.container.scrollLeft) > 1);
}

/** @param {TreeRenderState} state */
function restoreTreeMaterializerPaneAnchor(state) {
    if (!treePaneHasGeometry(state)) return;
    const anchor = treeSessionAnchor(state.session, state.anchorKey);
    state.paneAnchor = anchor;
    const position = anchor === null ? null : treeAnchorScrollPosition(state, anchor);
    if (!position) {
        state.container.scrollLeft = state.columnOffset;
        return;
    }
    state.container.scrollTop = position.top;
    state.container.scrollLeft = position.left;
}

/* Carry the selection, then the last touched row, then the first visible
   row of a scrolled tree. An untouched tree has no position to carry. */

/**
 * @param {Element | null} container
 * @returns {PlanNodeId | null}
 */
function treeMaterializerCurrentNode(container) {
    const materializer = treeMaterializerForContainer(container);
    if (!materializer) return null;
    const state = materializer.state;
    if (state.pick.connection) return state.pick.connection.consumer;
    if (state.pick.selected !== null) return state.pick.selected;
    if (state.currentNodeId !== null) return state.currentNodeId;
    if (state.container.scrollTop <= 0 || !treePaneHasGeometry(state)) return null;
    return captureTreeMaterializerAnchor(state).nodeId;
}

/**
 * @param {RuleRef} ref
 * @param {PlanNodeId} nodeId
 */
function revealTreeMaterializerNode(ref, nodeId) {
    TreeMaterializers.forEach(function(materializer) {
        const state = materializer.state;
        // Diff sides need not contain the node; only reveal where it exists.
        if (state.ref.si === ref.si && state.ref.gi === ref.gi && state.ref.ri === ref.ri &&
                state.container.isConnected && !state.container.closest('[inert]') &&
                planGraphIndex(state.tree).nodes.has(nodeId)) {
            materializer.revealTarget({ type: 'node', nodeId }, 'nearest');
        }
    });
}

/**
 * @param {Element | null} container
 * @returns {boolean}
 */
function treeMaterializerOwnsPaneScroll(container) {
    return !!treeMaterializerForContainer(container);
}

/**
 * @param {Element | null} container
 * @returns {boolean}
 */
function captureTreeMaterializerPaneScroll(container) {
    const materializer = treeMaterializerForContainer(container);
    if (!materializer) return false;
    saveTreeMaterializerPaneAnchor(materializer.state);
    return true;
}

function saveVisibleTreeMaterializerAnchors() {
    TreeMaterializers.forEach(function(materializer) {
        saveTreeMaterializerPaneAnchor(materializer.state);
    });
}

function refreshVisibleTreeMaterializers() {
    TreeMaterializers.forEach(function(materializer) {
        const { state } = materializer;
        renderVirtualTreeVisibleRows(state, false);
        // Inline and fullscreen trees share their selection. Returning to the
        // exact same virtual window skips row reconciliation, but the pick
        // may have moved or been cleared in the other projection.
        if (state.pick.selected !== null || state.pick.connection || state.rootEl.querySelector('.tree-outlines path')) {
            scheduleTreeOutline(state.rootEl);
        }
    });
}

export {
    captureTreeMaterializerPaneScroll,
    disposeAllTreeMaterializers,
    disposeTreeMaterializersInSubtree,
    refreshVisibleTreeMaterializers,
    renderVirtualTree,
    revealTreeMaterializerNode,
    saveVisibleTreeMaterializerAnchors,
    toggleTreeFieldRowsWithMaterializer,
    toggleTreeNodeWithMaterializer,
    treeMaterializedActionContext,
    treeMaterializedRuleRef,
    treeMaterializerCurrentNode,
    treeMaterializerOwnsPaneScroll,
    treeReferenceAction
};
