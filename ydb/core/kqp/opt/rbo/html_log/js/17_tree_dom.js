import { treeProjectionHtml, treeProjectionRowsHtml } from './17_tree_projection.js';

/** @import { TreeProjection, TreeRenderState } from './types/tree' */

/**
 * @param {Node} node
 * @returns {number | undefined}
 */
function selectedTreeRow(node) {
    const element = node instanceof window.Element ? node : node.parentElement;
    const row = /** @type {HTMLElement | null | undefined} */ (element?.closest('[data-tree-row], [data-copy-row]'));
    return row ? Number(row.dataset.treeRow ?? row.dataset.copyRow) : undefined;
}

// A drag may outlive either end of the mounted row window. Keep each
// evicted endpoint in its spacer, then put it back on the actual row when
// it reappears. This bounds the DOM even for a selection of thousands of rows.

/**
 * @param {HTMLElement} rows
 * @param {TreeProjection} projection
 * @returns {(() => void) | null}
 */
function saveTreeSelection(rows, projection) {
    const selection = window.getSelection();
    if (!selection || selection.isCollapsed || selection.rangeCount !== 1) return null;
    const range = selection.getRangeAt(0);
    if (!rows.contains(range.commonAncestorContainer)) return null;
    const first = selectedTreeRow(range.startContainer), last = selectedTreeRow(range.endContainer);
    if (first === undefined || last === undefined || first === last) return null;
    const reversed = selection.anchorNode === range.endContainer;
    const start = range.startContainer, end = range.endContainer;
    const startOffset = range.startOffset, endOffset = range.endOffset;

    /**
     * @param {number} index
     * @param {boolean} head
     * @param {Node} original
     * @param {number} offset
     * @returns {[Node, number] | null}
     */
    function point(index, head, original, offset) {
        if (index >= projection.start && index < projection.end) {
            if (original.isConnected && original.parentElement?.dataset.copyRow === undefined) return [original, offset];
            const row = /** @type {HTMLElement | null} */ (rows.querySelector('[data-tree-row="' + index + '"]'));
            return row ? [row, head ? 0 : row.childNodes.length] : null;
        }
        const spacer = index < projection.start ? rows.firstElementChild : rows.lastElementChild;
        if (!spacer) return null;
        const tag = head ? 'first' : 'last';
        let marker = /** @type {HTMLElement | null} */ (spacer.querySelector('[data-copy-end="' + tag + '"]'));
        if (!marker) {
            marker = document.createElement('span');
            marker.dataset.copyEnd = tag;
            marker.textContent = '\u200b';
            if (head) spacer.prepend(marker);
            else spacer.append(marker);
        }
        marker.dataset.copyRow = String(index);
        return marker.firstChild ? [marker.firstChild, head ? 0 : 1] : null;
    }
    return () => {
        const a = point(first, true, start, startOffset), b = point(last, false, end, endOffset);
        if (!a || !b || (a[0] === start && b[0] === end)) return;
        if (reversed) selection.setBaseAndExtent(...b, ...a);
        else selection.setBaseAndExtent(...a, ...b);
    };
}

/* A contiguous row window with two spacers. Within an unchanged row model,
   overlapping rows keep their DOM identity (focus, selection, and hover).
   Model/decoration changes explicitly reset the window in the view owner. */

/**
 * @param {TreeRenderState} state
 * @param {TreeProjection} projection
 * @param {boolean} force
 */
function reconcileTreeProjection(state, projection, force) {
    const restore = !force && !projection.error && state.renderedStart >= 0
        ? saveTreeSelection(state.rowsEl, projection) : null;
    updateTreeRows(state, projection, force);
    restore?.();
}

/**
 * @param {TreeRenderState} state
 * @param {TreeProjection} projection
 * @param {boolean} force
 */
function updateTreeRows(state, projection, force) {
    const { start, end } = projection;
    const previousStart = state.renderedStart;
    const previousEnd = state.renderedEnd;
    if (force || projection.error !== null || previousStart < 0 ||
            start >= previousEnd || end <= previousStart) {
        state.rowsEl.innerHTML = treeProjectionHtml(state, projection);
        return;
    }

    const top = state.rowsEl.firstElementChild;
    const bottom = state.rowsEl.lastElementChild;
    if (!(top instanceof window.HTMLElement) || !(bottom instanceof window.HTMLElement) || top === bottom) {
        throw new Error('Virtual tree window is missing its spacers');
    }
    for (let i = previousStart; i < start; i++) top.nextElementSibling?.remove();
    for (let i = previousEnd; i > end; i--) bottom.previousElementSibling?.remove();
    if (start < previousStart) {
        top.insertAdjacentHTML('afterend', treeProjectionRowsHtml(state, start, previousStart));
    }
    if (end > previousEnd) {
        bottom.insertAdjacentHTML('beforebegin', treeProjectionRowsHtml(state, previousEnd, end));
    }
    top.style.height = projection.topSpacerHeight + 'px';
    bottom.style.height = projection.bottomSpacerHeight + 'px';
}

export { reconcileTreeProjection, selectedTreeRow };
