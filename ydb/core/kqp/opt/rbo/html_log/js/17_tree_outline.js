import { scheduleRenderWork } from './12_runtime_jobs.js';
import { clearPlanSelection } from './17_plan_view_state.js';
import { treeMaterializerForContainer } from './17_tree_runtime.js';
import { scheduleDiffMoveArrows } from './22_diff_view_arrows.js';

/** @import { Band, TreeRenderState } from './types/tree' */

/* Each connected run has one perimeter. Row fills stay on the original
 * elements, so mixed changes keep their colors and text stays selectable. */

// All operator rows end at the right edge of the tree. Walk back up the
// indented side, rounding both turns at each exposed step. Half-pixel
// coordinates keep the 1px stroke inside the existing fill.

/**
 * @param {readonly Band[]} rows
 * @param {number} width
 * @returns {string}
 */
function treeOutlinePath(rows, width) {
    const first = rows[0], last = rows[rows.length - 1];
    const right = width - 0.5, top = first.top + 0.5, bottom = last.bottom - 0.5;
    const r = 4.5;
    const corner = /** @param {number} x @param {number} y @param {number} endX @param {number} endY */ (x, y, endX, endY) =>
        'Q' + x + ' ' + y + ' ' + endX + ' ' + endY;
    let path = 'M' + (first.left + 5) + ' ' + top +
        'H' + (right - r) + corner(right, top, right, top + r) +
        'V' + (bottom - r) + corner(right, bottom, right - r, bottom) +
        'H' + (last.left + 5) + corner(last.left + 0.5, bottom, last.left + 0.5, bottom - r);
    for (let i = rows.length - 1; i > 0; --i) {
        const x = rows[i].left + 0.5, next = rows[i - 1].left + 0.5;
        if (x === next) continue;
        const sign = Math.sign(next - x);
        const y = rows[i].top + sign * 0.5;
        const a = 5 - sign * 0.5, b = 5 + sign * 0.5;
        path += 'V' + (y + a) + corner(x, y, x + sign * a, y) +
            'H' + (next - sign * b) + corner(next, y, next, y - b);
    }
    return path + 'V' + (top + r) + corner(first.left + 0.5, top, first.left + 5, top) + 'Z';
}

/** @param {HTMLElement} root */
function paintTreeOutline(root) {
    const tree = treeMaterializerForContainer(root.parentElement);
    if (!tree || tree.state.rootEl !== root || !root.isConnected) return;
    const { rowsEl } = tree.state;
    const layer = /** @type {SVGSVGElement | null} */ (root.querySelector('.tree-outlines'));
    if (!layer) return;
    const selection = window.getSelection();
    const range = selection && !selection.isCollapsed && selection.rangeCount === 1 &&
        root.contains(selection.getRangeAt(0).commonAncestorContainer) ? selection.getRangeAt(0) : null;
    // A temporary selection takes precedence over the current change in this
    // pane. Never join a preview to an unrelated change on the next line.
    const linked = /** @type {NodeListOf<HTMLElement>} */ (rowsEl.querySelectorAll('.info-target-highlighted'));
    const peers = /** @type {NodeListOf<HTMLElement>} */ (rowsEl.querySelectorAll('.tree-shared-peer .tree-node-row'));
    const picked = range || linked.length || peers.length ? null : pickedTreeRows(tree.state);
    const preview = !range && (linked.length > 0 ? linked[0].classList.contains('info-target-preview') : peers.length > 0);
    const selected = range ? [.../** @type {NodeListOf<HTMLElement>} */ (rowsEl.querySelectorAll('.tree-node-row'))].filter(row =>
        range.intersectsNode(row.querySelector('.tree-label') ?? row)) :
        linked.length ? linked : peers.length ? peers : picked?.rows ?? [];
    const picking = selected.length > 0;
    const rows = picking ? selected : /** @type {NodeListOf<HTMLElement>} */ (rowsEl.querySelectorAll('.diff-change-current'));
    /** @type {(Band & { row: HTMLElement; receiver: boolean })[][]} */
    const runs = [];
    // Bound the SVG to the mounted portion of the selection. Large plans
    // can be millions of pixels tall. Never rasterize a plan-sized layer.
    let origin = 0, height = 0;
    for (const row of rows) {
        const main = /** @type {HTMLElement | null} */ (row.querySelector('.tree-node-main'));
        if (!main) continue;
        if (!runs.length) origin = main.offsetTop;
        const top = main.offsetTop - origin;
        height = top + main.offsetHeight;
        const receiver = !range && (row === picked?.receiver || row.classList.contains('info-target-receiver'));
        const band = { row, left: main.offsetLeft, top, bottom: height, receiver };
        const run = runs.at(-1);
        if (run && run[0].receiver === receiver && run[run.length - 1].bottom === top) run.push(band);
        else runs.push([band]);
    }
    const width = runs.length ? root.clientWidth : 0;
    const active = new Set(rows);
    for (const row of /** @type {NodeListOf<HTMLElement>} */ (rowsEl.querySelectorAll('[data-ink]'))) {
        if (!active.has(row)) delete row.dataset.ink;
    }
    for (const [index, run] of runs.entries()) {
        for (const [i, band] of run.entries()) {
            const corners = (picking ? 'selection' : 'change') +
                (preview ? ' preview' : '') +
                (band.receiver ? ' receiver' : '') +
                (i === 0 ? ' first' : run[i - 1].left > band.left ? ' top' : '') +
                (i === run.length - 1 ? ' last' : run[i + 1].left > band.left ? ' bottom' : '');
            if (band.row.dataset.ink !== corners) band.row.dataset.ink = corners;
        }
        let path = layer.children.item(index);
        if (!path) {
            path = document.createElementNS('http://www.w3.org/2000/svg', 'path');
            layer.appendChild(path);
        }
        path.classList.toggle('receiver', run[0].receiver);
        const d = treeOutlinePath(run, width);
        if (path.getAttribute('d') !== d) path.setAttribute('d', d);
    }
    layer.classList.toggle('selection', picking);
    layer.classList.toggle('preview', preview);
    layer.style.top = origin + 'px';
    layer.style.height = height + 'px';
    // Keep the layer itself stable. Replacing a sibling of the virtual rows
    // during a drag can relocate the browser's native selection endpoints.
    while (layer.children.length > runs.length) layer.lastElementChild?.remove();
    if (root.closest('.diff-tree-wrap')) scheduleDiffMoveArrows();
}

/** @param {HTMLElement} root */
function scheduleTreeOutline(root) {
    scheduleRenderWork('tree-outline:' + root.id, () => paintTreeOutline(root));
}

function refreshTreeSelection() {
    const selection = window.getSelection();
    const start = selection && !selection.isCollapsed ? selection.anchorNode : null;
    const root = /** @type {HTMLElement | null | undefined} */ ((start instanceof window.Element ? start : start?.parentElement)?.closest('.tree-root'));
    const previous = /** @type {HTMLElement | null} */ (document.querySelector('.tree-root.text-selecting'));
    if (previous && previous !== root) {
        previous.classList.remove('text-selecting');
        scheduleTreeOutline(previous);
    }
    if (root) {
        root.classList.add('text-selecting');
        scheduleTreeOutline(root);
    }
}

// A graph card selects its definition. An input
// selects the consumer and just that slot, even if it reads the same node twice.
/** @param {TreeRenderState} options */
function pickedTreeRows({ pick, rowModel, rowsEl }) {
    const pin = pick.connection;
    const id = pin?.consumer ?? pick.selected;
    if (id === null) return null;
    const owner = rowModel.nodeIndexById.get(id);
    if (owner === undefined) return null;
    const head = /** @type {HTMLElement | null} */ (rowsEl.querySelector('[data-tree-row="' + owner + '"] .tree-node-row'));
    const rows = head ? [head] : [];
    if (!pin) return { rows, receiver: null };
    // Only inspect mounted rows. A tall branch can put the consumer and
    // its last input several virtual windows apart.
    for (const element of /** @type {NodeListOf<HTMLElement>} */ (rowsEl.querySelectorAll('[data-tree-row]'))) {
        const row = rowModel.rows[Number(element.dataset.treeRow)];
        if (row.kind !== 'node' || row.parentNodeRowIndex !== owner ||
                row.childIndex !== pin.input || row.node.id !== pin.source) continue;
        const child = /** @type {HTMLElement | null} */ (element.querySelector('.tree-node-row'));
        if (child) rows.push(child);
        break;
    }
    return { rows, receiver: head };
}

// A tree click inspects fields or places a text selection. Only a
// deliberate graph selection or a navigation target gets an outline.
/** @param {Element} target */
function clearTreePick(target) {
    if (!window.getSelection()?.isCollapsed || target.closest('button, [inert]')) return;
    const tree = treeMaterializerForContainer(target.closest('.large-tree-container'));
    if (tree && clearPlanSelection(tree.state.pick)) scheduleTreeOutline(tree.state.rootEl);
}

export { clearTreePick, refreshTreeSelection, scheduleTreeOutline, treeOutlinePath };
