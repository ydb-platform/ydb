import { planGraphIndex, planInputLabel } from './01_plan_graph.js';
import { traceIconSvg } from './06_icons.js';
import { htmlEscape } from './04_core_services.js';
import { scheduleTreeOutline } from './17_tree_outline.js';
import { sharedHueClass, treeRowKey } from './17_tree_projection.js';

/** @import { PlanGraphIndex, PlanNodeId } from './types/model' */
/** @import { TreeNodeRow, TreeReferenceProjection, TreeRenderState, TreeRow } from './types/tree' */

/* Shared-occurrence presentation: peer tint, scrollbar ticks, the occurrence
   menu, and Back/status DOM. Owns only mounted DOM and listeners; navigation
   and durable occurrence state remain with the tree view/session. */

const PATH_SEGMENTS = 3;
const BACK_TIMEOUT_MS = 8000;

/**
 * @param {PlanGraphIndex} graph
 * @param {PlanNodeId | null} parentId
 * @returns {{ name: string; context: string; title: string }}
 */
function occurrencePath(graph, parentId) {
    /** @type {string[]} */
    const labels = [];
    for (let id = parentId; id !== null; id = graph.parents.get(id) ?? null) {
        labels.push(graph.nodes.get(id)?.l ?? id);
    }
    const [name = 'Plan root', ...ancestors] = labels;
    return {
        name,
        context: ancestors.slice(0, PATH_SEGMENTS - 1).reverse().join(' › '),
        title: labels.reverse().join(' › ') || name
    };
}

/* Refreshes run on every scroll: unchanged positions are not rewritten. */

/**
 * @param {HTMLElement} element
 * @param {'left' | 'top' | 'height' | 'maxWidth'} property
 * @param {string} value
 */
function setStyle(element, property, value) {
    if (element.style[property] !== value) element.style[property] = value;
}

/**
 * @param {TreeRenderState} state
 * @returns {TreeReferenceProjection}
 */
function mountTreeReferences(state) {
    const graph = planGraphIndex(state.tree);
    if (graph.shared.size) return mountJumpControls(state, graph);
    // A definition can be the first jump in an ordinary (unshared) tree.
    // Avoid installing controls and measuring them on every unrelated scroll.
    /** @type {TreeReferenceProjection | undefined} */
    let controls;
    return {
        refresh() {
            if (state.referenceBack && !controls) controls = mountJumpControls(state, graph);
            controls?.refresh();
        },
        dispose() { controls?.dispose(); },
        notify() {}, openMenu() {}, closeMenu() {}
    };
}

/**
 * @param {TreeRenderState} state
 * @param {PlanGraphIndex} graph
 * @returns {TreeReferenceProjection}
 */
function mountJumpControls(state, graph) {
    const controls = document.createElement('div');
    controls.className = 'tree-reference-controls';
    const back = document.createElement('button');
    back.type = 'button';
    back.textContent = '↩ Back';
    back.title = 'Back to the start of the last jump';
    back.setAttribute('data-trace-action', 'tree-reference-back');
    const status = document.createElement('span');
    status.setAttribute('role', 'status');
    status.hidden = true;
    controls.append(back, status);
    const track = document.createElement('div');
    track.className = 'tree-reference-ticks';
    track.setAttribute('aria-hidden', 'true');
    const menu = document.createElement('div');
    menu.className = 'tree-reference-menu';
    menu.setAttribute('role', 'menu');
    // The top layer escapes the scroll pane's clipping and paint containment.
    menu.setAttribute('popover', 'manual');
    state.rootEl.append(controls, track, menu);
    /** @type {TreeRow | null} */
    let hovered = null;
    /** @type {TreeRow | null} */
    let focused = null;
    /** @type {PlanNodeId | null} */
    let menuNode = null;
    /** @type {HTMLElement | null} */
    let menuBadge = null;
    /** @type {TreeNodeRow | null} */
    let menuRow = null;
    /** @type {{ id: PlanNodeId | null; model: unknown }} */
    let ticksFor = { id: null, model: null };
    /** @type {Map<string, HTMLElement>} */
    const ticksByRow = new Map();
    /** @type {HTMLElement | null} */
    let currentTick = null;
    /** @type {TreeRenderState['referenceBack']} */
    let activeReturn = null;
    /** @type {number | undefined} */
    let backTimer;
    let overBack = false;

    // Scrolling and refreshing the row window must not restart this timer.
    // Give keyboard and pointer users time to activate the focused button.
    function scheduleBackExpiry() {
        window.clearTimeout(backTimer);
        if (!activeReturn || document.activeElement === back || overBack) return;
        backTimer = window.setTimeout(() => {
            state.referenceBack = null;
            refresh();
        }, BACK_TIMEOUT_MS);
    }
    back.addEventListener('focus', scheduleBackExpiry);
    back.addEventListener('blur', scheduleBackExpiry);
    back.addEventListener('pointerenter', event => {
        overBack = event.pointerType === 'mouse';
        scheduleBackExpiry();
    });
    back.addEventListener('pointerleave', () => {
        overBack = false;
        scheduleBackExpiry();
    });

    /** @returns {{ left: number; top: number; width: number; height: number; scrollable: boolean } | null} */
    function position() {
        if (!state.rootEl.isConnected) return null;
        // Apply changed visibility before measuring the controls, then batch
        // geometry reads before any positioning writes.
        if (activeReturn !== state.referenceBack) {
            activeReturn = state.referenceBack;
            if (!activeReturn) overBack = false;
            scheduleBackExpiry();
        }
        if (back.hidden !== !activeReturn) back.hidden = !activeReturn;
        const pane = state.container.getBoundingClientRect();
        const root = state.rootEl.getBoundingClientRect();
        const header = /** @type {HTMLElement | null} */ (state.container.querySelector('.tree-pinned-header'))?.offsetHeight ?? 0;
        const left = Math.max(root.left, pane.left + state.container.clientLeft);
        const top = Math.max(root.top, pane.top + state.container.clientTop + header);
        const width = Math.max(0, Math.min(root.right, pane.left + state.container.clientLeft + state.container.clientWidth) - left);
        const height = Math.max(0, Math.min(root.bottom, pane.top + state.container.clientTop + state.container.clientHeight) - top);
        const scrollable = state.container.scrollHeight > state.container.clientHeight;
        const box = { left: left - root.left, top: top - root.top, width, height, scrollable };
        // A forward jump can land directly under the top-right button.
        // Keep the destination and its label clear even in narrow panes.
        const index = activeReturn && state.rowModel.rowIndexByKey.get(activeReturn.destination);
        const destination = index == null ? undefined : state.rowModel.rows[index];
        const controlHeight = destination ? controls.offsetHeight + 3 : 0;
        const tools = destination && state.container.parentElement?.querySelector('.plan-toolbar');
        const clear = tools ? Math.max(0, tools.getBoundingClientRect().bottom - top) : 0;
        const below = destination && destination.top < box.top + clear + controlHeight;
        const controlTop = top + (below ? Math.max(3, height - controlHeight) : clear + 3);
        const right = left + width - 8;
        setStyle(controls, 'left', right - root.left + 'px');
        setStyle(controls, 'top', controlTop - root.top + 'px');
        setStyle(controls, 'maxWidth', Math.max(0, width - 16) + 'px');
        return box;
    }

    /**
     * @param {EventTarget | null} target
     * @returns {TreeRow | null}
     */
    function sharedRow(target) {
        if (!(target instanceof window.Element)) return null;
        // Only the reference control previews all uses. Pressing a label or
        // focusing a connection endpoint selects that occurrence alone.
        const element = target.closest('.tree-reference-badge')?.closest('[data-tree-row]');
        if (!element || !state.rowsEl.contains(element)) return null;
        const index = Number(element.getAttribute('data-tree-row'));
        // Focus/pointer exit can arrive from the old DOM while a smaller row
        // model is being installed. Such a row no longer names an occurrence.
        if (!Number.isInteger(index) || index < 0 || index >= state.rowModel.rows.length) return null;
        const row = state.rowModel.rows[index];
        return row.kind === 'node' && graph.shared.has(row.node.id) ? row : null;
    }

    /**
     * @param {PlanNodeId | null} id
     * @param {TreeRow | null} activeRow
     */
    function renderTicks(id, activeRow) {
        if (ticksFor.id !== id || ticksFor.model !== state.rowModel) {
            ticksFor = { id, model: state.rowModel };
            ticksByRow.clear();
            currentTick = null;
            const total = state.rowModel.totalHeight;
            const rows = id === null ? [] : state.rowModel.rows.filter(row => row.kind === 'node' && row.node.id === id);
            track.innerHTML = rows.map(row => '<span style="top:' +
                (100 * (row.top + row.height / 2) / total).toFixed(3) + '%"></span>').join('');
            Array.from(track.children).forEach((tick, i) => ticksByRow.set(treeRowKey(rows[i]), /** @type {HTMLElement} */ (tick)));
        }
        const next = activeRow === null ? null : ticksByRow.get(treeRowKey(activeRow)) ?? null;
        if (next === currentTick) return;
        currentTick?.classList.remove('tree-reference-tick-current');
        next?.classList.add('tree-reference-tick-current');
        currentTick = next;
    }

    function refresh() {
        // Replacing row DOM can synchronously dispatch focusout. The view marks
        // the window invalid until model and DOM agree again.
        if (state.renderedStart < 0) return;
        // Removing a focused row (virtualization) dispatches no focusout.
        if (focused && !state.rowsEl.contains(document.activeElement)) focused = null;
        const box = position();
        const active = menuNode ?? (hovered ?? focused)?.node.id ?? null;
        for (const element of /** @type {NodeListOf<HTMLElement>} */ (state.rowsEl.querySelectorAll('[data-tree-row]'))) {
            const row = state.rowModel.rows[Number(element.getAttribute('data-tree-row'))];
            const peer = active !== null && row.kind === 'node' && row.node.id === active;
            if (element.classList.contains('tree-shared-peer') !== peer) {
                element.classList.toggle('tree-shared-peer', peer);
                scheduleTreeOutline(state.rootEl);
            }
            element.querySelector('.tree-reference-badge')?.classList.toggle('tree-reference-active', peer);
        }
        // A jump leaves the pointer where the menu used to be. Within the
        // same subplan, the focused destination is the current occurrence.
        renderTicks(active, menuRow ?? (focused?.node.id === active ? focused : hovered));
        // Ticks only help when other uses can be scrolled out of view.
        track.hidden = active === null || box === null || !box.scrollable;
        if (box !== null) {
            setStyle(track, 'left', box.left + box.width - 5 + 'px');
            setStyle(track, 'top', box.top + 'px');
            setStyle(track, 'height', box.height + 'px');
            track.className = 'tree-reference-ticks ' + (active === null ? '' : sharedHueClass(graph.shared.get(active) ?? 1));
        }
    }

    function closeMenu(restoreFocus = false) {
        if (menuNode === null) return;
        const badge = menuBadge;
        menuNode = null;
        menuBadge = null;
        menuRow = null;
        if (menu.matches(':popover-open')) menu.hidePopover();
        menu.replaceChildren();
        badge?.setAttribute('aria-expanded', 'false');
        document.removeEventListener('pointerdown', outside, true);
        window.removeEventListener('scroll', scrolled, true);
        window.removeEventListener('resize', dismissMovedMenu);
        if (restoreFocus && badge?.isConnected) badge.focus({ preventScroll: true });
        refresh();
    }

    /**
     * @param {TreeNodeRow} row
     * @param {HTMLElement} badge
     */
    function openMenu(row, badge) {
        if (menuNode === row.node.id && menuBadge === badge) { closeMenu(true); return; }
        closeMenu();
        const sites = graph.references.get(row.node.id) ?? [];
        const parentRow = row.parentNodeRowIndex < 0 ? null : state.rowModel.rows[row.parentNodeRowIndex];
        const current = row.reference && parentRow !== null
            ? sites.findIndex(site => site.parentId === parentRow.node.id && site.childIndex === row.childIndex) : -1;
        const name = String(row.sharedIndex);
        let html = '<div class="tree-reference-menu-title jump-heading">' +
            '<span class="tree-reference-chip ' + sharedHueClass(row.sharedIndex ?? 1) + '">↪' + name + '</span>' +
            '<strong class="jump-name" title="' + htmlEscape(row.node.l) + '">' + htmlEscape(row.node.l) + '</strong>' +
            '<span class="jump-count">' + (sites.length + 1) + ' uses</span></div>';
        const primaryParent = graph.parents.get(row.node.id) ?? null;
        const primaryIndex = primaryParent === null ? -1 :
            (graph.nodes.get(primaryParent)?.c.findIndex(child => !('ref' in child) && child.id === row.node.id) ?? -1);
        const entries = [{ parentId: primaryParent, childIndex: primaryIndex }, ...sites];
        entries.forEach(({ parentId, childIndex }, i) => {
            const site = i - 1;
            const path = occurrencePath(graph, parentId);
            const parent = parentId === null ? undefined : graph.nodes.get(parentId);
            const port = parent && childIndex >= 0 ? planInputLabel(parent, childIndex) : '';
            html += '<button type="button" role="menuitem" tabindex="-1" class="tree-reference-menu-item jump-row"' +
                ' data-trace-action="tree-reference-goto" data-shared-node="' + htmlEscape(row.node.id) + '"' +
                ' data-reference-site="' + site + '" data-source-row="' + htmlEscape(treeRowKey(row)) + '"' +
                (site === current ? ' aria-current="true"' : '') +
                ' title="' + htmlEscape(path.title + (port ? ' · Input ' + port : '')) + '">' +
                '<span class="jump-destination"><strong class="jump-name">' + htmlEscape(path.name) + '</strong>' +
                (path.context ? '<span class="jump-context">' + htmlEscape(path.context) + '</span>' : '') + '</span>' +
                (port ? '<span class="jump-port" aria-label="Input ' + htmlEscape(port) + '">' + htmlEscape(port) + '</span>' : '') +
                '<span class="jump-indicator" aria-hidden="true">' +
                (site === current ? traceIconSvg('check') : traceIconSvg('arrow-up')) + '</span></button>';
        });
        menu.innerHTML = html;
        menu.setAttribute('aria-label', 'Uses of shared subplan ' + name);
        menuNode = row.node.id;
        menuBadge = badge;
        menuRow = row;
        badge.setAttribute('aria-expanded', 'true');
        menu.showPopover();
        const rect = badge.getBoundingClientRect();
        const spaceBelow = window.innerHeight - rect.bottom - 12;
        const spaceAbove = rect.top - 12;
        menu.style.maxHeight = '';
        const below = menu.offsetHeight <= spaceBelow || spaceBelow >= spaceAbove;
        menu.style.maxHeight = Math.min(menu.offsetHeight, Math.max(80, below ? spaceBelow : spaceAbove)) + 'px';
        const height = menu.offsetHeight;
        menu.style.left = Math.max(4, Math.min(rect.left, window.innerWidth - menu.offsetWidth - 4)) + 'px';
        menu.style.top = Math.max(4, below ? rect.bottom + 4 : rect.top - height - 4) + 'px';
        document.addEventListener('pointerdown', outside, true);
        window.addEventListener('scroll', scrolled, { capture: true, passive: true });
        window.addEventListener('resize', dismissMovedMenu);
        const item = /** @type {HTMLElement | null} */ (menu.querySelector('[aria-current="true"]')) ?? /** @type {HTMLElement | null} */ (menu.querySelector('[role="menuitem"]'));
        item?.focus({ preventScroll: true });
        if (item) menu.scrollTop = Math.max(0, item.offsetTop - menu.clientHeight / 2);
        refresh();
    }

    /** @param {Event} event */
    function outside(event) {
        if (event.target instanceof window.Node && (menu.contains(event.target) || menuBadge?.contains(event.target))) return;
        closeMenu();
    }
    function dismissMovedMenu() { closeMenu(menu.contains(document.activeElement)); }
    /** @param {Event} event */
    function scrolled(event) {
        if (menuBadge && event.target instanceof window.Node && event.target.contains(menuBadge)) dismissMovedMenu();
    }

    menu.addEventListener('keydown', event => {
        const items = Array.from(/** @type {NodeListOf<HTMLElement>} */ (menu.querySelectorAll('[role="menuitem"]')));
        const index = items.indexOf(/** @type {HTMLElement} */ (document.activeElement));
        /** @type {number | null} */
        let next = null;
        if (event.key === 'ArrowDown') next = (index + 1) % items.length;
        else if (event.key === 'ArrowUp') next = (index - 1 + items.length) % items.length;
        else if (event.key === 'Home') next = 0;
        else if (event.key === 'End') next = items.length - 1;
        else if (event.key === 'Escape') closeMenu(true);
        else if (event.key === 'Tab') { closeMenu(true); return; }
        else return;
        event.preventDefault();
        event.stopPropagation();
        if (next !== null) {
            items[next]?.focus({ preventScroll: true });
            items[next]?.scrollIntoView({ block: 'nearest' });
        }
    });

    /** @param {EventTarget | null} target */
    function hover(target) {
        const row = sharedRow(target);
        if (row === hovered) return;
        hovered = row;
        refresh();
    }
    const over = /** @param {Event} event */ (event) => hover(event.target);
    const out = /** @param {PointerEvent} event */ (event) => hover(event.relatedTarget);
    const focus = /** @param {FocusEvent} event */ (event) => { focused = sharedRow(event.target); refresh(); };
    const blur = /** @param {FocusEvent} event */ (event) => { focused = sharedRow(event.relatedTarget); refresh(); };
    state.rowsEl.addEventListener('pointerover', over);
    state.rowsEl.addEventListener('pointerout', out);
    state.rowsEl.addEventListener('focusin', focus);
    state.rowsEl.addEventListener('focusout', blur);
    return {
        refresh,
        notify(message) { status.textContent = message; status.hidden = !message; refresh(); },
        openMenu,
        closeMenu,
        dispose() {
            closeMenu();
            activeReturn = state.referenceBack = null;
            window.clearTimeout(backTimer);
            state.rowsEl.removeEventListener('pointerover', over);
            state.rowsEl.removeEventListener('pointerout', out);
            state.rowsEl.removeEventListener('focusin', focus);
            state.rowsEl.removeEventListener('focusout', blur);
            track.remove();
            menu.remove();
            controls.remove();
        }
    };
}

export { mountTreeReferences };
