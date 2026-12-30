import { RuleRefs, TraceStore } from './02_trace_store.js';
import { comparableGraphs, compareInfoGraphs } from './04_graph_changes.js';
import { currentTraceStore } from './12_trace_access.js';
import { diffRuntime } from './22_diff_runtime.js';
import { activeDiffResultForRender } from './22_diff_state.js';

/** @import { DiagramChange, DiagramChanges, PlanDiffResult, PlanDiffSide } from './types/comparison' */
/** @import { InfoGraphEdge, InfoGraphNode, InfoGraphSection, RuleRef } from './types/model' */

/* An info panel often predates the comparison. Annotate its mounted SVG in
 * place, preserving scroll, camera, selected edges, focus and Dagre geometry. */
/** @type {WeakMap<HTMLElement, { changes: DiagramChanges; clear: () => void }>} */
const annotated = new WeakMap();
/** @type {WeakMap<PlanDiffResult, Map<string, DiagramChanges>>} */
const comparisons = new WeakMap();

/**
 * @param {RuleRef} ref
 * @returns {Map<string, InfoGraphSection> | undefined}
 */
function diagrams(ref) {
    const store = currentTraceStore();
    const rule = TraceStore.ruleForRef(store, ref);
    // Compare only resident plans. A plan with no diagrams still counts as
    // the other side of a diagram addition or removal.
    if (TraceStore.payloadState(store, 'trees', rule.handle).state !== 'rendered') return;
    return comparableGraphs(TraceStore.decodedRule(store, rule.handle).payload.info);
}

/** @returns {Map<string, DiagramChanges> | undefined} */
function activeDiagramChanges() {
    const { diffA: a, diffB: b } = diffRuntime();
    const result = a && b && activeDiffResultForRender();
    if (!result) return;
    const cached = comparisons.get(result);
    if (cached) return cached;
    const left = diagrams(a), right = diagrams(b);
    if (!left || !right) return;
    /** @type {Map<string, DiagramChanges>} */
    const deltas = new Map();
    for (const key of new Set([...left.keys(), ...right.keys()])) {
        const changes = compareInfoGraphs(left.get(key), right.get(key), result);
        if (changes.nodes.length || changes.edges.length) deltas.set(key, changes);
    }
    comparisons.set(result, deltas);
    return deltas;
}

/** @returns {string} */
function diagramChangeLabel() {
    const deltas = activeDiagramChanges();
    if (!deltas?.size) return 'No changes';
    for (const name of deltas.keys()) {
        if (deltas.size === 1 && name.length <= 12) return name + ' Δ';
    }
    return 'Graph Δ';
}

// The tab strip owns any spare width. A caption cannot shrink its tabs
// or change the height of the drawing when a new item is previewed.
/** @type {WeakMap<Element, Element>} */
const captions = new WeakMap();

/**
 * @param {Element} host
 * @param {boolean} active
 */
function syncDiagramCaption(host, active) {
    if (!host.matches('[data-graph-node-id], [data-graph-edge-id]')) return;
    const hint = /** @type {HTMLElement | null | undefined} */ (host.closest('.info-tab-panel')?.previousElementSibling?.querySelector('.info-graph-summary'));
    if (!hint) return;
    if (active) {
        const label = /** @type {HTMLElement | null} */ (host.querySelector('foreignObject div'))?.title;
        const text = label || host.querySelector('title')?.textContent || host.getAttribute('aria-label') || '';
        // Values and deltas follow the connection name and keys. Preserve the
        // new value on narrow panes. Only the ellipsis moves to the start.
        const content = document.createElement('bdi');
        content.dir = 'ltr';
        content.textContent = (text.length > 400 ? text.slice(0, 196) + ' … ' + text.slice(-200) : text)
            .replaceAll('\n', ' · ');
        hint.replaceChildren(content);
        hint.title = text.slice(0, 2048);
        captions.set(hint, host);
    } else if (captions.get(hint) === host) {
        hint.textContent = '';
        hint.removeAttribute('title');
        captions.delete(hint);
    }
}

/**
 * @param {DiagramChange<InfoGraphEdge | InfoGraphNode>} change
 * @returns {string}
 */
function changeDescription(change) {
    if (change.status !== 'modified') return change.status === 'added' ? 'Added' : 'Removed';
    const value = /** @param {InfoGraphEdge | InfoGraphNode} item */ (item) =>
        ['from' in item && item.label, item.text].filter(Boolean).join(' · ');
    const a = value(change.a), b = value(change.b);
    if (a === b) return change.membership ? 'Operators changed' : 'Input binding changed';
    // Keep common keys and flags just once. Compare whole parts only.
    const left = a.split(' · '), right = b.split(' · ');
    let i = 0;
    while (i < left.length && left[i] === right[i]) i++;
    return [...left.slice(0, i), (left.slice(i).join(' · ') || '∅') + ' → ' +
        (right.slice(i).join(' · ') || '∅')].join(' · ');
}

/**
 * @param {HTMLElement} host
 * @param {DiagramChanges} changes
 * @param {PlanDiffSide} side
 */
function annotate(host, changes, side) {
    /** @type {Array<() => void>} */
    const undo = [];

    /**
     * @template {InfoGraphNode | InfoGraphEdge} T
     * @param {DiagramChange<T>[]} items
     * @param {string} attr
     */
    function mark(items, attr) {
        if (!items.length) return;
        /** @type {Map<string, DiagramChange<T>>} */
        const byId = new Map();
        for (const change of items) {
            const item = change[side];
            if (item) byId.set(item.id, change);
        }
        for (const el of host.querySelectorAll('[' + attr + ']')) {
            const change = byId.get(el.getAttribute(attr) ?? '');
            if (!change) continue;
            const label = /** @type {HTMLElement | null} */ (el.querySelector('foreignObject div'));
            const title = label?.title ?? '';
            const svgTitle = el.querySelector('title');
            const description = changeDescription(change);
            const summary = change.status === 'modified' && !change.membership ? description : title + '\n' + description;
            el.setAttribute('data-graph-change', side);
            el.setAttribute('aria-description', description);
            if (label) label.title = summary;
            if (svgTitle) svgTitle.textContent = summary;
            if (el.classList.contains('info-target-current')) syncDiagramCaption(el, true);
            undo.push(() => {
                el.removeAttribute('data-graph-change');
                el.removeAttribute('aria-description');
                if (label) label.title = title;
                if (svgTitle) svgTitle.textContent = title;
                if (el.classList.contains('info-target-current')) syncDiagramCaption(el, true);
            });
        }
    }
    mark(changes.nodes, 'data-graph-node-id');
    mark(changes.edges, 'data-graph-edge-id');
    annotated.set(host, { changes, clear: () => undo.forEach(reset => reset()) });
}

/** @param {ParentNode} root */
function syncDiagramComparisons(root) {
    const hosts = /** @type {NodeListOf<HTMLElement>} */ (root.querySelectorAll('[data-comparison-key]'));
    if (!hosts.length) return;
    const { diffA: a, diffB: b } = diffRuntime();
    const deltas = activeDiagramChanges();
    for (const host of hosts) {
        const { comparisonKey: key, si, gi, ri } = host.dataset;
        /** @type {DiagramChanges | undefined} */
        let changes;
        const matches = /** @param {RuleRef | null} ref */ (ref) => RuleRefs.same(ref, Number(si), Number(gi), Number(ri));
        const side = matches(a) ? 'a' : matches(b) ? 'b' : null;
        if (key && side) changes = deltas?.get(key);
        const previous = annotated.get(host);
        if (previous?.changes === changes) continue;
        previous?.clear();
        annotated.delete(host);
        if (changes && side) annotate(host, changes, side);
    }
}

export { diagramChangeLabel, syncDiagramComparisons, syncDiagramCaption };
