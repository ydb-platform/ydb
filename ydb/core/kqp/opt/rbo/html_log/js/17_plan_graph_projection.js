import { TraceStore } from './02_trace_store.js';
import { currentTraceStore } from './12_trace_access.js';
import { activePinnedFieldKeys, pinnedFieldRenderSignature } from './12_trace_field_preferences.js';
import { planNodeDecorationKey } from './01_plan_graph.js';
import { buildPlanGraph, layoutPlanBackEdges } from './17_plan_graph_layout.js';
import { requestDagreLayout } from './17_plan_dagre_layout.js';
import { projectAlignedPlanLayout } from './17_plan_alignment.js';
import { stabilizedGraphProjection } from './17_plan_neighbor_projection.js';
import { requestedPlanPositionStability } from './17_plan_view_state.js';
import { treeEstimateTextWidth } from './17_tree_model.js';

/** @import { CardField, GraphProjection, IntrinsicGraphProjection, PlanGraphLayout } from './types/graph' */
/** @import { PlanNode, RuleRef } from './types/model' */
/** @import { PlanDiffRenderOptions, PlanDiffRowDecoration } from './types/plans' */

// Only visible metadata needs a two-column minimum. Keep short operators
// narrow in wide ranks, but allow enough room for input and reference badges.
const CARD_MIN_WIDTH = 114;
const CARD_FIELDS_WIDTH = 164;
const MAX_CARD_FIELDS = 8;
const CARD_BASE_HEIGHT = 42;
const CARD_FIELD_HEIGHT = 22;
const CARD_FOOTER_HEIGHT = 23;
// Single-line cards keep sibling headings and input ports aligned.
const CARD_MAX_WIDTH = 252;
const CHAIN_CARD_MAX_WIDTH = 318;
/** @type {WeakMap<PlanNode, number>} */
const widthLimits = new WeakMap();

// Single-input pipelines have no siblings competing for horizontal space.

/**
 * @param {PlanNode} node
 * @returns {boolean}
 */
function isPipeline(node) {
    if (!node.c.length) return false;
    while (node.c.length) {
        const input = node.c[0];
        if (node.c.length !== 1 || 'ref' in input) return false;
        node = input;
    }
    return true;
}

/**
 * @param {PlanNode} root
 * @returns {number}
 */
function graphCardWidthLimit(root) {
    let limit = widthLimits.get(root);
    if (limit === undefined) {
        limit = isPipeline(root) ? CHAIN_CARD_MAX_WIDTH : CARD_MAX_WIDTH;
        widthLimits.set(root, limit);
    }
    return limit;
}
const CARD_LABEL_CHROME = 46;
// At overview zoom the heading can use twice the normal size. Keep the
// operator readable before spending any spare space on its arguments.
const CARD_OVERVIEW_FONT_SCALE = 2;

/**
 * @param {PlanNode} node
 * @returns {number}
 */
function overviewWidth(node) {
    if (node.overviewLabel) {
        return treeEstimateTextWidth(node.overviewLabel) * CARD_OVERVIEW_FONT_SCALE + 26;
    }
    return node.l.startsWith(node.op)
        ? treeEstimateTextWidth(node.op) * CARD_OVERVIEW_FONT_SCALE + 26
        : 0;
}

/**
 * @param {readonly string[]} labels
 * @returns {number}
 */
function cardLabelWidth(labels) {
    return Math.max(0, ...labels.map(treeEstimateTextWidth)) + CARD_LABEL_CHROME;
}
// Retain the latest field projection so remounting does not repeat expensive
// work. Weak keys let evicted payloads release geometry.
/** @type {WeakMap<PlanNode, { signature: string; value: IntrinsicGraphProjection }>} */
const projections = new WeakMap();
// Changed diff fields show on cards whatever the Fields and Pinned toggles say,
// so a comparison's changed keys are part of the field projection.
/** @type {WeakMap<ReadonlyMap<string, PlanDiffRowDecoration>, string>} */
const changedFieldSignatures = new WeakMap();

/**
 * @param {PlanDiffRenderOptions | undefined} options
 * @returns {string}
 */
function changedFieldSignature(options) {
    const decorations = options?.rowDecorations;
    if (decorations === undefined) return '';
    let signature = changedFieldSignatures.get(decorations);
    if (signature === undefined) {
        /** @type {Array<[string, string[]]>} */
        const entries = [];
        for (const [key, decoration] of decorations) {
            if (decoration.fieldChanges?.size) entries.push([key, Array.from(decoration.fieldChanges.keys())]);
        }
        signature = entries.length ? JSON.stringify(entries) : '';
        changedFieldSignatures.set(decorations, signature);
    }
    return signature;
}

/**
 * @param {PlanNode} root
 * @param {boolean} showFields
 * @param {boolean} showPinned
 * @param {PlanDiffRenderOptions} [options]
 * @returns {IntrinsicGraphProjection}
 */
function intrinsicGraphProjection(root, showFields, showPinned, options) {
    const sources = options?.sources;
    // Two pipelines can branch when their inputs are combined. Size both
    // sources against that shared topology before laying out either pane.
    const maxWidth = graphCardWidthLimit(options?.alignment?.tree ?? root);
    const signature = JSON.stringify([maxWidth, sources ? false : showFields, sources ? false : showPinned, pinnedFieldRenderSignature(),
        sources && [sources.a.showFields, sources.a.showPinned, sources.b.showFields, sources.b.showPinned],
        options?.combined, changedFieldSignature(options)]);
    const cached = projections.get(root);
    if (cached?.signature === signature) return cached.value;
    /** @type {Map<PlanNode, CardField[]>} */
    const fields = new Map();
    /** @type {Set<string>} */
    const pinned = new Set(activePinnedFieldKeys());
    const pinnedOrder = new Map(Array.from(pinned, (key, i) => [key, i]));
    const store = currentTraceStore();
    /** @type {Set<string>} */
    const priority = new Set(TraceStore.nodeFields(store).filter(f => f.inlineDiff).map(f => f.key));
    const graph = buildPlanGraph(root, node => {
        const rows = TraceStore.nodeFieldRows(store, node);
        const changed = options?.rowDecorations.get(planNodeDecorationKey(node.id))?.fieldChanges ?? null;
        const sourcePair = sources?.nodes.get(node.id);
        const sourceFields = sourcePair?.fields;
        const keysA = sourcePair?.a ? new Set(sourcePair.a.a.map(field => /** @type {string} */ (field.key))) : null;
        /** @type {CardField[]} */
        const visibleFields = rows.flatMap((row, metaIndex) => {
            const key = TraceStore.fieldRowFieldKey(row);
            const side = sourceFields?.[metaIndex]?.side ?? null;
            const source = side === null ? null : sources?.[side];
            // A shared field is visible if either original source requests it;
            // its displayed value and metadata action still use B's version.
            const sharedA = side === 'b' && keysA?.has(key) ? sources?.a : null;
            // Fields shows every field; a pinned key also shows on its own when
            // pinned fields are shown, so it never disappears with them off.
            const showsFields = (source?.showFields ?? showFields) || sharedA?.showFields === true;
            const showsPinned = (source?.showPinned ?? showPinned) || sharedA?.showPinned === true;
            return showsFields || pinned.has(key) && showsPinned || changed?.has(key) === true
                ? [{ key, label: TraceStore.fieldRowKey(row), value: TraceStore.fieldRowValue(row), metaIndex, side }]
                : [];
        });
        // Use the same priority as the tree when only some changes will fit.
        const rank = /** @param {string} key @returns {number} */ (key) => changed?.has(key)
            ? (priority.has(key) ? -2 : -1) : (pinnedOrder.get(key) ?? pinned.size);
        visibleFields.sort((a, b) => rank(a.key) - rank(b.key));
        fields.set(node, visibleFields);
        // A union card must fit either source's label.
        const label = cardLabelWidth(sourcePair ? [sourcePair.a?.l ?? '', sourcePair.b?.l ?? ''] : [node.l]);
        let overview = sourcePair
            ? Math.max(overviewWidth(sourcePair.a ?? node), overviewWidth(sourcePair.b ?? node))
            : overviewWidth(node);
        // At overview zoom metadata rows disappear. Keep a short changed
        // decision beside its operator, never in the normal plan caption.
        const first = visibleFields.at(0);
        const change = first && priority.has(first.key) && changed?.get(first.key);
        if (change) {
            const value = options?.combined && change.presentA
                ? change.a + '→' + (change.presentB ? change.b : '∅') : first.value;
            if (value && value.length <= 24) {
                const head = node.overviewLabel && node.overviewLabel.length + value.length <= 24
                    ? node.overviewLabel : node.op;
                if (head.length + value.length <= 26) {
                    first.caption = head + ' · ' + value;
                    overview = Math.max(overview, treeEstimateTextWidth(first.caption) * CARD_OVERVIEW_FONT_SCALE + 26);
                }
            }
        }
        // A short title can still own several labelled input slots. Include
        // both sides since a removed/reversed input can be a union back edge.
        const inputs = Math.max(node.c.length, sourcePair?.a?.c.length ?? 0, sourcePair?.b?.c.length ?? 0);
        let minimum = Math.max(CARD_MIN_WIDTH, (inputs + 1) * 42);
        for (const field of visibleFields.slice(0, MAX_CARD_FIELDS)) {
            const delta = options?.combined && changed?.get(field.key);
            const value = delta ? (delta.presentA ? delta.a + ' → ' : '') +
                (delta.presentB ? delta.b : 'removed') : field.value;
            const text = treeEstimateTextWidth(field.label) + treeEstimateTextWidth(value);
            minimum = Math.max(minimum, CARD_FIELDS_WIDTH, Math.ceil(text * (delta ? 1 : 11 / 12)) + 35);
        }
        if (cardHasFooter(visibleFields)) minimum = Math.max(minimum, 206);
        const limit = first?.caption ? CHAIN_CARD_MAX_WIDTH : maxWidth;
        const width = Math.min(limit, Math.max(minimum, Math.ceil(Math.max(label, overview))));
        return {
            width,
            captionWidth: Math.min(width, Math.max(CARD_MIN_WIDTH, (inputs + 1) * 34, Math.ceil(overview || label))),
            height: CARD_BASE_HEIGHT +
                Math.min(MAX_CARD_FIELDS, visibleFields.length) * CARD_FIELD_HEIGHT +
                (cardHasFooter(visibleFields) ? CARD_FOOTER_HEIGHT : 0)
        };
    });
    /** @type {IntrinsicGraphProjection} */
    const value = { watch: changed => watchDagreProjection(value, changed), graph, layout: null, fields, dagreStatus: 'idle', failure: '', job: null, listeners: new Set() };
    projections.set(root, { signature, value });
    return value;
}

/**
 * @param {IntrinsicGraphProjection} projection
 * @param {() => void} changed
 * @returns {() => void}
 */
function watchDagreProjection(projection, changed) {
    projection.listeners.add(changed);
    if (projection.dagreStatus === 'idle') {
        projection.dagreStatus = 'pending';
        const job = projection.job = requestDagreLayout(projection.graph);
        void job.promise.then(layout => {
            if (projection.job !== job) return;
            projection.layout = layout;
            projection.dagreStatus = 'ready';
        }, /** @param {unknown} error */ (error) => {
            if (projection.job !== job) return;
            projection.failure = error instanceof Error ? error.message : 'Dagre is unavailable';
            projection.dagreStatus = 'failed';
        }).then(() => {
            if (projection.job !== job) return;
            projection.job = null;
            projection.listeners.forEach(listener => listener());
        });
    }
    return () => {
        projection.listeners.delete(changed);
        // A search/fullscreen rerender may immediately subscribe to the same
        // projection. Cancel only after that synchronous handover has finished.
        window.queueMicrotask(() => {
            if (projection.listeners.size || !projection.job) return;
            const job = projection.job;
            projection.job = null;
            projection.dagreStatus = 'idle';
            job.cancel();
        });
    };
}

// Each visible field label opens its own details. Hidden fields are reached
// through a heading icon; only truncated cards need a footer.

/**
 * @param {readonly CardField[]} rows
 * @returns {boolean}
 */
function cardHasFooter(rows) {
    return rows.length > MAX_CARD_FIELDS;
}

/** @type {WeakMap<GraphProjection, WeakMap<GraphProjection, Map<'a' | 'b', GraphProjection>>>} */
const alignedProjections = new WeakMap();

// The union alone is laid out. Each source retains its node identities, fields,
// input order and decorations, while borrowing the union's card positions.

/**
 * @param {PlanNode} root
 * @param {boolean} showFields
 * @param {boolean} showPinned
 * @param {PlanDiffRenderOptions} [options]
 * @param {RuleRef} [plainRef]
 * @returns {GraphProjection}
 */
function graphProjection(
    root, showFields, showPinned,
    options, plainRef
) {
    const source = intrinsicGraphProjection(root, showFields, showPinned, options);
    const alignment = options?.alignment;
    if (!alignment) {
        return plainRef && !options && requestedPlanPositionStability()
            ? stabilizedGraphProjection(currentTraceStore(), plainRef, root, source,
                (_ref, referenceRoot) => intrinsicGraphProjection(referenceRoot, showFields, showPinned))
            : source;
    }
    const shared = intrinsicGraphProjection(alignment.tree, false, false, alignment.options);
    let sharedSources = alignedProjections.get(source);
    if (!sharedSources) alignedProjections.set(source, sharedSources = new WeakMap());
    let sides = sharedSources.get(shared);
    if (!sides) sharedSources.set(shared, sides = new Map());
    const cached = sides.get(alignment.side);
    if (cached) return cached;
    /** @type {PlanGraphLayout | null} */
    let basis = null;
    /** @type {PlanGraphLayout | null} */
    let projected = null;
    /** @type {GraphProjection} */
    const value = {
        get layout() {
            const next = shared.layout;
            if (next !== null && basis !== next) {
                basis = next;
                projected = projectAlignedPlanLayout(source.graph, next, alignment.ids,
                    layoutPlanBackEdges(next, alignment.options.backEdges ?? []), {
                        side: alignment.side, edges: alignment.options.inputSources ?? new Map(),
                        backEdges: alignment.options.backEdges ?? []
                    });
            }
            return projected;
        },
        graph: source.graph,
        fields: source.fields,
        get dagreStatus() { return shared.dagreStatus; },
        get failure() { return shared.failure; },
        watch: changed => shared.watch(changed)
    };
    sides.set(alignment.side, value);
    return value;
}

/**
 * @param {PlanDiffRenderOptions} options
 * @returns {GraphProjection | null}
 */
function sharedGraphProjection(options) {
    const alignment = options.alignment;
    return alignment ? intrinsicGraphProjection(alignment.tree, false, false, alignment.options) : null;
}
export {
    graphProjection,
    sharedGraphProjection,
    intrinsicGraphProjection,
    cardHasFooter,
    CARD_BASE_HEIGHT,
    MAX_CARD_FIELDS
};
