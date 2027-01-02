import { planEdgeDecorationKey, planGraphIndex, planInputLabel, planNodeDecorationKey } from './01_plan_graph.js';
import { RuleRefs, TraceStore } from './02_trace_store.js';
import { currentTraceStore } from './12_trace_access.js';
import { latestGraphFrame, matchingGraphCamera, publishGraphFrame } from './17_plan_follow.js';
import { shareGraphRows } from './17_plan_alignment.js';
import { htmlEscape } from './04_core_services.js';
import { operatorClass } from './06_syntax.js';
import { treeEstimateTextWidth } from './17_tree_model.js';
import { graphArrowDefs, traceIconSvg } from './06_icons.js';
import { InfoTargetController } from './09_info_target_controller.js';
import { TraceActionBoundary } from './11_action_contracts.js';
import { diffFieldValueHtml, renderLabelSpan, sharedHueClass, treeSearchContext } from './17_tree_projection.js';
import { compactPlanRows, edgePathData, graphEdgeWindow, layoutPlanBackEdges } from './17_plan_graph_layout.js';
import {
    graphProjection,
    sharedGraphProjection,
    cardHasFooter,
    CARD_BASE_HEIGHT,
    MAX_CARD_FIELDS
} from './17_plan_graph_projection.js';
import { PlanGraphViews, planGraphMetadataSource, planGraphSourceTargetIds } from './17_plan_runtime.js';
import {
    alignedGraphSession,
    requestedPlanPositionStability,
    rootGraphCamera,
    cameraForGraphAnchor,
    clearPlanSelection,
    graphAnchor,
    graphSession,
    publishGraphAnchor
} from './17_plan_view_state.js';
import { reactivateActiveSearchMatchForRule } from './21_search_projection.js';
import { scheduleDiffMoveArrows } from './22_diff_view_arrows.js';

/** @import { CardField, DashWindow, GraphBackEdgeLayout, GraphNodeLayout, GraphPoint } from './types/graph' */
/** @import { GraphRoute, MountedEdge, PlanGraph, PlanGraphLayout } from './types/graph' */
/** @import { PlanNode, PlanNodeId, RuleRef } from './types/model' */
/** @import { GraphAnchorPoint, GraphCamera, PlanDiffRenderOptions, PlanDiffRowDecoration } from './types/plans' */
/** @import { PlanGraphAnchorKey, PlanGraphView, PlanTargetView } from './types/plans' */
/** @import { TreeIdScope, TreeScrollBlock, TreeTarget } from './types/tree' */

const MAX_MOUNTED_NODES = 800;
const MAX_MOUNTED_EDGES = 2400;
const EDGE_LAYER_MIN_EDGES = 256;
const EDGE_LAYER_MIN_SCALE = 0.1;
// Below this scale cards switch to a label-only presentation.
const SEMANTIC_ZOOM_SCALE = 0.7;
// Below this, labels would be unreadable even enlarged; cards show their operator kind.
const KIND_ZOOM_SCALE = 0.40;
// At the usual overview scale, prefer an ellipsis to a single tiny label
// among legible neighbors. The complete name stays on the card and in search.
const MIN_CAPTION_SIZE = 20;
// In a wide comparison the short operator captions still fit at this
// scale. Show the complete change before falling back to one end of it.
const COMPARISON_OVERVIEW_SCALE = 0.32;
// Reveal matches with enough room to read their field values.
const READABLE_FIT_SCALE = 0.85;
// The opening zoom of a large plan: zoomed-out labels are still legible.
const OVERVIEW_SCALE = 0.54;
/** @type {WeakMap<PlanGraphLayout, PlanGraphLayout>} */
const compactLayouts = new WeakMap();

/**
 * @param {PlanGraphLayout} layout
 * @param {PlanGraphLayout} basis
 * @returns {PlanGraphLayout}
 */
function overviewLayout(layout, basis) {
    let compact = compactLayouts.get(layout);
    if (!compact) {
        compact = compactPlanRows(layout, basis, CARD_BASE_HEIGHT);
        compactLayouts.set(layout, compact);
    }
    return compact;
}
/** @type {Partial<Record<string, readonly [number, number]>>} */
const ARROW_DIRECTIONS = {
    ArrowLeft: [-1, 0], ArrowRight: [1, 0], ArrowUp: [0, -1], ArrowDown: [0, 1]
};

// Compact relational algebra needs only four paths. The bundled mono
// font and common system fallbacks can lack the outer join characters.
// Keep the original text in the SVG description and the full accessible
// operator name on the card. Only a leading operator gets this treatment.

/**
 * @param {string} text
 * @returns {string}
 */
function graphCaptionHtml(text) {
    if (!/^[⋈⟕⟖⟗](?:\s|$)/.test(text)) return htmlEscape(text);
    const symbol = text[0];
    const left = symbol === '⟕' || symbol === '⟗' ? 'M1 2H4M1 12H4' : '';
    const right = symbol === '⟖' || symbol === '⟗' ? 'M14 2H17M14 12H17' : '';
    return '<svg class="plan-graph-symbol" viewBox="0 0 18 14" fill="none" stroke="currentColor" ' +
        'stroke-width="1.7" stroke-linejoin="round" stroke-linecap="round"><desc>' + symbol +
        '</desc><path d="M4 2V12L14 2V12Z' + left + right + '"/></svg>' + htmlEscape(text.slice(1));
}

/**
 * @param {number} nodes
 * @param {number} inputs
 * @returns {string}
 */
function graphSizeLabel(nodes, inputs) {
    return nodes + (nodes === 1 ? ' node' : ' nodes') + ' · ' + inputs + (inputs === 1 ? ' input' : ' inputs');
}

/* Every node reachable through consumers (up) or inputs (down). */

/**
 * @param {PlanGraphLayout} layout
 * @param {number} start
 * @param {'up' | 'down'} direction
 * @returns {Set<number>}
 */
function graphReach(layout, start, direction) {
    /** @type {Set<number>} */
    const seen = new Set();
    const stack = [start];
    while (stack.length) {
        const i = /** @type {number} */ (stack.pop());
        const links = direction === 'up' ? layout.nodes[i].incoming : layout.nodes[i].outgoing;
        for (const ei of links) {
            const next = direction === 'up' ? layout.edges[ei].from : layout.edges[ei].to;
            if (!seen.has(next)) { seen.add(next); stack.push(next); }
        }
    }
    return seen;
}

/* The compared pair a graph camera belongs to, or null for a plain plan. */

/**
 * @param {PlanGraphAnchorKey | 'tree'} source
 * @returns {string | null}
 */
function comparedPair(source) {
    if (source.startsWith('combined:')) return source.slice('combined:'.length);
    return source.startsWith('diff:') ? source.slice('diff:'.length, -2) : null;
}

/**
 * @param {HTMLElement} container
 * @param {PlanNode} tree
 * @param {RuleRef} ref
 * @param {string} key
 * @param {PlanGraphAnchorKey} anchorKey
 * @param {TreeIdScope} idScope
 * @param {boolean} showFields
 * @param {boolean} showPinned
 * @param {string} query
 * @param {PlanDiffRenderOptions} [options]
 * @returns {PlanGraphView}
 */
function renderPlanGraph(
    container, tree, ref, key,
    anchorKey, idScope, showFields,
    showPinned, query, options
) {
    const fullscreen = idScope !== '';
    const projection = graphProjection(tree, showFields, showPinned, options, !fullscreen && anchorKey === 'plain' ? ref : undefined);
    const { fields } = projection;
    const sharedProjection = options && sharedGraphProjection(options);
    const alignedSession = options?.alignment ? alignedGraphSession(options.alignment.key) : null;
    container.dataset.planPositions = sharedProjection ? 'aligned' : projection.positionStatus ?? 'independent';
    // Cards appear once, on the final layout (Dagre, then stabilized
    // positions); until then the view has no geometry and shows a placeholder.
    let pending = true;
    /** @type {Parameters<typeof revealTarget> | null} */
    let pendingReveal = null;
    /** @type {GraphCamera | null} */
    let previewCamera = null;
    let revealing = false;
    /** @type {PlanGraphLayout} */
    let layout = { nodes: [], edges: [], byId: new Map(), width: 0, height: 0 };
    let intrinsic = layout;
    let detailed = layout;
    let geometryChanged = false;
    /** @type {GraphBackEdgeLayout[]} */
    let backEdges = [];
    /** @type {GraphRoute[]} */
    let edges = [];
    /** @type {Map<number, string>} */
    const decorations = new Map();
    let backExtent = 0;
    const index = planGraphIndex(tree);
    const session = graphSession(ref, anchorKey, fullscreen);
    const { pick } = session;
    // A neighbor may still be showing its independent layout while the
    // renderer switches an entire row to stable positions.
    const seriesKey = fullscreen ? undefined : TraceStore.planSeries(currentTraceStore(), ref);
    const series = requestedPlanPositionStability() ? seriesKey : undefined;
    const source = RuleRefs.key(ref.si, ref.gi, ref.ri);
    let sendFrame = false;
    /** @type {ReturnType<typeof latestGraphFrame>} */
    let lastFollow;
    container.classList.add('plan-graph-wrap');
    container.dataset.planLayout = 'pending';
    container.scrollTop = 0;
    container.scrollLeft = 0;
    container.innerHTML = '<div class="plan-graph-placeholder"></div>' +
        '<div class="plan-graph-viewport" tabindex="0" role="group" hidden ' +
        'aria-label="Plan graph. Select a node to highlight its paths or a connection to trace its endpoints. Press Escape to clear. Drag or scroll to pan; Control or Command scroll to zoom. Arrow keys pan; plus and minus zoom; 0 fits; 1 shows actual size. Tab enters nodes; arrow keys, Home, and End move between them.">' +
        '<svg class="plan-graph-edges" aria-hidden="true"></svg><div class="plan-graph-nodes"></div></div>' +
        '<div class="plan-graph-status" role="status"></div>';

    /**
     * @template {Element} T
     * @param {string} selector
     * @returns {T}
     */
    function required(selector) {
        const element = /** @type {T | null} */ (container.querySelector(selector));
        if (element === null) throw new Error('Plan graph shell is missing ' + selector);
        return element;
    }
    const placeholder = /** @type {HTMLElement} */ (required('.plan-graph-placeholder'));
    const viewport = /** @type {HTMLElement} */ (required('.plan-graph-viewport'));
    const svg = /** @type {SVGSVGElement} */ (required('.plan-graph-edges'));
    const cards = /** @type {HTMLElement} */ (required('.plan-graph-nodes'));
    const status = /** @type {HTMLElement} */ (required('.plan-graph-status'));

    /** @type {Map<number, HTMLElement>} */
    const mounted = new Map();
    /** @type {Map<number, MountedEdge>} */
    const mountedEdges = new Map();
    /** @type {DashWindow | undefined} */
    let dashWindow;
    const events = new window.AbortController();
    const markerId = 'plan-arrow-' + key;
    const arrows = options ? ['ink', 'add', 'rem', 'modified'] : ['ink'];
    svg.innerHTML = graphArrowDefs(markerId, arrows);
    for (const name of arrows) svg.style.setProperty('--' + name + '-arrow', 'url(#' + markerId + '-' + name + ')');
    const markers = svg.querySelectorAll('marker');
    /** @type {number | null} */
    let frame = null;
    /** @type {number | null} */
    let hover = null;
    /** @type {GraphRoute | null} */
    let hoverEdge = null;
    /** @type {number | null} */
    let priority = null;
    // Roving focus: one card is the Tab stop and is never culled, so a focused
    // card survives panning and offscreen nodes are reachable by arrow keys.
    /** @type {number | null} */
    let roving = null;
    /** @type {{ id: number; x: number; y: number; moved: boolean } | null} */
    let dragging = null;
    /** @type {number | null} */
    let activePointer = null;
    /** @type {GraphRoute | null} */
    let touchEdge = null;
    let suppressClick = false;
    /** @type {number | null} */
    let lastFocused = null;
    let lastSize = { width: 0, height: 0 };
    /** @type {GraphCamera | null} */
    let lastPublishedCamera = null;
    let projectionOffsetY = 0;
    let lastPublishedOffsetY = 0;

    /**
     * @param {GraphRoute} edge
     * @returns {string}
     */
    function inputLabel(edge) {
        return 'input' in edge ? planInputLabel(layout.nodes[edge.from].node, edge.input) : edge.label ?? 'A';
    }
    // The info panel clips the bottom of the canvas. Measure the whole
    // rule as well, so moving its divider never looks like a window resize.
    // Include pending peers: their viewport is hidden until Dagre finishes,
    // but their container already occupies its final slot.

    /**
     * @param {number} width
     * @param {number} height
     */
    function measureFrame(width, height) {
        const outerHeight = container.closest('.rule-content')?.clientHeight ?? height;
        if (alignedSession) {
            const own = viewport.getBoundingClientRect();
            let top = own.top, bottom = own.bottom;
            PlanGraphViews.forEach(peer => {
                if (peer.container === container || peer.alignmentKey !== options?.alignment?.key ||
                    !peer.container.isConnected || peer.container.closest('[inert]')) return;
                const rect = peer.container.getBoundingClientRect();
                if (!rect.width || rect.top >= bottom || rect.bottom <= top) return;
                top = Math.max(top, rect.top);
                bottom = Math.min(bottom, rect.bottom);
                width = Math.min(width, peer.container.clientWidth);
            });
            projectionOffsetY = (top + bottom) / 2 - own.top - height / 2;
            if (bottom > top) height = bottom - top;
        }
        return { width, height, outerHeight, graphWidth: detailed.width, graphHeight: detailed.height };
    }
    function refreshAlignedPeers() {
        if (alignedSession) PlanGraphViews.forEach(peer => {
            if (peer.container !== container && peer.alignmentKey === options?.alignment?.key) peer.refresh();
        });
    }
    /** @returns {number} */
    function projectionCenterY(height = viewport.clientHeight) { return height / 2 + projectionOffsetY; }
    // Never reflow a visible graph because a peer has just scrolled into
    // view. Sample mounted rows at entry and when zoom reveals fields.
    function prepareRows() {
        if (!series || options) return;
        /** @type {PlanGraph[]} */
        const peers = [];
        PlanGraphViews.forEach(peer => {
            if (peer.container !== container && peer.series === series && peer.rowGraph) peers.push(peer.rowGraph);
        });
        detailed = shareGraphRows(intrinsic, peers);
    }

    /**
     * @param {number} scale
     * @returns {PlanGraphLayout}
     */
    function layoutForScale(scale) {
        return scale < SEMANTIC_ZOOM_SCALE ? overviewLayout(intrinsic, sharedProjection?.layout ?? intrinsic) : detailed;
    }

    /**
     * @param {number} scale
     * @returns {PlanGraphLayout | null}
     */
    function sharedLayout(scale) {
        const shared = sharedProjection?.layout ?? null;
        return shared && scale < SEMANTIC_ZOOM_SCALE ? overviewLayout(shared, shared) : shared;
    }
    /** @param {PlanGraphLayout} next */
    function useLayout(next) {
        if (next === layout) return;
        const hovered = hoverEdge ? edges.indexOf(hoverEdge) : -1;
        layout = next;
        backEdges = layoutPlanBackEdges(layout, options?.backEdges ?? []);
        edges = [...layout.edges, ...backEdges];
        hoverEdge = edges[hovered] ?? null;
        geometryChanged = true;
    }
    // Resolve against the live layout. A fullscreen view can change the
    // selection while the inline copy still has the previous geometry.
    /** @returns {GraphRoute | null} */
    function pinnedRoute() {
        const pin = pick.connection;
        if (!pin) return null;
        const from = layout.byId.get(pin.consumer), to = layout.byId.get(pin.source);
        if (from === undefined || to === undefined) return null;
        if (pin.input === null) return backEdges.find(edge => edge.from === from && edge.to === to) ?? null;
        const index = layout.nodes[from].outgoing.at(pin.input);
        if (index === undefined) return null;
        const edge = layout.edges[index];
        return edge.to === to && edge.input === pin.input ? edge : null;
    }

    /**
     * @param {GraphAnchorPoint} point
     * @param {(id: PlanNodeId) => GraphPoint | undefined} position
     * @param {number} scale
     * @param {(id: PlanNodeId) => PlanNodeId | undefined} [mapId]
     * @returns {GraphCamera | null}
     */
    function fromAnchor(point, position,
        scale, mapId) {
        return cameraForGraphAnchor({ ...point, dy: point.dy - projectionOffsetY }, position, scale, mapId);
    }
    // Leave room for the floating tools even when Dagre places the root
    // on the right. The canvas can still be panned underneath.
    /** @returns {GraphCamera} */
    function fitCamera({ width, height } = measureFrame(viewport.clientWidth, viewport.clientHeight)) {
        // Dagre already includes a 24-unit margin on each side. Fit the
        // content, keeping a small screen-space inset and clearing the tools
        // above the graph without duplicating that clearance below it.
        const top = Math.min(36, height / 3), bottom = Math.min(10, height / 10);
        const fit = /** @param {PlanGraphLayout} geometry */ (geometry) => Math.min(
            1, Math.max(1, width - 24) / (geometry.width + backExtent - 48),
            Math.max(1, height - top - bottom) / (geometry.height - 48));
        let scale = fit(detailed);
        const geometry = layoutForScale(scale);
        // If a fit depends on hiding fields, remain on the overview side of
        // the threshold. This avoids oscillation when resizing a tall plan.
        if (geometry !== detailed) scale = Math.min(SEMANTIC_ZOOM_SCALE - 0.01, fit(geometry));
        return { x: (geometry.width + backExtent) / 2, y: geometry.height / 2 - (top - bottom) / (2 * scale), scale };
    }
    // Fit while the cards can still show their labels. Larger plans open
    // on the root or selection. Comparisons first try to frame their changes.
    /** @returns {GraphCamera} */
    function initialCamera(size = measureFrame(viewport.clientWidth, viewport.clientHeight)) {
        const { width, height } = size;
        const fitted = fitCamera(size);
        const focusIds = pick.selected === null
            ? options?.alignment?.options.initialFocus ?? options?.initialFocus ?? [] : [pick.selected];
        // Prefer all visible nodes over a marginally larger fragment. The
        // shortened headings stay legible even when the fields disappear.
        if (fitted.scale >= (pick.selected === null ? KIND_ZOOM_SCALE : SEMANTIC_ZOOM_SCALE)) return fitted;
        const changes = /** @param {PlanGraphLayout} geometry */ (geometry) => focusIds.flatMap(id => {
            const i = geometry.byId.get(id);
            return i === undefined ? [] : [geometry.nodes[i]];
        });

        /**
         * @param {GraphNodeLayout[]} changes
         * @param {number} limit
         * @returns {GraphCamera}
         */
        function frameChanges(changes, limit) {
            const left = Math.min(...changes.map(node => node.x - node.width / 2));
            const right = Math.max(...changes.map(node => node.x + node.width / 2));
            const top = Math.min(...changes.map(node => node.y - node.height / 2));
            const bottom = Math.max(...changes.map(node => node.y + node.height / 2));
            const scale = Math.min(limit, Math.max(1, width - 48) / (right - left), Math.max(1, height - 72) / (bottom - top));
            return { x: (left + right) / 2, y: (top + bottom) / 2, scale };
        }
        const overview = sharedLayout(OVERVIEW_SCALE) ?? layoutForScale(OVERVIEW_SCALE);
        const extentWidth = layoutForScale(OVERVIEW_SCALE).width + backExtent;
        const detailChanges = changes(sharedProjection?.layout ?? detailed);
        if (detailChanges.length) {
            // A focused report should show both inputs when they fit at
            // detail zoom, without falling back to a fieldless overview.
            const target = detailChanges[0];
            if (pick.selected !== null && !options && target.outgoing.length === 2) {
                const inputs = target.outgoing.map(i => detailed.nodes[detailed.edges[i].to]);
                const context = frameChanges([target, ...inputs], 1);
                if (context.scale >= SEMANTIC_ZOOM_SCALE) return context;
            }
            const full = frameChanges(detailChanges, 1);
            if (full.scale >= SEMANTIC_ZOOM_SCALE) return full;
            const targets = changes(overview);
            const compact = frameChanges(targets, SEMANTIC_ZOOM_SCALE - 0.01);
            if (compact.scale >= OVERVIEW_SCALE) return compact;
            if (fitted.scale >= COMPARISON_OVERVIEW_SCALE) return fitted;
            // Aim at the first change in the upper third. Near an outer
            // edge, show more of the plan instead of centering empty space.
            const frame = /** @param {number} center @param {number} span @param {number} size @returns {number} */ (center, span, size) => {
                const half = Math.max(0, size / 2 - 24) / OVERVIEW_SCALE;
                return span <= 2 * half ? span / 2 : Math.min(span - half, Math.max(half, center));
            };
            return { x: frame(targets[0].x, extentWidth, width),
                y: frame(targets[0].y + height / 6 / OVERVIEW_SCALE, overview.height, height), scale: OVERVIEW_SCALE };
        }
        const root = overview.nodes[overview.byId.get(tree.id) ?? 0];
        return rootGraphCamera(overview.nodes, root, extentWidth, width, height, OVERVIEW_SCALE);
    }
    function syncAlignedCamera() {
        const next = sharedLayout(alignedSession?.camera?.scale ?? 1);
        if (!alignedSession || next === null) return;
        if (alignedSession.camera && alignedSession.basis && alignedSession.basis !== next) {
            const at = alignedSession.camera;
            const old = alignedSession.basis;
            const nearest = (alignedSession.anchor === null ? undefined : old.byId.get(alignedSession.anchor)) ?? nearestNode(at, old);
            const previous = nearest === null ? null : old.nodes[nearest];
            const mapped = previous ? next.byId.get(previous.node.id) : undefined;
            if (previous && mapped !== undefined) {
                const node = next.nodes[mapped];
                alignedSession.camera = { ...at, x: at.x + node.x - previous.x, y: at.y + node.y - previous.y };
            }
        }
        alignedSession.basis = next;
        if (alignedSession.camera) session.camera = { ...alignedSession.camera };
    }
    /** @returns {GraphCamera} */
    function camera() {
        syncAlignedCamera();
        return session.camera ?? initialCamera();
    }

    /**
     * @param {Element} element
     * @returns {number | null}
     */
    function cardIndex(element) {
        const text = /** @type {HTMLElement | null} */ (element.closest('[data-plan-node]'))?.dataset.planNode;
        return text === undefined ? null : Number(text);
    }
    // World (layout) coordinates to viewport pixels.

    /**
     * @param {GraphPoint} point
     * @param {GraphCamera} graphCamera
     * @param {number} width
     * @param {number} height
     * @returns {GraphPoint}
     */
    function project(point, graphCamera, width, height) {
        return {
            x: (point.x - graphCamera.x) * graphCamera.scale + width / 2,
            y: (point.y - graphCamera.y) * graphCamera.scale + projectionCenterY(height)
        };
    }

    /**
     * @param {PlanNode} node
     * @param {CardField} field
     * @param {PlanDiffRowDecoration | null} decoration
     * @returns {string}
     */
    function cardFieldHtml(node, field, decoration) {
        const change = decoration?.fieldChanges?.get(field.key) ?? null;
        // A combined card is both sides at once: show the change as old → new.
        const value = options?.combined && change && (change.a !== change.b || change.presentA !== change.presentB)
            ? (change.presentA ? '<span class="diff-label-del">' + htmlEscape(change.a) + '</span> → ' : '') +
                (change.presentB ? '<span class="diff-label-add">' + htmlEscape(change.b) + '</span>' : 'removed')
            : diffFieldValueHtml(field.value, change, decoration?.diffSide ?? null,
                planGraphMetadataSource(node, field.metaIndex, ref, idScope, options?.sources));
        const title = change ? (change.presentA ? change.a : '∅') + ' → ' + (change.presentB ? change.b : '∅') : field.value;
        return '<div class="plan-graph-field">' +
            '<button data-trace-action="open-metadata-details" data-meta-index="' + field.metaIndex + '"' +
            ' title="' + htmlEscape((field.side === 'a' ? 'A: ' : '') + field.label) + '">' +
            htmlEscape((field.side === 'a' ? 'A: ' : '') + field.label) + '</button>' +
            '<span title="' + htmlEscape(title) + '">' + value + '</span></div>';
    }

    /**
     * @param {GraphNodeLayout} node
     * @param {readonly CardField[]} rows
     * @returns {string}
     */
    function cardFooterHtml(node, rows) {
        if (!cardHasFooter(rows)) return '';
        const hidden = rows.length - MAX_CARD_FIELDS;
        const more = '+' + hidden + (hidden === 1 ? ' field' : ' fields');
        if (options?.sources) {
            /** @type {Map<'a' | 'b' | null, CardField>} */
            const firstBySide = new Map();
            for (const field of rows.slice(MAX_CARD_FIELDS)) if (!firstBySide.has(field.side)) firstBySide.set(field.side, field);
            return '<div class="plan-graph-footer">' + more + ' · ' +
                Array.from(firstBySide.values(), field => '<button data-trace-action="open-metadata-details" data-meta-index="' +
                    field.metaIndex + '">' + (field.side === 'a' ? 'A' : 'B') + ' Details</button>').join(' ') + '</div>';
        }
        return '<div class="plan-graph-footer"><button data-trace-action="open-metadata-details" data-meta-index="0" ' +
            'aria-label="Details for ' + htmlEscape(node.node.l) + '">' + more + ' · Details</button></div>';
    }

    /**
     * @param {GraphNodeLayout} node
     * @param {number} compactWidth
     * @returns {string}
     */
    function cardHtml(node, compactWidth) {
        const decoration = options?.rowDecorations.get(planNodeDecorationKey(node.node.id)) ?? null;
        const rows = fields.get(node.node);
        if (rows === undefined) throw new Error('Plan graph card fields are missing');
        const sourcePair = options?.sources?.nodes.get(node.node.id);
        const labelSource = sourcePair?.b ? { ref: options?.sources?.b.ref ?? ref, node: sourcePair.b }
            : sourcePair?.a ? { ref: options?.sources?.a.ref ?? ref, node: sourcePair.a } : { ref, node: node.node };
        const searchContext = treeSearchContext(labelSource.ref, labelSource.node.id);
        const aliasContext = sourcePair?.a && sourcePair.b && sourcePair.a.l === sourcePair.b.l && options?.sources
            ? treeSearchContext(options.sources.a.ref, sourcePair.a.id) : undefined;
        const shared = index.shared.get(node.node.id);
        const decision = rows[0]?.caption;
        const summary = decision ?? node.node.overviewLabel ?? (node.node.l.startsWith(node.node.op) &&
            treeEstimateTextWidth(node.node.l) * 1.65 > compactWidth - 22 ? node.node.op : '');
        const space = compactWidth - (shared === undefined ? 24 : 64);
        // Shrinking a long alias only to truncate it anyway costs legibility.
        const minimum = decision ? 14 : MIN_CAPTION_SIZE;
        const captionSize = /** @param {number} fit */ (fit) => fit >= 16 && node.node.overviewLabel ? fit : Math.max(minimum, fit);
        const cap = captionSize(Math.floor(space * 12 / Math.max(1, treeEstimateTextWidth(summary))));
        let html = '<div class="plan-graph-heading">' +
            (shared === undefined ? '' : '<span class="plan-graph-shared ' + sharedHueClass(shared) + '" title="Shared subplan ' +
                shared + ' (' + (index.uses.get(node.node.id) ?? 1) + ' uses)" aria-label="Shared subplan ' +
                shared + ', ' + (index.uses.get(node.node.id) ?? 1) + ' uses">↪' + shared + '</span>') +
            renderLabelSpan(labelSource.node, null, options?.sources && !sourcePair ? '' : query, searchContext,
                decoration, aliasContext, false, sourcePair?.a && !sourcePair.b ? 'fsdiff-a' : idScope) +
            (!query && summary ? '<span aria-hidden="true" class="plan-graph-overview ' +
                operatorClass(node.node) + '" style="font-size:min(var(--plan-heading-size, 12px),' + cap + 'px)">' +
                graphCaptionHtml(summary) + '</span>' : '') +
            (node.node.a.length && !rows.length ? '<button class="plan-graph-details" data-trace-action="open-metadata-details" ' +
                'data-meta-index="0" title="Details" aria-label="Details for ' + htmlEscape(node.node.l) + '">' +
                traceIconSvg('info') + '</button>' : '') + '</div>';
        for (const field of rows.slice(0, MAX_CARD_FIELDS)) html += cardFieldHtml(node.node, field, decoration);
        // Keep authored captions (e.g. a relation alias) at every overview
        // scale. Avoid making a short name twice as tall as its neighbors.
        const kind = summary || node.node.op;
        const fit = Math.floor((compactWidth - 18) * 12 / Math.max(1, treeEstimateTextWidth(kind)));
        const size = ' style="font-size:' + Math.min(28, captionSize(fit)) + 'px"';
        return html + cardFooterHtml(node, rows) + '<span class="plan-graph-kind ' + operatorClass(node.node) +
            '"' + size + ' aria-hidden="true">' + graphCaptionHtml(kind) + '</span>';
    }
    // A definition can be the last assignment of a wide projection. Keep
    // the operator and that assignment together, without resizing the card.
    /** @type {{ card: HTMLElement; symbol: string; restore(): void } | null} */
    let excerpt = null;

    /**
     * @param {HTMLElement} card
     * @param {string} symbol
     */
    function showDefinition(card, symbol) {
        if (excerpt?.card === card && excerpt.symbol === symbol) return;
        excerpt?.restore();
        const label = /** @type {HTMLElement | null} */ (card.querySelector('.tree-label'));
        const token = /** @type {HTMLElement | null | undefined} */ (label?.querySelector('[data-symbol-id="' + window.CSS.escape(symbol) + '"]'));
        if (!label || !token || !label.clientWidth) return;
        const left = token.offsetLeft - label.offsetLeft;
        const clipped = left + token.offsetWidth + 12 > label.clientWidth && label.scrollWidth > label.clientWidth;
        const operator = label.querySelector(':scope > .syntax-operator');
        /** @type {HTMLElement | null} */
        let gap = null;
        const offset = label.scrollLeft;
        if (clipped && !query && token.parentElement === label && operator && operator.nextSibling !== token) {
            const range = document.createRange();
            range.setStartAfter(operator);
            range.setEndBefore(token);
            gap = document.createElement('span');
            gap.hidden = true;
            range.surroundContents(gap);
        } else if (clipped) {
            label.scrollLeft = Math.max(0, left - label.clientWidth / 4);
        }
        token.classList.add('symbol-focus');
        excerpt = { card, symbol, restore() {
            token.classList.remove('symbol-focus');
            if (gap) gap.replaceWith(...gap.childNodes);
            if (clipped && !gap) label.scrollLeft = offset;
            excerpt = null;
        } };
    }

    /**
     * @param {number} i
     * @param {GraphNodeLayout} node
     * @returns {HTMLElement}
     */
    function mountCard(i, node) {
        const decoration = options?.rowDecorations.get(planNodeDecorationKey(node.node.id));
        const shell = document.createElement('div');
        shell.innerHTML = '<div class="plan-graph-card ' + htmlEscape(decoration?.className ?? '') + '"' +
            (decoration?.attrs ?? '') + '></div>';
        const card = /** @type {HTMLElement} */ (shell.firstElementChild);
        card.dataset.planNode = String(i);
        card.dataset.nodeId = node.node.id;
        card.setAttribute('role', 'group');
        card.setAttribute('aria-label', node.node.l);
        if (node.outgoing.length) {
            card.setAttribute('aria-keyshortcuts', 'Shift+ArrowLeft Shift+ArrowRight');
            const inputs = node.outgoing.slice(0, 10).map(i => {
                const edge = layout.edges[i];
                return inputLabel(edge).slice(0, 80) + ' ' + layout.nodes[edge.to].node.l.slice(0, 100);
            });
            if (node.outgoing.length > inputs.length) inputs.push('and ' + (node.outgoing.length - inputs.length) + ' more');
            card.setAttribute('aria-description', 'Inputs: ' + inputs.join(', '));
        }
        card.title = node.node.l;
        card.innerHTML = cardHtml(node, layoutForScale(OVERVIEW_SCALE).nodes[i].width);
        positionCard(card, node);
        cards.appendChild(card);
        mounted.set(i, card);
        return card;
    }

    /**
     * @param {HTMLElement} card
     * @param {GraphNodeLayout} node
     */
    function positionCard(card, node) {
        card.style.width = node.width + 'px';
        card.style.height = node.height + 'px';
        card.style.transform = 'translate(' + (node.x - node.width / 2) + 'px,' + (node.y - node.height / 2) + 'px)';
    }

    /**
     * @param {number} i
     * @param {GraphRoute} edge
     * @returns {MountedEdge}
     */
    function mountEdge(i, edge) {
        const decoration = decorations.get(i);
        const group = document.createElementNS('http://www.w3.org/2000/svg', 'g');
        group.setAttribute('class', 'plan-graph-edge' + (decoration ? ' ' + decoration : ''));
        group.dataset.planEdge = String(i);
        const title = document.createElementNS('http://www.w3.org/2000/svg', 'title');
        title.textContent = inputLabel(edge).slice(0, 120) + ' → ' + layout.nodes[edge.to].node.l.slice(0, 120);
        const path = document.createElementNS('http://www.w3.org/2000/svg', 'path');
        path.setAttribute('class', 'plan-graph-edge-line');
        path.setAttribute('marker-end', 'url(#' + markerId + ')');
        const hit = document.createElementNS('http://www.w3.org/2000/svg', 'path');
        hit.setAttribute('class', 'plan-graph-edge-hit');
        group.append(path, hit, title);
        svg.appendChild(group);
        const { left, right, top, bottom } = edge.bounds;
        // A short route costs less to keep intact, even at maximum zoom.
        const clipDashes = group.classList.contains('diff-mark-rem') && right - left + bottom - top > 4096;
        const entry = { group, path, hit, clipDashes };
        mountedEdges.set(i, entry);
        return entry;
    }
    // On a sparse graph the center can lie in a long edge. If shrinking
    // would hide every card, keep the closest previously visible card in
    // view at the same scale. Don't undo a pan into empty space. Linked
    // views make the decision on the same geometry, including one-sided nodes.

    /**
     * @param {{ width: number; height: number }} previous
     * @param {number} width
     * @param {number} height
     */
    function keepCardOnShrink(previous, width, height) {
        const at = session.camera;
        if (!at) return;
        let bestDistance = Infinity;
        /** @type {GraphPoint | null} */
        let nearest = null;
        for (const node of (sharedLayout(at.scale) ?? layout).nodes) {
            const dx = Math.abs(node.x - at.x) * at.scale;
            const dy = Math.abs(node.y - at.y) * at.scale;
            if (dx <= width / 2 && dy <= height / 2) return;
            if (dx > previous.width / 2 || dy > previous.height / 2) continue;
            const distance = dx * dx + dy * dy;
            if (distance < bestDistance) { bestDistance = distance; nearest = node; }
        }
        if (!nearest) return;
        session.camera = { x: nearest.x, y: nearest.y, scale: at.scale };
        moved();
    }
    // Reassigning an unchanged marker or viewBox can repaint every edge in
    // WebKit when only the focused input changed.

    /**
     * @param {SVGElement} element
     * @param {string} name
     * @param {string} value
     */
    function setSvgAttribute(element, name, value) {
        if (element.getAttribute(name) !== value) element.setAttribute(name, value);
    }

    // On dense plans a viewBox change can rasterize thousands of paths on
    // every wheel tick. Move the SVG (including its hit targets) as one layer
    // until the viewport leaves its margin. Culling still uses the live camera.
    /** @type {{ left: number; top: number; scale: number } | null} */
    let edgeOrigin = null;

    /**
     * @param {number} left
     * @param {number} top
     * @param {number} scale
     * @param {number} width
     * @param {number} height
     * @param {boolean} resized
     */
    function positionEdges(left, top, scale, width, height, resized) {
        // A very small Fit can put the SVG ports hundreds of thousands of
        // units apart. WebKit is much faster drawing that overview directly.
        if (edges.length < EDGE_LAYER_MIN_EDGES || scale < EDGE_LAYER_MIN_SCALE) {
            if (edgeOrigin) {
                edgeOrigin = null;
                svg.style.width = '';
                svg.style.height = '';
                svg.style.transform = '';
            }
            setSvgAttribute(svg, 'viewBox', [left, top, width / scale, height / scale].join(' '));
            return;
        }
        const pad = 96;
        if (!edgeOrigin || resized || edgeOrigin.scale !== scale ||
            Math.abs(left - edgeOrigin.left) * scale > pad || Math.abs(top - edgeOrigin.top) * scale > pad) {
            edgeOrigin = { left, top, scale };
            const w = width + 2 * pad, h = height + 2 * pad;
            svg.style.width = w + 'px';
            svg.style.height = h + 'px';
            setSvgAttribute(svg, 'viewBox', [left - pad / scale, top - pad / scale, w / scale, h / scale].join(' '));
        }
        const x = (edgeOrigin.left - left) * scale - pad;
        const y = (edgeOrigin.top - top) * scale - pad;
        svg.style.transform = 'translate3d(' + x + 'px,' + y + 'px,0)';
    }

    function paint(followed = false) {
        container.dataset.planPositions = sharedProjection ? 'aligned' : projection.positionStatus ?? 'independent';
        if (pending) { paintPlaceholder(); return; }
        const linked = cards.querySelector('.info-target-highlighted') !== null;
        const selected = linked || hoverEdge || pick.selected === null ? null : layout.byId.get(pick.selected) ?? null;
        // Read the host once, before any DOM writes. Projection is pure geometry;
        // per-card layout reads force reflow after every preceding card write.
        const width = viewport.clientWidth;
        const height = viewport.clientHeight;
        if (width === 0 || height === 0 || container.closest('[inert]')) return;
        const size = measureFrame(width, height);
        const owner = alignedSession ?? session;
        const previous = owner.frame;
        const resized = lastSize.width !== width || lastSize.height !== height;
        const reframe = !previous || previous.outerHeight !== size.outerHeight ||
            previous.graphWidth !== size.graphWidth || previous.graphHeight !== size.graphHeight ||
            previous.width !== size.width && (!alignedSession || lastSize.width > 0 && lastSize.width !== width);
        lastSize = { width, height };
        owner.frame = size;
        syncAlignedCamera();
        // Keep the same world point at the top. The pair owns this adjustment
        // once, even when both ResizeObservers fire or a peer joins later.
        const keepTop = !reframe && previous.height !== size.height && session.camera;
        if (keepTop) {
            session.camera = { ...keepTop, y: keepTop.y + (size.height - previous.height) / (2 * keepTop.scale) };
            if (alignedSession) alignedSession.camera = session.camera;
            if (session.basis) rememberCamera();
        }
        if (!followed && series !== undefined && !sendFrame && !previewCamera && !dragging) {
            followed = followCamera(series, width, height);
        }
        if (!session.camera || (!followed && reframe && session.camera.framing)) {
            const framing = session.camera?.framing ?? 'initial';
            session.camera = { ...(framing === 'fit' ? fitCamera(size) : initialCamera(size)), framing };
            if (alignedSession) {
                alignedSession.camera = session.camera;
                alignedSession.basis = sharedLayout(session.camera.scale);
                refreshAlignedPeers();
            }
        }
        useLayout(layoutForScale(session.camera.scale));
        const pinnedEdge = pinnedRoute();
        const connection = hoverEdge ?? (linked ? null : pinnedEdge);
        if (previous && !keepTop && !session.camera.framing && (width < previous.width || height < previous.height)) {
            keepCardOnShrink(previous, size.width, size.height);
        }
        if (resized || previewCamera?.scale !== session.camera.scale) previewCamera = null;
        const activeCamera = previewCamera ?? camera();
        // A linked follower owns a semantic anchor too, so leaving the pair or
        // disabling alignment cannot resurrect its pre-pan independent camera.
        if (!previewCamera && alignedSession && (session.basis?.layout !== detailed || lastPublishedCamera?.x !== activeCamera.x ||
            lastPublishedCamera.y !== activeCamera.y || lastPublishedCamera.scale !== activeCamera.scale || lastPublishedOffsetY !== projectionOffsetY)) rememberCamera();
        cards.style.transform = 'translate(' + (width / 2 - activeCamera.x * activeCamera.scale) + 'px,' +
            (projectionCenterY(height) - activeCamera.y * activeCamera.scale) + 'px) scale(' + activeCamera.scale + ')';
        // Counteract zoom in coarse type steps. Single-line headings never
        // change card geometry, and ordinary panning avoids style updates.
        const heading = Math.max(12, Math.min(24, Math.round(6 / activeCamera.scale) * 2)) + 'px';
        if (cards.style.getPropertyValue('--plan-heading-size') !== heading) {
            cards.style.setProperty('--plan-heading-size', heading);
        }
        viewport.classList.toggle('graph-zoomed-out', activeCamera.scale < SEMANTIC_ZOOM_SCALE);
        viewport.classList.toggle('graph-zoomed-far', activeCamera.scale < KIND_ZOOM_SCALE);
        // Hover only brightens a node's own edges; an explicit selection dims
        // everything outside its consumers (upstream) and inputs (downstream).
        const lineage = selectedLineage(selected);

        /** @type {Set<number>} */
        const visible = new Set();
        /** @type {Set<number>} */
        const omitted = new Set();
        /** @param {number} i */
        function include(i, keep = false) {
            const node = layout.nodes[i];
            const center = project(node, activeCamera, width, height);
            const halfWidth = node.width * activeCamera.scale / 2;
            const halfHeight = node.height * activeCamera.scale / 2;
            const offscreen = center.x + halfWidth < -80 || center.y + halfHeight < -80 ||
                center.x - halfWidth > width + 80 || center.y - halfHeight > height + 80;
            if (!keep && offscreen) return;
            if (visible.size < MAX_MOUNTED_NODES) visible.add(i);
            else omitted.add(i);
        }
        if (roving === null && layout.nodes.length) {
            const selectedIndex = pick.selected === null ? undefined : layout.byId.get(pick.selected);
            roving = selectedIndex ?? layout.byId.get(tree.id) ?? 0;
        }
        if (roving !== null) include(roving, true);
        if (priority !== null && priority !== roving) include(priority);
        layout.nodes.forEach((_, i) => {
            if (i !== priority && i !== roving) include(i);
        });
        for (const [i, card] of mounted) {
            if (visible.has(i)) continue;
            card.remove();
            mounted.delete(i);
        }
        for (const i of visible) {
            const node = layout.nodes[i];
            const existing = mounted.get(i);
            const card = existing ?? mountCard(i, node);
            if (existing && geometryChanged) positionCard(card, node);
            const stop = i === roving ? 0 : -1;
            if (!card.hasAttribute('tabindex') || card.tabIndex !== stop) {
                card.tabIndex = stop;
                card.querySelectorAll('button').forEach(button => { button.tabIndex = stop; });
            }
            card.classList.toggle('graph-selected', i === selected);
            const endpoint = connection?.from === i || connection?.to === i;
            card.classList.toggle('graph-edge-endpoint', endpoint);
            card.classList.toggle('graph-preview', connection ? endpoint && connection !== pinnedEdge :
                !linked && selected === null && hover === i);
            // Plan edges run from the consuming operator to its input.
            card.classList.toggle('graph-edge-receiver', connection?.from === i);
            card.classList.toggle('graph-upstream', lineage?.up.has(i) ?? false);
            card.classList.toggle('graph-downstream', lineage?.down.has(i) ?? false);
            card.classList.toggle('graph-muted', lineage !== null && i !== selected &&
                !lineage.up.has(i) && !lineage.down.has(i));
        }

        // Keep arrowheads legible at overview zoom.
        const arrowSize = Math.max(4.5, Math.min(6, 6 * activeCamera.scale)) / activeCamera.scale;
        for (const marker of markers) {
            setSvgAttribute(marker, 'markerWidth', String(arrowSize));
            setSvgAttribute(marker, 'markerHeight', String(arrowSize));
        }
        const left = activeCamera.x - width / (2 * activeCamera.scale);
        const top = activeCamera.y - projectionCenterY(height) / activeCamera.scale;
        const right = activeCamera.x + width / (2 * activeCamera.scale);
        const bottom = top + height / activeCamera.scale;
        positionEdges(left, top, activeCamera.scale, width, height, resized);
        const showInputs = activeCamera.scale >= SEMANTIC_ZOOM_SCALE;
        // Match the two non-scaling dash patterns in trace_view.css. Reuse
        // clipped paths within a padded window so small pans stay cheap.
        const period = (showInputs ? 9 : 17) / activeCamera.scale;
        const guard = 16 / activeCamera.scale;
        const reclip = !dashWindow || period !== dashWindow.period ||
            left - guard < dashWindow.left || top - guard < dashWindow.top ||
            right + guard > dashWindow.right || bottom + guard > dashWindow.bottom;
        if (reclip) {
            const pad = 384 / activeCamera.scale;
            dashWindow = { left: left - pad, right: right + pad, top: top - pad, bottom: bottom + pad, period };
        }
        const { visible: visibleEdges, limited: edgeLimit } = graphEdgeWindow(edges, layout.nodes,
            { left, top, right, bottom }, activeCamera.scale,
            { mounted: visible, omitted, active: connection, pinned: pinnedEdge, decorations, limit: MAX_MOUNTED_EDGES });
        for (const i of visibleEdges) {
            const edge = edges[i];
            const existing = mountedEdges.get(i);
            const { group, path, hit, clipDashes } = existing ?? mountEdge(i, edge);
            if (!existing || geometryChanged || (clipDashes && reclip)) {
                const stubs = 'input' in edge && !edge.backward;
                const d = edgePathData(edge.points, stubs, clipDashes ? dashWindow : undefined);
                setSvgAttribute(path, 'd', d);
                setSvgAttribute(hit, 'd', d);
            }
            // A linked group should trace its internal edges. Focusing its
            // primary card would otherwise light up an unrelated neighbor.
            const hovered = connection ? connection === edge : linked
                ? mounted.get(edge.from)?.classList.contains('info-target-highlighted') &&
                    mounted.get(edge.to)?.classList.contains('info-target-highlighted')
                : hover === edge.from || hover === edge.to;
            const inLineage = lineage !== null && (
                ((edge.to === selected || lineage.up.has(edge.to)) && lineage.up.has(edge.from)) ||
                ((edge.from === selected || lineage.down.has(edge.from)) && lineage.down.has(edge.to)));
            group.classList.toggle('graph-edge-active', !!hovered || inLineage);
            group.classList.toggle('graph-edge-pinned', connection === edge && edge === pinnedEdge);
            group.classList.toggle('graph-edge-muted', lineage !== null && !hovered && !inLineage);
            // Suppress badges when neighboring ports cannot fit their labels.
            const text = inputLabel(edge);
            const badgeWidth = Math.min(text.length, 19) * 7 + 10;
            const source = layout.nodes[edge.from];
            // An unlabelled unary operator has no ambiguous input order.
            const labelled = showInputs && 'input' in edge &&
                (source.outgoing.length > 1 || !!source.node.inputLabels?.[edge.input]) &&
                source.width * activeCamera.scale / (source.outgoing.length + 1) >= badgeWidth + 4;
            group.classList.toggle('graph-edge-labelled', labelled);
            if (labelled) {
                let badge = /** @type {SVGGElement | null} */ (group.querySelector('.plan-graph-port'));
                if (!badge) {
                    badge = document.createElementNS('http://www.w3.org/2000/svg', 'g');
                    badge.setAttribute('class', 'plan-graph-port');
                    badge.innerHTML = '<rect x="' + (-badgeWidth / 2) + '" y="3" width="' + badgeWidth +
                        '" height="18" rx="4"/><text text-anchor="middle" y="16">' +
                        htmlEscape(text.length > 19 ? text.slice(0, 18) + '…' : text) + '</text>';
                    group.appendChild(badge);
                }
                const start = edge.points[0];
                setSvgAttribute(badge, 'transform', 'translate(' + start.x + ',' + (start.y - ((!('input' in edge) || edge.backward) ? 24 / activeCamera.scale : 0)) + ') scale(' + 1 / activeCamera.scale + ')');
            }
        }
        geometryChanged = false;
        for (const [i, { group }] of mountedEdges) {
            if (visibleEdges.has(i)) continue;
            group.remove();
            mountedEdges.delete(i);
        }

        const previousFrame = series && latestGraphFrame(series);
        if (series && !previewCamera && !revealing && (sendFrame || (!options && activeCamera.framing === 'initial' &&
                (!previousFrame || reframe && !previousFrame.version && previousFrame.source === source)))) {
            // Publish once per painted gesture, never on a matching receiver.
            const version = sendFrame ? session.basis?.version ?? 0 : 0;
            sendFrame = false;
            const frame = publishGraphFrame(series, source, version, layout, activeCamera, visible, width, height, projectionOffsetY);
            if (frame) {
                lastFollow = frame;
                PlanGraphViews.forEach(peer => {
                    if (peer.series === series && peer.container !== container && !peer.alignmentKey) peer.follow();
                });
            }
        }
        const limited = omitted.size > 0 || edgeLimit;
        setStatus(graphSizeLabel(layout.nodes.length, edges.length) + ' · ' +
            (activeCamera.scale < 0.01 ? (activeCamera.scale * 100).toFixed(2) : Math.round(activeCamera.scale * 100)) + '%' +
            (projection.positionStatus === 'stable' ? ' · Stable positions' : '') +
            (pinnedEdge ? ' · Input ' + inputLabel(pinnedEdge) + ' · ' +
                layout.nodes[pinnedEdge.to].node.l.slice(0, 120) : ''), limited);
        InfoTargetController.reapplyActiveTargetHighlights();
        if (excerpt && (!excerpt.card.isConnected || !excerpt.card.matches('.graph-selected, .info-target-highlighted'))) {
            excerpt.restore();
        }
        if (pick.symbol && selected !== null) {
            const card = mounted.get(selected);
            if (card) showDefinition(card, pick.symbol);
        }
        reactivateActiveSearchMatchForRule(ref.si, ref.gi, ref.ri);
        const sourceA = options?.sources?.a.ref;
        if (sourceA) reactivateActiveSearchMatchForRule(sourceA.si, sourceA.gi, sourceA.ri);
        scheduleDiffMoveArrows();
    }
    /** @param {string} message */
    function setStatus(message, limited = false) {
        const notice = limited ? 'Zoom in for detail' : '';
        const description = message + (limited ? ' · Detail limit reached. ' : '');
        if (status.textContent === description + notice) return;
        status.classList.toggle('graph-detail-limit', limited);
        const summary = document.createElement('span');
        summary.textContent = description;
        status.replaceChildren(summary, notice);
    }
    // Without a final layout there is nothing to draw. A failure offers the
    // same plan in a view that needs no layout: Tree, or Split for Combined.
    function paintPlaceholder() {
        const failed = projection.dagreStatus === 'failed';
        const state = failed ? 'failed' : projection.layout === null ? 'pending' : 'stabilizing';
        container.dataset.planLayout = failed ? 'failed' : 'pending';
        if (placeholder.dataset.state !== state) {
            placeholder.dataset.state = state;
            placeholder.innerHTML = !failed
                ? '<p>' + (state === 'pending' ? 'Computing layout…' : 'Stabilizing positions…') + '</p>'
                : '<p>Graph layout failed: ' + htmlEscape(projection.failure || 'Dagre is unavailable') + '</p>' +
                    (options?.combined
                        ? '<button type="button"' + TraceActionBoundary.actionAttr('diff-presentation') +
                            ' data-diff-presentation="split">Show split</button>'
                        : '<button type="button"' + TraceActionBoundary.actionAttr('set-plan-view', ref.si, ref.gi, ref.ri) +
                            ' data-plan-mode="tree">Show as tree</button>');
        }
        let inputs = options?.backEdges?.length ?? 0;
        for (const node of index.nodes.values()) inputs += node.c.length;
        setStatus(graphSizeLabel(index.nodes.size, inputs) + ' · ' + (failed ? 'Layout failed' : 'Computing layout'));
    }
    /** @type {{ selected: number; up: Set<number>; down: Set<number> } | null} */
    let lineageCache = null;

    /**
     * @param {number | null} selected
     * @returns {{ up: Set<number>; down: Set<number> } | null}
     */
    function selectedLineage(selected) {
        if (selected === null) return null;
        if (lineageCache?.selected !== selected) {
            lineageCache = { selected, up: graphReach(layout, selected, 'up'), down: graphReach(layout, selected, 'down') };
        }
        return lineageCache;
    }
    function schedule() {
        if (frame !== null) return;
        frame = window.requestAnimationFrame(() => {
            frame = null;
            paint();
        });
    }
    // Keep the nearest card under the pointer when crossing the threshold
    // where metadata rows disappear. Linked panes use the same union card.

    /**
     * @param {GraphCamera} at
     * @param {number} scale
     * @param {number} x
     * @param {number} y
     * @returns {GraphCamera}
     */
    function zoomCenter(at, scale, x, y) {
        if (at.scale < SEMANTIC_ZOOM_SCALE && scale >= SEMANTIC_ZOOM_SCALE) prepareRows();
        const from = sharedLayout(at.scale) ?? layoutForScale(at.scale);
        const to = sharedLayout(scale) ?? layoutForScale(scale);
        const center = { x: at.x + x / at.scale, y: at.y + y / at.scale, scale };
        const nearest = from === to ? null : nearestNode(center, from);
        if (nearest !== null) {
            center.x += to.nodes[nearest].x - from.nodes[nearest].x;
            center.y += to.nodes[nearest].y - from.nodes[nearest].y;
        }
        return { x: center.x - x / scale, y: center.y - y / scale, scale };
    }
    // A trackpad fling or zoom into the margin must not send the whole
    // drawing off-screen. Bound the shared drawing, not individual cards,
    // so a long connection can still be followed across an empty region.

    /**
     * @param {GraphCamera} options
     * @returns {GraphCamera}
     */
    function boundGesture({ x, y, scale }) {
        const area = sharedLayout(scale) ?? layoutForScale(scale);
        const { width, height } = lastSize;
        const horizontal = (width / 2 - Math.min(40, width / 4)) / scale;
        const top = projectionCenterY(height);
        const vertical = Math.min(40, height / 4);
        return {
            x: Math.max(24 - horizontal, Math.min(x, area.width + backExtent - 24 + horizontal)),
            y: Math.max(24 - (height - top - vertical) / scale, Math.min(y, area.height - 24 + (top - vertical) / scale)),
            scale,
        };
    }
    // Zoom about a viewport point, keeping the world point under it fixed.
    /** @param {number} factor */
    function zoom(factor, point = { x: viewport.clientWidth / 2, y: projectionCenterY() }) {
        if (pending) return;
        const old = camera();
        const minimum = Math.min(fitCamera().scale, 0.1) / 2;
        const scale = Math.max(minimum, Math.min(2.5, old.scale * factor));
        const x = point.x - viewport.clientWidth / 2;
        const y = point.y - projectionCenterY();
        session.camera = boundGesture(zoomCenter(old, scale, x, y));
        moved(true);
    }

    /**
     * @param {number} x
     * @param {number} y
     */
    function pan(x, y) {
        const current = camera();
        const next = boundGesture({ scale: current.scale, x: current.x + x / current.scale, y: current.y + y / current.scale });
        if (next.x === current.x && next.y === current.y) return;
        session.camera = next;
        moved(true);
    }
    function fit() {
        if (pending) return;
        session.camera = { ...fitCamera(), framing: 'fit' };
        moved(true);
    }
    // Actual size centers the selected card when it is in view (select a card
    // in an overview, then 1:1), else zooms about the viewport center.
    function actualSize() {
        if (pending) return;
        const current = camera();
        const selected = pick.selected === null ? undefined : layout.byId.get(pick.selected);
        const node = selected === undefined ? undefined : layout.nodes[selected];
        const point = node && project(node, current, viewport.clientWidth, viewport.clientHeight);
        const visible = point !== undefined && point.x >= 0 && point.y >= 0 &&
            point.x <= viewport.clientWidth && point.y <= viewport.clientHeight;
        session.camera = selected !== undefined && visible
            ? { x: detailed.nodes[selected].x, y: detailed.nodes[selected].y, scale: 1 }
            : zoomCenter(current, 1, 0, 0);
        moved(true);
    }
    // The node a view switch should carry over: the selection, else the card
    // that last had keyboard focus. Never a merely centered card: revealing
    // it would expand subtrees the user collapsed in the tree.
    /** @returns {PlanNode | null} */
    function currentNode() {
        const id = pick.connection?.consumer ?? pick.selected;
        const selected = id === null ? undefined : index.nodes.get(id);
        if (selected !== undefined) return selected;
        return lastFocused === null ? null : layout.nodes[lastFocused].node;
    }

    /**
     * @param {GraphCamera} at
     * @param {PlanGraphLayout} geometry
     * @returns {number | null}
     */
    function nearestNode(at, geometry) {
        /** @type {number | null} */
        let best = null;
        let bestDistance = Infinity;
        geometry.nodes.forEach((node, i) => {
            const distance = (node.x - at.x) ** 2 + (node.y - at.y) ** 2;
            if (distance < bestDistance) {
                bestDistance = distance;
                best = i;
            }
        });
        return best;
    }
    // The visible selection, else the card nearest the center, with its
    // ancestors as fallbacks for projections that hide it.

    /**
     * @param {GraphCamera} at
     * @param {PlanNodeId | null} selected
     * @param {number} width
     * @param {number} height
     * @param {PlanGraphLayout} geometry
     * @returns {GraphAnchorPoint | null}
     */
    function anchorPoint(at, selected, width, height, geometry, offsetY = projectionOffsetY) {
        const selectedIndex = selected === null ? undefined : geometry.byId.get(selected);
        let anchor = nearestNode(at, geometry);
        if (selectedIndex !== undefined) {
            const selectedNode = geometry.nodes[selectedIndex];
            const center = { x: (selectedNode.x - at.x) * at.scale + width / 2,
                y: (selectedNode.y - at.y) * at.scale + height / 2 + offsetY };
            if (center.x >= 0 && center.y >= 0 && center.x <= width && center.y <= height) anchor = selectedIndex;
        }
        if (anchor === null) return null;
        const node = geometry.nodes[anchor];
        /** @type {PlanNodeId[]} */
        const nodes = [];
        for (let id = /** @type {PlanNodeId | null | undefined} */ (node.node.id); id !== null && id !== undefined; id = index.parents.get(id)) {
            nodes.push(id);
        }
        return { nodes, dx: (node.x - at.x) * at.scale, dy: (node.y - at.y) * at.scale + offsetY, scale: at.scale, selected };
    }
    // Every camera or selection change becomes the rule's latest anchor,
    // captured lazily from a snapshot of this moment.
    function moved(share = false) {
        if (share && series !== undefined) sendFrame = true;
        previewCamera = null;
        if (session.camera) useLayout(layoutForScale(session.camera.scale));
        if (alignedSession && session.camera && container.isConnected && !container.closest('[inert]')) {
            alignedSession.camera = { ...session.camera };
            alignedSession.basis = sharedLayout(session.camera.scale);
            const selected = pick.selected === null ? undefined : layout.byId.get(pick.selected);
            const point = selected === undefined ? null : project(layout.nodes[selected], session.camera, lastSize.width, lastSize.height);
            alignedSession.anchor = selected !== undefined && point && point.x >= 0 && point.y >= 0 &&
                point.x <= lastSize.width && point.y <= lastSize.height
                ? options?.alignment?.ids.get(layout.nodes[selected].node.id) ?? null
                : null;
            refreshAlignedPeers();
        }
        rememberCamera();
        schedule();
    }

    /**
     * @param {string} series
     * @param {number} width
     * @param {number} height
     * @returns {boolean}
     */
    function followCamera(series, width, height) {
        const frame = latestGraphFrame(series);
        if (!frame || frame.source === source || lastFollow === frame) return false;
        lastFollow = frame;
        // A deliberate local reveal, a new comparison's focus or the live
        // split camera takes precedence over an older series position.
        if (session.basis && session.basis.version >= frame.version) return false;
        if (frame.version === 0 && (options || session.camera && session.camera.framing !== 'initial')) return false;
        if (alignedSession && (alignedSession.camera || alignedSession.version >= frame.version)) return false;
        if (frame.scale >= SEMANTIC_ZOOM_SCALE && (session.camera?.scale ?? 0) < SEMANTIC_ZOOM_SCALE) prepareRows();
        const next = matchingGraphCamera(frame, layoutForScale(frame.scale), width, height, projectionOffsetY);
        if (!next) return false;
        session.camera = next;
        useLayout(layoutForScale(next.scale));
        if (alignedSession) {
            alignedSession.camera = { ...next };
            alignedSession.basis = sharedLayout(next.scale);
        }
        if (frame.version > 0) rememberCamera();
        else next.framing = 'initial';
        return true;
    }
    function rememberCamera() {
        const at = session.camera;
        const selected = pick.selected;
        const geometry = layout;
        const { width, height } = lastSize;
        const offsetY = projectionOffsetY;
        const version = publishGraphAnchor(ref, anchorKey,
            () => at === null ? null : anchorPoint(at, selected, width, height, geometry, offsetY), fullscreen);
        session.basis = { layout: detailed, version };
        if (alignedSession) alignedSession.version = version;
        lastPublishedCamera = at && { ...at };
        lastPublishedOffsetY = projectionOffsetY;
    }
    // A mounting view takes over the newest anchor of its rule (or, for a
    // diff pane, of its peer) unless its camera is already current for this
    // exact layout. Diff, presentation and field switches therefore keep the
    // same node at the same place and zoom instead of refitting.
    function adoptAnchor() {
        let own = graphAnchor(ref, fullscreen);
        // A self-comparison shows one rule twice; its two panes stay independent.
        if (own !== null && own.source !== anchorKey && own.source.startsWith('diff:') &&
                anchorKey.startsWith('diff:') && own.source.slice(0, -2) === anchorKey.slice(0, -2)) own = null;
        const peerOptions = options?.anchorPeer;
        const peer = peerOptions ? graphAnchor(peerOptions.ref, fullscreen) : null;
        const usePeer = peerOptions !== undefined && peer !== null && peer.version > (own?.version ?? 0) &&
            (!peerOptions.onlyFromCombined || peer.source.startsWith('combined:'));
        const anchor = usePeer ? peer : own;
        if (anchor === null) return;
        // A new comparison opens on its changes, unless the user had selected
        // a node: then that node stays where it was.
        if (options?.initialFocus?.length && comparedPair(anchor.source) !== comparedPair(anchorKey) &&
            !anchor.point()?.selected) return;
        if (session.camera && session.basis && (session.camera.framing || session.basis.layout === detailed) &&
            session.basis.version >= anchor.version) return;
        const point = anchor.point();
        const geometry = layoutForScale(point?.scale ?? session.camera?.scale ?? 1);
        const mapId = usePeer ? /** @param {PlanNodeId} id */ (id) => peerOptions.ids.get(id) : /** @param {PlanNodeId} id */ (id) => id;
        const position = /** @param {PlanNodeId} id */ (id) => {
            const i = geometry.byId.get(id);
            return i === undefined ? undefined : geometry.nodes[i];
        };
        const next = point && fromAnchor(point, position, session.camera?.scale ?? 1, mapId);
        if (point !== null && next !== null) {
            session.camera = next;
            // A Tree view or an unlinked graph may have published a newer
            // semantic anchor while the linked split camera was dormant.
            if (alignedSession && anchor.version > alignedSession.version) {
                alignedSession.camera = { ...next };
                alignedSession.basis = sharedLayout(next.scale);
                alignedSession.version = anchor.version;
                const sourceId = point.nodes.map(mapId).find(id => id !== undefined && layout.byId.has(id));
                alignedSession.anchor = sourceId === undefined ? null : options?.alignment?.ids.get(sourceId) ?? null;
            }
            if (anchor.source !== 'tree') {
                const selected = point.selected === null ? undefined : mapId(point.selected);
                const next = selected !== undefined && layout.byId.has(selected) ? selected : null;
                if (next !== pick.selected) {
                    clearPlanSelection(pick);
                    pick.selected = next;
                }
            }
        }
        session.basis = { layout: detailed, version: anchor.version };
    }
    /** @param {number} i */
    function focusNode(i) {
        roving = i;
        view.revealTarget({ type: 'node', nodeId: layout.nodes[i].node.id }, 'nearest')?.focus({ preventScroll: true });
    }
    // Nearest node ahead in an arrow's direction, penalizing sideways offset;
    // Home/End pick the first/last node in reading order.

    /**
     * @param {number} from
     * @param {string} key
     * @returns {number | null}
     */
    function nextNode(from, key) {
        const origin = layout.nodes[from];
        const direction = ARROW_DIRECTIONS[key];
        /** @type {number | null} */
        let best = null;
        let bestScore = Infinity;
        layout.nodes.forEach((candidate, i) => {
            /** @type {number} */
            let score;
            if (direction === undefined) {
                const readingOrder = candidate.y * 1e6 + candidate.x;
                score = key === 'Home' ? readingOrder : -readingOrder;
            } else {
                const dx = candidate.x - origin.x;
                const dy = candidate.y - origin.y;
                const along = dx * direction[0] + dy * direction[1];
                const across = Math.abs(dx * direction[1] - dy * direction[0]);
                score = along <= 0 ? Infinity : along + 2 * across;
            }
            if (score < bestScore) {
                bestScore = score;
                best = i;
            }
        });
        return best;
    }
    /** @param {Event} event */
    function stop(event) {
        event.preventDefault();
        event.stopPropagation();
    }

    /**
     * @param {Element | null} element
     * @returns {GraphRoute | null}
     */
    function edgeAt(element) {
        const index = /** @type {SVGGElement | null | undefined} */ (element?.closest('[data-plan-edge]'))?.dataset.planEdge;
        return index === undefined ? null : edges[Number(index)] ?? null;
    }

    /** @param {GraphRoute | null} edge */
    function previewEdge(edge) {
        if (!!edge !== !!hoverEdge) InfoTargetController.previewGraphConnection(container, !!edge);
        hoverEdge = edge;
    }

    /** @param {EventTarget | null} target */
    function hoverTarget(target, traceEdge = false) {
        const element = /** @type {Element | null} */ (target);
        const card = element ? cardIndex(element) : null;
        const edge = traceEdge && card === null ? edgeAt(element) : null;
        if (card === hover && edge === hoverEdge) return;
        hover = card;
        previewEdge(edge);
        schedule();
    }

    /** @returns {boolean} */
    function clearPick() {
        if (!clearPlanSelection(pick)) return false;
        schedule();
        return true;
    }

    /**
     * @param {number | null} index
     * @param {GraphRoute | null} [edge]
     */
    function select(index, edge = null) {
        const pane = container.closest('.rule-exp-wrap');
        if (pane) InfoTargetController.clearSelection(pane);
        const node = index === null ? null : layout.nodes[index].node.id;
        const same = edge ? edge === pinnedRoute() : node === pick.selected;
        clearPlanSelection(pick);
        hover = null;
        previewEdge(null);
        if (!same && edge) {
            pick.connection = { consumer: layout.nodes[edge.from].node.id, source: layout.nodes[edge.to].node.id,
                input: 'input' in edge ? edge.input : null };
        } else if (!same) pick.selected = node;
        if (index !== null && session.camera) delete session.camera.framing;
        moved();
    }

    // Keep keyboard focus on the consumer while tracing its ordered inputs.
    // A wide plan still has one Tab stop, regardless of the number of edges.

    /**
     * @param {number} card
     * @param {number} step
     */
    function traceInput(card, step) {
        /** @type {GraphRoute[]} */
        const inputs = layout.nodes[card].outgoing.map(i => layout.edges[i]);
        for (const edge of backEdges) if (edge.from === card) inputs.push(edge);
        if (!inputs.length) return;
        const current = pinnedRoute();
        const i = current ? inputs.indexOf(current) : -1;
        const next = i < 0 ? (step > 0 ? 0 : inputs.length - 1) : (i + step + inputs.length) % inputs.length;
        if (inputs[next] !== current) select(null, inputs[next]);
    }

    const signal = events.signal;
    viewport.addEventListener('wheel', event => {
        stop(event);
        let unit = 1;
        if (event.deltaMode === 1) unit = 20;
        else if (event.deltaMode === 2) unit = viewport.clientHeight;
        if (event.ctrlKey || event.metaKey) {
            const rect = viewport.getBoundingClientRect();
            const delta = Math.max(-120, Math.min(120, event.deltaY * unit));
            zoom(Math.exp(-delta * 0.01), { x: event.clientX - rect.left, y: event.clientY - rect.top });
        } else if (event.shiftKey) {
            pan((event.deltaY || event.deltaX) * unit, 0);
        } else {
            pan(event.deltaX * unit, event.deltaY * unit);
        }
    }, { passive: false, signal });
    viewport.addEventListener('pointerdown', event => {
        activePointer = event.pointerId;
        // Mobile browsers may move a click from the line to a nearby card.
        // Trust the original touch point, but only select on an actual click.
        touchEdge = event.isPrimary && event.pointerType === 'touch'
            ? edgeAt(document.elementFromPoint(event.clientX, event.clientY)) : null;
        if (dragging !== null || event.button !== 0 || (/** @type {Element} */ (event.target)).closest('button')) return;
        dragging = { id: event.pointerId, x: event.clientX, y: event.clientY, moved: false };
        suppressClick = false;
    }, { signal });
    viewport.addEventListener('pointermove', event => {
        if (!dragging || dragging.id !== event.pointerId) return;
        const dx = dragging.x - event.clientX;
        const dy = dragging.y - event.clientY;
        if (!dragging.moved && Math.abs(dx) + Math.abs(dy) < 4) return;
        dragging.moved = true;
        viewport.setPointerCapture(event.pointerId);
        viewport.classList.add('graph-dragging');
        pan(dx, dy);
        dragging.x = event.clientX;
        dragging.y = event.clientY;
    }, { signal });
    function endDrag() {
        if (dragging !== null) suppressClick = dragging.moved;
        dragging = null;
        viewport.classList.remove('graph-dragging');
    }
    /** @param {PointerEvent} event */
    function finishPointer(event) {
        if (event.type === 'pointercancel') touchEdge = null;
        if (activePointer === event.pointerId) activePointer = null;
        if (dragging?.id === event.pointerId) endDrag();
    }
    window.addEventListener('pointerup', finishPointer, { signal });
    window.addEventListener('pointercancel', finishPointer, { signal });
    window.addEventListener('blur', () => { activePointer = null; touchEdge = null; endDrag(); }, { signal });
    viewport.addEventListener('lostpointercapture', event => {
        // A touch's implicit capture can transfer from a card to the viewport.
        if (event.target === viewport) finishPointer(event);
    }, { signal });
    viewport.addEventListener('click', event => {
        const edge = event.detail > 0 ? touchEdge : null;
        touchEdge = null;
        if (suppressClick) { event.stopPropagation(); return; }
        if ((/** @type {Element} */ (event.target)).closest('button, [data-definition]')) return;
        const element = /** @type {Element} */ (event.target);
        if (edge) select(null, edge);
        else select(cardIndex(element), edgeAt(element));
    }, { signal });
    viewport.addEventListener('pointerover', event => {
        hoverTarget(event.target, event.pointerType !== 'touch' && !dragging);
    }, { signal });
    viewport.addEventListener('pointerleave', () => hoverTarget(null), { signal });
    viewport.addEventListener('focusin', event => {
        if (activePointer === null) previewEdge(null);
        const card = cardIndex(/** @type {Element} */ (event.target));
        // A linked jump moves focus for accessibility. It isn't a request
        // to preview the card's other inputs after the link is dismissed.
        hover = revealing ? null : card;
        if (card !== null) {
            lastFocused = card;
            roving = card;
            // Revealing during pointer focus can move a clipped card between
            // pointerdown and click, turning its click into a background click.
            if (activePointer === null && !revealing) view.revealTarget({ type: 'node', nodeId: layout.nodes[card].node.id }, 'nearest');
        }
        schedule();
    }, { signal });
    viewport.addEventListener('focusout', () => {
        if (activePointer === null) hoverTarget(null);
    }, { signal });
    viewport.addEventListener('keydown', event => {
        if ((/** @type {Element} */ (event.target)).closest('button') || event.ctrlKey || event.metaKey || event.altKey) return;
        const card = cardIndex(/** @type {Element} */ (event.target));
        if (card !== null && event.shiftKey && (event.key === 'ArrowLeft' || event.key === 'ArrowRight')) {
            traceInput(card, event.key === 'ArrowLeft' ? -1 : 1);
            stop(event);
            return;
        }
        // On a card, arrows/Home/End move focus; on the viewport, arrows pan.
        if (card !== null && /^(Arrow|Home$|End$)/.test(event.key)) {
            const next = nextNode(card, event.key);
            if (next !== null) focusNode(next);
            stop(event);
            return;
        }
        switch (event.key) {
            case '+':
            case '=':
                zoom(1.25);
                break;
            case '-':
                zoom(0.8);
                break;
            case '0':
                fit();
                break;
            case '1':
                actualSize();
                break;
            case 'ArrowLeft':
                pan(-60, 0);
                break;
            case 'ArrowRight':
                pan(60, 0);
                break;
            case 'ArrowUp':
                pan(0, -60);
                break;
            case 'ArrowDown':
                pan(0, 60);
                break;
            case 'Enter':
            case ' ':
                select(card);
                break;
            case 'Escape':
                if (pick.selected === null && !pick.connection) {
                    if (hoverEdge) hoverTarget(null);
                    return;
                }
                select(null);
                break;
            default:
                return;
        }
        stop(event);
    }, { signal });

    /**
     * @param {readonly TreeTarget[]} group
     * @returns {HTMLElement[]}
     */
    function visibleTargetElements(group) {
        /** @type {Set<number>} */
        const targets = new Set();
        /** @type {Set<number>} */
        const subtrees = new Set();
        for (const target of group) {
            const i = layout.byId.get(target.nodeId);
            if (i === undefined) continue;
            targets.add(i);
            if (target.type === 'subtree') subtrees.add(i);
        }
        // Only subtree roots seed the traversal. Explicit nodes add no descendants.
        for (const next of subtrees) {
            targets.add(next);
            for (const edge of layout.nodes[next].outgoing) subtrees.add(layout.edges[edge].to);
        }
        return Array.from(targets).flatMap(next => {
            const card = mounted.get(next);
            return card ? [card] : [];
        });
    }
    // At the reader's zoom, leave some context around an offscreen card
    // without recentering a legible heading or panning along the other axis.

    /**
     * @param {GraphNodeLayout} node
     * @param {GraphCamera} at
     * @param {number} width
     * @param {number} height
     * @returns {GraphCamera | null}
     */
    function contextCamera(node, at, width, height) {
        const center = project(node, at, width, height);
        const left = center.x - node.width * at.scale / 2;
        const top = center.y - node.height * at.scale / 2;

        /**
         * @param {number} start
         * @param {number} size
         * @param {number} min
         * @param {number} max
         * @param {number} label
         * @returns {number}
         */
        function shift(start, size, min, max, label) {
            const span = max - min;
            const opening = Math.min(size, label, span / 2);
            if (start >= min - 1 && start + opening <= max + 1) return 0;
            const space = Math.min(size, span * 0.8);
            const inset = Math.min(96, span * 0.23, (span - space) / 2);
            return start < min ? start - min - inset : start + space - max + inset;
        }
        const dx = shift(left, node.width * at.scale, 0, width, 105);
        const rect = viewport.getBoundingClientRect();
        let minY = 0;
        for (const tool of container.parentElement?.querySelectorAll('.plan-graph-controls, .plan-toolbar') ?? []) {
            const box = tool.getBoundingClientRect();
            if (left - dx + node.width * at.scale <= box.left - rect.left || left - dx >= box.right - rect.left) continue;
            minY = Math.max(minY, Math.min(height / 2, box.bottom - rect.top + 6));
        }
        const dy = shift(top, node.height * at.scale, minY, height, 34);
        return dx || dy ? { x: at.x + dx / at.scale, y: at.y + dy / at.scale, scale: at.scale } : null;
    }

    /**
     * @param {TreeTarget} target
     * @returns {((commit: boolean) => void) | null}
     */
    function previewTarget(target) {
        const i = layout.byId.get(target.nodeId);
        if (pending || i === undefined || !viewport.clientWidth || !viewport.clientHeight) return null;
        const preview = contextCamera(layout.nodes[i], camera(), viewport.clientWidth, viewport.clientHeight);
        if (!preview) return null;
        // A preview never publishes a camera to the other comparison pane.
        previewCamera = preview;
        paint();
        return commit => {
            if (previewCamera !== preview || events.signal.aborted) return;
            previewCamera = null;
            if (commit) {
                session.camera = preview;
                moved();
            } else {
                schedule();
            }
        };
    }

    /**
     * @param {TreeTarget} target
     * @param {TreeScrollBlock} block
     * @param {(element: HTMLElement) => void} [onReveal]
     * @returns {HTMLElement | null}
     */
    function revealTarget(target, block, onReveal) {
        // Search and information links may target a graph still computing its
        // layout; the latest request is revealed once the cards exist.
        if (pending) {
            if (index.nodes.has(target.nodeId)) pendingReveal = [target, block, onReveal];
            return null;
        }
        const i = layout.byId.get(target.nodeId);
        if (i === undefined) return null;
        const width = viewport.clientWidth;
        const height = viewport.clientHeight;
        const current = camera();
        const node = layoutForScale(current.scale).nodes[i];
        const center = project(node, current, width, height);
        const halfWidth = node.width * current.scale / 2;
        const halfHeight = node.height * current.scale / 2;
        const clipped = center.x - halfWidth < 0 || center.y - halfHeight < 0 ||
            center.x + halfWidth > width || center.y + halfHeight > height;
        previewCamera = null;
        // At overview zoom the operator replaces its assignments. Only an
        // explicit definition request needs to bring those assignments back.
        const needsLabel = target.symbol && current.scale < SEMANTIC_ZOOM_SCALE;
        if (block === 'context' || (block === 'definition' && !needsLabel)) {
            const next = contextCamera(node, current, width, height);
            if (next) {
                session.camera = next;
                moved();
            }
        } else if (block === 'center' || clipped || needsLabel) {
            const fit = Math.min(
                Math.max(READABLE_FIT_SCALE, current.scale),
                Math.max(1, width - 32) / detailed.nodes[i].width,
                Math.max(1, height - 32) / detailed.nodes[i].height
            );
            const scale = needsLabel ? Math.max(SEMANTIC_ZOOM_SCALE, fit) : fit;
            const destination = layoutForScale(scale).nodes[i];
            session.camera = { x: destination.x, y: destination.y, scale };
            moved();
        }
        priority = i;
        roving = i;
        paint();
        const element = mounted.get(i) ?? null;
        if (element && target.symbol) showDefinition(element, target.symbol);
        else if (block === 'context') excerpt?.restore();
        if (element && onReveal) {
            // Focusing the result synchronously sends focusin back to this
            // viewport. Keep that event from issuing a second reveal.
            revealing = true;
            try { onReveal(element); }
            finally { revealing = false; }
        }
        return element;
    }

    /**
     * @param {RuleRef} sourceRef
     * @param {TreeIdScope} [sourceScope]
     * @returns {PlanTargetView | null}
     */
    function targetViewForSource(sourceRef, sourceScope) {
        const same = /** @param {RuleRef} other @returns {boolean} */ (other) => other.si === sourceRef.si && other.gi === sourceRef.gi && other.ri === sourceRef.ri;
        const sources = options?.sources;
        if (!sources) return same(ref) && (sourceScope === undefined || sourceScope === idScope) ? view : null;
        const source = (/** @type {const} */ (['a', 'b'])).find(side => same(sources[side].ref) &&
            (sourceScope === undefined || sourceScope === (side === 'a' ? 'fsdiff-a' : 'fsdiff-b')));
        if (!source) return null;
        const translate = /** @param {TreeTarget} target @returns {TreeTarget | null} */ (target) => {
            const nodeId = sources[source].ids.get(target.nodeId);
            return nodeId === undefined ? null : { ...target, nodeId };
        };
        return {
            clearPick,
            visibleTargetElements: group => group.flatMap(target => planGraphSourceTargetIds(sources, source, target)).flatMap(id => {
                const i = layout.byId.get(id), card = i === undefined ? undefined : mounted.get(i);
                return card ? [card] : [];
            }),
            previewTarget: target => {
                const mapped = translate(target);
                return mapped === null ? null : previewTarget(mapped);
            },
            revealTarget: (target, block, onReveal) => {
                const mapped = translate(target);
                return mapped === null ? null : revealTarget(mapped, block, onReveal);
            }
        };
    }
    const observer = new ResizeObserver(() => {
        schedule();
        refreshAlignedPeers();
    });
    observer.observe(viewport);
    let unwatchProjection = () => {};
    /** @type {PlanGraphView} */
    const view = {
        ...(seriesKey !== undefined ? { series: seriesKey } : {}),
        ...(options?.alignment ? { alignmentKey: options.alignment.key } : {}),
        get rowGraph() { return options ? null : projection.layout ?? projection.graph; },
        follow() {
            // Complete a gesture in one frame. Unrelated plans skip all DOM work.
            if (!series || pending || sendFrame || previewCamera || dragging || !lastSize.height ||
                !followCamera(series, lastSize.width, lastSize.height)) return;
            if (frame !== null) window.cancelAnimationFrame(frame);
            frame = null;
            paint(true);
        },
        container, ref, idScope, tree, fit, zoom, actualSize, currentNode, refresh: schedule, clearPick,
        visibleTargetElements, previewTarget, revealTarget, targetViewForSource,
        visibleNodeElements(ids) {
            /** @type {HTMLElement[]} */
            const cards = [];
            for (const [index, card] of mounted) {
                if (ids.has(layout.nodes[index].node.id)) cards.push(card);
            }
            return cards;
        },
        metadataSourceForElement: element => {
            const i = cardIndex(element);
            const metaIndex = Number(element.getAttribute('data-meta-index'));
            return i === null ? null : planGraphMetadataSource(layout.nodes[i].node, metaIndex, ref, idScope, options?.sources);
        },
        dispose: () => {
            previewEdge(null);
            unwatchProjection();
            events.abort();
            observer.disconnect();
            if (frame !== null) window.cancelAnimationFrame(frame);
            container.classList.remove('plan-graph-wrap');
            delete container.dataset.planLayout;
            delete container.dataset.planPositions;
        }
    };
    // The final layout of a projection never changes once it exists, so the
    // view mounts its geometry exactly once.
    /** @returns {PlanGraphLayout | null} */
    function finalLayout() {
        return projection.positionStatus === 'pending' ? null : projection.layout;
    }
    /** @param {PlanGraphLayout} next */
    function mount(next) {
        pending = false;
        intrinsic = detailed = next;
        prepareRows();
        useLayout(layoutForScale(session.camera?.scale ?? 1));
        if (options) edges.forEach((edge, i) => {
            const mark = 'input' in edge
                ? options.edgeDecorations.get(planEdgeDecorationKey(layout.nodes[edge.from].node.id, edge.input))
                : 'diff-mark-rem graph-back-edge';
            if (mark) decorations.set(i, mark);
        });
        // Back-edge lanes may run right of every card; fitting includes them.
        backExtent = 0;
        for (const edge of backEdges) backExtent = Math.max(backExtent, edge.bounds.right + 28 - layout.width);
        placeholder.remove();
        viewport.hidden = false;
        container.dataset.planLayout = 'dagre';
        // Natural bounds let a still image fit the complete plan without
        // measuring only the fraction of cards currently mounted.
        viewport.dataset.graphWidth = String(Math.ceil(detailed.width + backExtent));
        viewport.dataset.graphHeight = String(Math.ceil(detailed.height));
        if (alignedSession) measureFrame(viewport.clientWidth, viewport.clientHeight);
        adoptAnchor();
        syncAlignedCamera();
        const reveal = pendingReveal;
        pendingReveal = null;
        if (reveal) revealTarget(...reveal);
        else paint();
    }
    function projectionChanged() {
        if (events.signal.aborted) return;
        const next = pending ? finalLayout() : null;
        if (next !== null) mount(next);
        else schedule();
    }
    PlanGraphViews.attach(view);
    unwatchProjection = projection.watch(projectionChanged);
    const ready = finalLayout();
    if (ready !== null) mount(ready);
    else paint();
    return view;
}

export { renderPlanGraph };
