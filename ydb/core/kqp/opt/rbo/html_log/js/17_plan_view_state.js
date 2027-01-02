import { ruleHasPlanText } from './12_trace_access.js';
import { activeTraceIds } from './12_trace_selection.js';
import { ViewSessionStore } from './12_view_sessions.js';

/** @import { GraphNodeLayout } from './types/graph' */
/** @import { PlanNodeId, RuleRef } from './types/model' */
/** @import { AlignedGraphSession, GraphAnchor, GraphAnchorPoint, GraphCamera, GraphSession } from './types/plans' */
/** @import { PlanGraphAnchorKey, PlanSelection, PlanViewMode, PlanViewSession } from './types/plans' */
/** @import { ViewSessionScopePolicy } from './types/runtime' */

const positionPreference = ViewSessionStore.createGlobalScope('plan-positions', /** @type {ViewSessionScopePolicy<{ keep: boolean }>} */ ({
    clone: value => ({ ...value })
}));
/** @returns {boolean} */
function requestedPlanPositionStability() { return positionPreference.get(undefined)?.keep ?? false; }
/** @param {boolean} keep */
function setPlanPositionStability(keep) { positionPreference.set(undefined, { keep }); }
const alignedCameras = ViewSessionStore.createTraceScope('aligned-graph-camera', /** @type {ViewSessionScopePolicy<AlignedGraphSession>} */ ({
    positional: true,
    clone: value => ({ ...value, camera: value.camera && { ...value.camera } }),
    reconcileDocument: value => ({ key: value.key, version: 0, anchor: null, camera: null, basis: null })
}));

/**
 * @param {string} key
 * @returns {AlignedGraphSession}
 */
function alignedGraphSession(key) {
    const traces = activeTraceIds();
    let session = alignedCameras.get(traces);
    if (session?.key !== key) {
        session = { key, version: 0, anchor: null, camera: null, basis: null };
        alignedCameras.set(traces, session);
    }
    return session;
}

/* Where the user was looking, independent of any one layout: a node (then its
 * ancestors, should a projection hide it), its screen offset from the viewport
 * center, and the zoom. A null scale keeps the receiving view's own zoom. */
/* The latest place any view of a rule was looked at. Views publish on every
 * camera move, so the point is only computed when another view reads it. */

/**
 * @param {PlanSelection} pick
 * @returns {boolean}
 */
function clearPlanSelection(pick) {
    if (pick.selected === null && !pick.connection) return false;
    pick.selected = null;
    delete pick.symbol;
    delete pick.connection;
    return true;
}

let anchorVersion = 0;
/** @returns {GraphSession} */
function emptyGraphSession() { return { camera: null, pick: { selected: null }, basis: null }; }

/**
 * @param {GraphSession} view
 * @returns {GraphSession}
 */
function cloneGraphSession(view) {
    return { camera: view.camera && { ...view.camera }, pick: { ...view.pick }, basis: view.basis && { ...view.basis },
        ...(view.frame ? { frame: view.frame } : {}) };
}

/**
 * @param {PlanViewSession} session
 * @returns {PlanViewSession}
 */
function clonePlanView(session) {
    return {
        mode: session.mode,
        ...(session.initialNode && { initialNode: session.initialNode }),
        plain: cloneGraphSession(session.plain),
        diff: session.diff && { key: session.diff.key,
            a: cloneGraphSession(session.diff.a), b: cloneGraphSession(session.diff.b) },
        combined: session.combined && { key: session.combined.key, view: cloneGraphSession(session.combined.view) },
        // Anchors are immutable once read; sharing one between snapshots is safe.
        anchor: session.anchor
    };
}
// The dialog shares the selection and borrows the starting camera once. Its
// independent layout, pan and zoom must never write through to the timeline.
/** @type {WeakMap<PlanViewSession, PlanViewSession>} */
let fullscreenViews = new WeakMap();
function clearFullscreenViews() { fullscreenViews = new WeakMap(); }

const sessions = ViewSessionStore.createRuleScope('plan-view', /** @type {ViewSessionScopePolicy<PlanViewSession>} */ ({
    clone: clonePlanView,
    // Comparison keys belong to one document's endpoint coordinates.
    reconcileDocument: session => ({ ...session, diff: null, combined: null })
}));

/**
 * @param {RuleRef} ref
 * @returns {PlanViewSession}
 */
function planViewSession(ref, fullscreen = false) {
    const session = sessions.getOrCreate(ref, () => ({ mode: 'tree', plain: emptyGraphSession(), diff: null, combined: null, anchor: null }));
    if (!fullscreen) return session;
    let overlay = fullscreenViews.get(session);
    if (!overlay) {
        overlay = clonePlanView(session);
        fullscreenViews.set(session, overlay);
    }
    return overlay;
}
/** @param {RuleRef} ref */
function resetGraphCamera(ref) {
    const session = sessions.get(ref);
    if (!session) return;
    session.anchor = null;
    for (const view of [session.plain, session.diff?.a, session.diff?.b, session.combined?.view]) {
        if (!view) continue;
        view.camera = null;
        view.basis = null;
        delete view.frame;
    }
}
function resetGraphAlignment() {
    alignedCameras.remove(activeTraceIds());
}

/**
 * @param {RuleRef} ref
 * @returns {PlanViewMode}
 */
function planViewMode(ref) {
    const mode = sessions.get(ref)?.mode ?? 'tree';
    return mode === 'text' && !ruleHasPlanText(ref) ? 'tree' : mode;
}

/**
 * @param {RuleRef} ref
 * @param {PlanViewMode} mode
 */
function setPlanViewMode(ref, mode) { planViewSession(ref).mode = mode; }

/**
 * @param {RuleRef} ref
 * @param {PlanNodeId} id
 * @param {string} [symbol]
 */
function seedPlanNode(ref, id, symbol) {
    planViewSession(ref).initialNode = { selected: id, ...(symbol && { symbol }) };
}

/**
 * @param {RuleRef} ref
 * @param {PlanGraphAnchorKey} key
 * @returns {GraphSession}
 */
function graphSession(ref, key, fullscreen = false) {
    const session = planViewSession(ref);
    const view = cameraSession(session, key);
    // Seed only the first mounted view. Escape or another selection should
    // survive remounting and changes between graph and tree.
    if (session.initialNode !== undefined) {
        Object.assign(view.pick, session.initialNode);
        delete session.initialNode;
    }
    if (!fullscreen) return view;
    const overlay = cameraSession(planViewSession(ref, true), key);
    overlay.pick = view.pick;
    return overlay;
}

/**
 * @param {PlanViewSession} session
 * @param {PlanGraphAnchorKey} key
 * @returns {GraphSession}
 */
function cameraSession(session, key) {
    if (key === 'plain') return session.plain;
    if (key.startsWith('combined:')) {
        if (session.combined?.key !== key) session.combined = { key, view: emptyGraphSession() };
        return session.combined.view;
    }
    const pair = key.slice(0, -2);
    const side = key.endsWith(':a') ? 'a' : 'b';
    if (session.diff?.key !== pair) session.diff = { key: pair, a: emptyGraphSession(), b: emptyGraphSession() };
    return session.diff[side];
}

/**
 * @param {RuleRef} ref
 * @param {boolean} fullscreen
 * @returns {GraphAnchor | null}
 */
function graphAnchor(ref, fullscreen) { return planViewSession(ref, fullscreen).anchor; }

/**
 * @param {RuleRef} ref
 * @param {GraphAnchor['source']} source
 * @param {() => GraphAnchorPoint | null} capture
 * @returns {number}
 */
function publishGraphAnchor(ref, source, capture, fullscreen = false) {
    let read = false;
    /** @type {GraphAnchorPoint | null} */
    let point = null;
    const version = ++anchorVersion;
    planViewSession(ref, fullscreen).anchor = {
        version, source,
        point() {
            if (!read) { point = capture(); read = true; }
            return point;
        }
    };
    return version;
}
// On a large plan, distant ranks can extend several screens beyond the
// root. Frame the populated portion of the opening viewport when possible.
// Include partially visible cards so we never pan a visible branch away.

/**
 * @param {readonly GraphNodeLayout[]} nodes
 * @param {GraphNodeLayout} root
 * @param {number} span
 * @param {number} width
 * @param {number} height
 * @param {number} scale
 * @returns {GraphCamera}
 */
function rootGraphCamera(nodes, root, span,
    width, height, scale) {
    const inset = Math.min(height / 2, 36 + root.height / 2 * scale);
    const y = root.y + (height / 2 - inset) / scale;
    const half = width / (2 * scale);
    const x = span <= 2 * half ? span / 2 : Math.min(span - half, Math.max(half, root.x));
    let left = root.x - root.width / 2, right = root.x + root.width / 2;
    for (const node of nodes) {
        if (Math.abs(node.y - y) > height / (2 * scale) + node.height / 2 ||
                Math.abs(node.x - x) > half + node.width / 2) continue;
        left = Math.min(left, node.x - node.width / 2);
        right = Math.max(right, node.x + node.width / 2);
        if (right - left >= 2 * half) return { x, y, scale };
    }
    return { x: (left + right) / 2, y, scale };
}

/* The camera that puts the anchor's first present node (or nearest present
 * ancestor) at the same screen offset and zoom. Ids are optionally mapped
 * into this layout first (a diff peer's ids into this side's). */

/**
 * @param {GraphAnchorPoint} point
 * @param {(id: PlanNodeId) => { x: number; y: number } | undefined} position
 * @param {number} fallbackScale
 * @param {(id: PlanNodeId) => PlanNodeId | undefined} [mapId]
 * @returns {GraphCamera | null}
 */
function cameraForGraphAnchor(
    point, position,
    fallbackScale, mapId = id => id
) {
    for (const id of point.nodes) {
        const mapped = mapId(id);
        const node = mapped === undefined ? undefined : position(mapped);
        if (node === undefined) continue;
        const scale = point.scale ?? fallbackScale;
        return { x: node.x - point.dx / scale, y: node.y - point.dy / scale, scale };
    }
    return null;
}

export {
    clearFullscreenViews,
    resetGraphAlignment,
    resetGraphCamera,
    seedPlanNode,
    rootGraphCamera,
    alignedGraphSession,
    requestedPlanPositionStability,
    setPlanPositionStability,
    cameraForGraphAnchor,
    clearPlanSelection,
    graphAnchor,
    graphSession,
    planViewMode,
    publishGraphAnchor,
    setPlanViewMode
};
