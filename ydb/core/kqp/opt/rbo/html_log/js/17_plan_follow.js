import { activeTraceIds } from './12_trace_selection.js';
import { ViewSessionStore } from './12_view_sessions.js';

/** @import { FollowFrame, Identity, PlanGraphLayout, Point } from './types/graph' */
/** @import { GraphCamera } from './types/plans' */
/** @import { ViewSessionScopePolicy } from './types/runtime' */

const frames = ViewSessionStore.createTraceScope('graph-follow', /** @type {ViewSessionScopePolicy<Map<string, FollowFrame>>} */ ({
    positional: true, clone: value => new Map(value),
    reconcileDocument: (value, columnsOnly) => columnsOnly ? new Map(value) : new Map()
}));
function resetGraphFollow(restoreOpening = false) {
    const ids = activeTraceIds();
    if (!restoreOpening) return frames.remove(ids);
    // Reset must preserve the common opening scale even if a different
    // sibling finishes its layout first on the second mount.
    const recent = frames.get(ids);
    recent?.forEach((frame, key) => {
        if (frame.opening) recent.set(key, frame.opening);
        else if (frame.version) recent.delete(key);
    });
}

/**
 * @param {string} series
 * @returns {FollowFrame | undefined}
 */
function latestGraphFrame(series) {
    return frames.get(activeTraceIds())?.get(series);
}
/** @type {WeakMap<PlanGraphLayout, readonly Identity[]>} */
const samples = new WeakMap();

/**
 * @param {PlanGraphLayout} layout
 * @returns {readonly Identity[]}
 */
function identitySample(layout) {
    const cached = samples.get(layout);
    if (cached) return cached;
    /** @type {Identity[]} */
    const ids = [];
    const size = Math.min(48, layout.nodes.length);
    for (let i = 0; i < size; i++) {
        const { node } = layout.nodes[Math.floor(i * layout.nodes.length / size)];
        if (!node.generatedId) ids.push({ id: node.id, op: node.op });
    }
    samples.set(layout, ids);
    return ids;
}

/**
 * @param {string} series
 * @param {string} source
 * @param {number} version
 * @param {PlanGraphLayout} layout
 * @param {GraphCamera} at
 * @param {Iterable<number>} visible
 * @param {number} width
 * @param {number} height
 * @param {number} offsetY
 * @returns {FollowFrame | null}
 */
function publishGraphFrame(series, source, version, layout,
    at, visible, width, height, offsetY) {
    const sample = identitySample(layout);
    if (!sample.length) return null;
    /** @type {Point[]} */
    const points = [];
    for (const i of visible) {
        const { node, x, y } = layout.nodes[i];
        if (node.generatedId) continue;
        const dx = (x - at.x) * at.scale, dy = (y - at.y) * at.scale + offsetY;
        if (Math.abs(dx) <= width / 2 && Math.abs(dy) <= height / 2) {
            points.push({ id: node.id, op: node.op, x: dx, y: dy });
        }
    }
    if (!points.length) return null;
    points.sort((a, b) => a.x * a.x + a.y * a.y - b.x * b.x - b.y * b.y);
    const recent = frames.getOrCreate(activeTraceIds(), () => /** @type {Map<string, FollowFrame>} */ (new Map()));
    const previous = version ? recent.get(series) : undefined;
    const frame = { source, version, height, count: layout.nodes.length, scale: at.scale, sample, points: points.slice(0, 12),
        opening: previous?.version ? previous.opening : previous };
    recent.delete(series);
    if (recent.size >= 16) {
        const first = recent.keys().next();
        if (!first.done) recent.delete(first.value);
    }
    recent.set(series, frame);
    return frame;
}

/**
 * @param {FollowFrame} frame
 * @param {PlanGraphLayout} to
 * @param {number} width
 * @param {number} height
 * @param {number} offsetY
 * @returns {GraphCamera | null}
 */
function matchingGraphCamera(frame, to, width, height,
    offsetY) {
    const count = to.nodes.length;
    if (count > frame.count * 2 || frame.count > count * 2) return null;
    /** @param {Identity} point */
    function matchingNode(point) {
        const i = to.byId.get(point.id);
        const target = i === undefined ? undefined : to.nodes[i];
        return target && !target.node.generatedId && target.node.op === point.op ? target : undefined;
    }
    let matches = 0;
    for (const identity of frame.sample) if (matchingNode(identity)) matches++;
    if (matches * 2 < frame.sample.length || matches < Math.min(2, frame.count, count)) return null;
    /** @type {GraphCamera | null} */
    let fallback = null;
    for (const point of frame.points) {
        const target = matchingNode(point);
        if (!target) continue;
        const { scale } = frame;
        // Keep the distance from the top even with different info panels.
        // Prefer an unclipped match before clamping a shared card into view.
        const y = point.y + (frame.height - height) / 2;
        const dx = Math.max(-width / 2, Math.min(width / 2, point.x));
        const dy = Math.max(-height / 2, Math.min(height / 2, y));
        const at = { x: target.x - dx / scale, y: target.y - (dy - offsetY) / scale, scale };
        if (dx === point.x && dy === y) return at;
        fallback ??= at;
    }
    return fallback;
}

export { latestGraphFrame, matchingGraphCamera, publishGraphFrame, resetGraphFollow };
