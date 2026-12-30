import { createFrameSlot } from './12_runtime_jobs.js';
import { requiredShellElement } from './16_html_shell.js';
import {
    bumpDiffArrowsDomGeneration,
    currentDiffArrowsDomGeneration,
    diffArrowsDomGenerationCurrent,
    diffRuntime,
    typedDiffArrowRuntime
} from './22_diff_runtime.js';

/** @import { DiffLinkKind, DiffLinkPair, DiffMoveEndpointGeometry, DiffMovePoint, DiffMoveRect } from './types/diff' */
/** @import { DiffMoveViewport } from './types/diff' */
/** @import { RuntimeDisposer } from './types/runtime' */

/* Diff move/change connector overlay, geometry, scheduling, and cleanup. */

const diffMoveArrowFrame = createFrameSlot('diff-move-arrows');
// Large rewrites can pair hundreds of leaves. Keep the active change
// readable and let the user inspect any other pair individually.
const MAX_VISIBLE_CONNECTORS = 8;

/** @returns {SVGSVGElement | null} */
function currentDiffMoveArrowOverlay() {
    const arrows = typedDiffArrowRuntime();
    let overlay = arrows.diffMoveArrowOverlay;
    if (overlay && overlay.isConnected === false) {
        arrows.diffMoveArrowOverlay = null;
        overlay = null;
    }
    if (overlay === null) {
        overlay = /** @type {SVGSVGElement | null} */ (document.querySelector('.diff-move-arrows'));
        if (overlay) arrows.diffMoveArrowOverlay = overlay;
    }
    return overlay;
}

/**
 * @param {HTMLElement} traceEl
 * @returns {{ left: number; top: number }}
 */
function traceScrollPositionForDiffArrows(traceEl) {
    return { left: traceEl.scrollLeft, top: traceEl.scrollTop };
}

/** @returns {HTMLElement} */
function traceElementForDiffArrows() {
    return /** @type {HTMLElement} */ (requiredShellElement('trace-root'));
}

/** @param {HTMLElement} traceEl */
function captureDiffMoveArrowScrollAnchor(traceEl) {
    const arrows = typedDiffArrowRuntime();
    const pos = traceScrollPositionForDiffArrows(traceEl);
    arrows.diffMoveArrowTraceScrollLeft = pos.left;
    arrows.diffMoveArrowTraceScrollTop = pos.top;
}

/**
 * @param {HTMLElement} traceEl
 * @param {SVGSVGElement} overlay
 */
function resetDiffMoveArrowScrollTransformForCommit(traceEl, overlay) {
    const arrows = typedDiffArrowRuntime();
    captureDiffMoveArrowScrollAnchor(traceEl);
    arrows.diffMoveArrowTranslateX = 0;
    arrows.diffMoveArrowTranslateY = 0;
    overlay.style.transform = '';
}

/**
 * @param {number} value
 * @returns {number}
 */
function snapToDevicePixel(value) {
    const ratio = window.devicePixelRatio || 1;
    return Math.round(value * ratio) / ratio;
}

/**
 * @param {HTMLElement} traceEl
 * @returns {boolean}
 */
function syncDiffMoveArrowsForTraceScroll(traceEl) {
    const arrows = typedDiffArrowRuntime();
    const overlay = arrows.diffMoveArrowOverlay;
    if (overlay === null || overlay.style.display === 'none') return false;
    const diff = diffRuntime();
    if (diff.diffA === null || diff.diffB === null) return false;

    const pos = traceScrollPositionForDiffArrows(traceEl);
    if (arrows.diffMoveArrowTraceScrollLeft === null ||
            arrows.diffMoveArrowTraceScrollTop === null) {
        arrows.diffMoveArrowTraceScrollLeft = pos.left;
        arrows.diffMoveArrowTraceScrollTop = pos.top;
        return true;
    }

    const dx = arrows.diffMoveArrowTraceScrollLeft - pos.left;
    const dy = arrows.diffMoveArrowTraceScrollTop - pos.top;
    arrows.diffMoveArrowTraceScrollLeft = pos.left;
    arrows.diffMoveArrowTraceScrollTop = pos.top;
    if (Math.abs(dx) < 0.01 && Math.abs(dy) < 0.01) return false;

    arrows.diffMoveArrowTranslateX += dx;
    arrows.diffMoveArrowTranslateY += dy;
    // Scrolled content snaps to device pixels; an unsnapped overlay offset
    // would shimmer against it while scrolling.
    const transform = 'translate3d(' + snapToDevicePixel(arrows.diffMoveArrowTranslateX) + 'px, ' +
        snapToDevicePixel(arrows.diffMoveArrowTranslateY) + 'px, 0)';
    if (overlay.style.transform !== transform) overlay.style.transform = transform;
    return true;
}

/** @returns {RuntimeDisposer} */
function bindDiffMoveArrowEvents() {
    const inspectionEvents = ['mouseover', 'mouseout', 'focusin', 'focusout'];
    /** @param {Event} event */
    function inspectLink(event) {
        if (event.target instanceof window.Element && event.target.closest('[data-diff-link-id] .tree-node-row')) {
            scheduleDiffMoveArrows();
        }
    }
    for (const type of inspectionEvents) document.addEventListener(type, inspectLink);
    const visualViewport = window.visualViewport;
    document.addEventListener('scroll', scheduleDiffMoveArrows, true);
    window.addEventListener('resize', scheduleDiffMoveArrows);
    if (visualViewport !== null) {
        visualViewport.addEventListener('scroll', scheduleDiffMoveArrows);
        visualViewport.addEventListener('resize', scheduleDiffMoveArrows);
    }

    return function disposeDiffMoveArrowEvents() {
        for (const type of inspectionEvents) document.removeEventListener(type, inspectLink);
        document.removeEventListener('scroll', scheduleDiffMoveArrows, true);
        window.removeEventListener('resize', scheduleDiffMoveArrows);
        if (visualViewport !== null) {
            visualViewport.removeEventListener('scroll', scheduleDiffMoveArrows);
            visualViewport.removeEventListener('resize', scheduleDiffMoveArrows);
        }

        diffMoveArrowFrame.cancel();
        const arrows = typedDiffArrowRuntime();
        arrows.diffMoveArrowTraceScrollLeft = null;
        arrows.diffMoveArrowTraceScrollTop = null;
        arrows.diffMoveArrowTranslateX = 0;
        arrows.diffMoveArrowTranslateY = 0;
        if (arrows.diffMoveArrowOverlay !== null) {
            arrows.diffMoveArrowOverlay.style.transform = '';
        }
    };
}

function cancelDiffMoveArrowUpdate() {
    diffMoveArrowFrame.cancel();
    const arrows = typedDiffArrowRuntime();
    arrows.diffMoveArrowTraceScrollLeft = null;
    arrows.diffMoveArrowTraceScrollTop = null;
    arrows.diffMoveArrowTranslateX = 0;
    arrows.diffMoveArrowTranslateY = 0;
}

function scheduleDiffMoveArrows() {
    const diff = diffRuntime();
    const arrows = typedDiffArrowRuntime();
    const hasRenderedDiff = diff.savedDiffState !== null &&
        diff.diffA !== null && diff.diffB !== null;
    if (!hasRenderedDiff && arrows.diffMoveArrowOverlay === null) return;
    if (diffMoveArrowFrame.pending()) return;

    const diffArrowsDomGeneration = currentDiffArrowsDomGeneration();
    diffMoveArrowFrame.schedule(function runScheduledDiffMoveArrows() {
        updateDiffMoveArrows(diffArrowsDomGeneration);
    });
}

/** @returns {boolean} */
function clearDiffMoveArrows() {
    const overlay = currentDiffMoveArrowOverlay();
    if (!overlay) {
        captureDiffMoveArrowScrollAnchor(traceElementForDiffArrows());
        return true;
    }
    return clearDiffMoveArrowsForCommit(overlay);
}

/**
 * @param {SVGSVGElement | null} [overlay]
 * @returns {boolean}
 */
function clearDiffMoveArrowsForCommit(
    overlay = currentDiffMoveArrowOverlay()
) {
    if (!overlay) {
        captureDiffMoveArrowScrollAnchor(traceElementForDiffArrows());
        return false;
    }
    resetDiffMoveArrowScrollTransformForCommit(traceElementForDiffArrows(), overlay);
    overlay.innerHTML = '';
    overlay.style.display = 'none';
    bumpDiffArrowsDomGeneration();
    return true;
}

/**
 * @param {number} width
 * @param {number} height
 * @returns {SVGSVGElement}
 */
function ensureDiffMoveArrowOverlayForCommit(width, height) {
    const arrows = typedDiffArrowRuntime();
    let overlay = arrows.diffMoveArrowOverlay;
    if (overlay && overlay.isConnected === false) {
        arrows.diffMoveArrowOverlay = null;
        overlay = null;
    }

    if (!overlay) {
        overlay = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
        overlay.setAttribute('class', 'diff-move-arrows');
        overlay.setAttribute('aria-hidden', 'true');
        document.body.appendChild(overlay);
        arrows.diffMoveArrowOverlay = overlay;
    }

    overlay.setAttribute('width', String(width));
    overlay.setAttribute('height', String(height));
    overlay.setAttribute('viewBox', '0 0 ' + width + ' ' + height);
    overlay.style.width = width + 'px';
    overlay.style.height = height + 'px';
    overlay.style.display = 'block';
    resetDiffMoveArrowScrollTransformForCommit(traceElementForDiffArrows(), overlay);
    overlay.innerHTML = '';
    return overlay;
}

/** @returns {DiffMoveViewport | null} */
function diffMoveViewportSize() {
    const visualViewport = window.visualViewport;
    let width = visualViewport
        ? visualViewport.width
        : (window.innerWidth || document.documentElement.clientWidth);
    let height = visualViewport
        ? visualViewport.height
        : (window.innerHeight || document.documentElement.clientHeight);
    const offsetLeft = visualViewport?.offsetLeft ?? 0;
    const offsetTop = visualViewport?.offsetTop ?? 0;

    width = Math.round(width);
    height = Math.round(height);
    if (width <= 0 || height <= 0) return null;
    return {
        width: width,
        height: height,
        offsetLeft: offsetLeft,
        offsetTop: offsetTop
    };
}

/**
 * @param {SVGSVGElement} svg
 * @param {DiffMoveViewport} fallback
 * @returns {DiffMoveViewport}
 */
function diffMoveViewportFromOverlay(svg, fallback) {
    const viewport = {
        width: fallback.width,
        height: fallback.height,
        offsetLeft: fallback.offsetLeft,
        offsetTop: fallback.offsetTop
    };

    const rect = svg.getBoundingClientRect();
    if (finiteRect(rect)) {
        viewport.offsetLeft = rect.left;
        viewport.offsetTop = rect.top;
    }
    return viewport;
}

/**
 * @param {Pick<DOMRectReadOnly, 'left' | 'right' | 'top' | 'bottom'>} rect
 * @param {DiffMoveViewport} viewport
 * @returns {DiffMoveRect}
 */
function diffMoveRectForViewport(rect, viewport) {
    return {
        left: rect.left - viewport.offsetLeft,
        right: rect.right - viewport.offsetLeft,
        top: rect.top - viewport.offsetTop,
        bottom: rect.bottom - viewport.offsetTop
    };
}

/**
 * @param {DiffMoveRect} rect
 * @returns {boolean}
 */
function finiteRect(rect) {
    return Number.isFinite(rect.left) &&
           Number.isFinite(rect.right) &&
           Number.isFinite(rect.top) &&
           Number.isFinite(rect.bottom) &&
           rect.right > rect.left &&
           rect.bottom > rect.top &&
           Math.abs(rect.left) < 100000 &&
           Math.abs(rect.right) < 100000 &&
           Math.abs(rect.top) < 100000 &&
           Math.abs(rect.bottom) < 100000;
}

/**
 * @param {Element} node
 * @param {DiffMoveEndpointGeometry} geometry
 * @param {DiffMoveViewport} viewport
 * @returns {DiffMoveEndpointGeometry | null}
 */
function clipMoveEndpointGeometryAgainstInfoPanel(node, geometry, viewport) {
    const content = node.closest('.rule-content');
    if (content === null) return geometry;

    const panels = content.querySelectorAll('.rule-info-panel.visible');
    for (const panel of panels) {
        const panelRect = diffMoveRectForViewport(panel.getBoundingClientRect(), viewport);
        if (!finiteRect(panelRect)) continue;
        if (panelRect.right <= geometry.visibleLeft ||
                panelRect.left >= geometry.visibleRight ||
                panelRect.bottom <= geometry.visibleTop ||
                panelRect.top >= geometry.visibleBottom) {
            continue;
        }

        geometry.visibleBottom = Math.min(geometry.visibleBottom, panelRect.top);
        if (geometry.visibleBottom <= geometry.visibleTop + 1) return null;
    }

    return geometry;
}

/**
 * @param {Element} node
 * @param {DiffMoveViewport} viewport
 * @returns {DiffMoveEndpointGeometry | null}
 */
function visibleMoveEndpointGeometry(node, viewport) {
    const main = node.firstElementChild?.querySelector('.tree-node-main');
    if (main === null || main === undefined) return null;

    const wrap = node.closest('.rule-tree-wrap');
    if (wrap === null) return null;

    const mainRect = diffMoveRectForViewport(main.getBoundingClientRect(), viewport);
    const wrapRect = diffMoveRectForViewport(wrap.getBoundingClientRect(), viewport);
    if (!finiteRect(mainRect) || !finiteRect(wrapRect)) return null;

    const header = wrap.querySelector('.tree-pinned-header.visible');
    const headerBottom = header ? header.getBoundingClientRect().bottom - viewport.offsetTop : wrapRect.top;
    const visibleRight = Math.min(mainRect.right, wrapRect.right, viewport.width);
    const visibleTop = Math.max(mainRect.top, wrapRect.top, headerBottom, 0);
    const visibleBottom = Math.min(mainRect.bottom, wrapRect.bottom, viewport.height);
    // A clipped sliver of the neighbouring pane isn't a readable endpoint.
    const visibleWidth = visibleRight - Math.max(mainRect.left, wrapRect.left, 0);
    if (visibleWidth < Math.min(32, mainRect.right - mainRect.left) || visibleBottom <= visibleTop + 1) return null;
    // Stop before a pinned value rather than drawing through it.
    const pinned = node.querySelector('.pinned-val-cell');
    const start = pinned ? pinned.getBoundingClientRect().left - viewport.offsetLeft : mainRect.left;
    const visibleLeft = Math.max(start, wrapRect.left, 0);

    return clipMoveEndpointGeometryAgainstInfoPanel(node, {
        visibleLeft: visibleLeft,
        visibleRight: visibleRight,
        visibleTop: visibleTop,
        visibleBottom: visibleBottom
    }, viewport);
}

/**
 * @param {DiffMoveEndpointGeometry} geometry
 * @param {boolean} onLeft
 * @returns {DiffMovePoint}
 */
function innerEndpoint(geometry, onLeft) {
    return {
        x: onLeft ? geometry.visibleRight - 0.5 : geometry.visibleLeft + 0.5,
        y: (geometry.visibleTop + geometry.visibleBottom) / 2
    };
}

/**
 * @param {DiffMovePoint} from
 * @param {DiffMovePoint} to
 * @returns {string}
 */
function diffConnectorPathData(from, to) {
    const dx = to.x - from.x;
    const direction = dx >= 0 ? 1 : -1;
    const distance = Math.abs(dx);
    const curve = Math.min(180, distance * 0.42);
    const c1x = from.x + direction * curve;
    const c2x = to.x - direction * curve;

    if (distance < 16) {
        return 'M ' + from.x.toFixed(1) + ' ' + from.y.toFixed(1) +
            ' L ' + to.x.toFixed(1) + ' ' + to.y.toFixed(1);
    }

    return 'M ' + from.x.toFixed(1) + ' ' + from.y.toFixed(1) +
        ' C ' + c1x.toFixed(1) + ' ' + from.y.toFixed(1) +
        ', ' + c2x.toFixed(1) + ' ' + to.y.toFixed(1) +
        ', ' + to.x.toFixed(1) + ' ' + to.y.toFixed(1);
}

/**
 * @param {DiffMovePoint} from
 * @param {DiffMovePoint} to
 * @returns {{ base: DiffMovePoint; points: DiffMovePoint[] }}
 */
function diffConnectorHead(from, to) {
    const distance = Math.abs(to.x - from.x) || 1;
    const direction = to.x >= from.x ? 1 : -1;
    const headLength = Math.min(7, Math.max(4, distance * 0.35), distance * 0.65);
    const headWidth = Math.min(6, Math.max(4, headLength * 0.8));
    const base = {
        x: to.x - direction * headLength,
        y: to.y
    };

    return {
        base: base,
        points: [
            to,
            { x: base.x, y: base.y - headWidth / 2 },
            { x: base.x, y: base.y + headWidth / 2 }
        ]
    };
}

/**
 * @param {readonly DiffMovePoint[]} points
 * @returns {string}
 */
function diffConnectorPointsAttr(points) {
    return points.map(function(point) {
        return point.x.toFixed(1) + ',' + point.y.toFixed(1);
    }).join(' ');
}

/**
 * @param {SVGSVGElement} svg
 * @param {DiffMovePoint} from
 * @param {DiffMovePoint} to
 * @param {DiffLinkKind} kind
 */
function appendDiffConnectorForCommit(svg, from, to, kind) {
    const head = diffConnectorHead(from, to);
    const pathData = diffConnectorPathData(from, head.base);

    const path = document.createElementNS('http://www.w3.org/2000/svg', 'path');
    path.setAttribute('class', 'diff-link-path diff-link-' + kind);
    path.setAttribute('d', pathData);
    svg.appendChild(path);

    const polygon = document.createElementNS('http://www.w3.org/2000/svg', 'polygon');
    polygon.setAttribute('class', 'diff-link-head diff-link-' + kind);
    polygon.setAttribute('points', diffConnectorPointsAttr(head.points));
    svg.appendChild(polygon);
}

/** @returns {ParentNode | null} */
function diffMoveArrowRoot() {
    const fullscreenCell = document.querySelector('.rule-cell.fullscreen-rule');
    if (!fullscreenCell) return document;
    const pair = fullscreenCell.querySelector('.fullscreen-diff-pair');
    // Horizontal connectors would run through both trees and the title
    // bar in the stacked phone layout. Both sides retain their change marks.
    return pair && window.getComputedStyle(pair).flexDirection !== 'column' ? pair : null;
}

// Connect the current change by default. Inspecting a label isolates that
// correspondence, even when it belongs to a different change.
/** @returns {DiffLinkPair[]} */
function visibleDiffLinks() {
    const root = diffMoveArrowRoot();
    if (!root) return [];
    const inspected = /** @type {HTMLElement | null | undefined} */ (root.querySelector('[data-diff-link-id] :is(.tree-label:hover, .tree-node-row:focus-visible, .tree-label:focus-visible)')
        ?.closest('[data-diff-link-id]'));
    const nodes = /** @type {NodeListOf<HTMLElement>} */ (root.querySelectorAll('[data-diff-link-id]'));
    /** @type {Map<string, HTMLElement>} */
    const first = new Map();
    /** @type {DiffLinkPair[]} */
    const pairs = [];
    for (const node of nodes) {
        const { diffLinkId: id, diffLinkScope: scope, diffLinkKind: kind, diffLinkSide: side } = node.dataset;
        if (!id || !scope || (kind !== 'move' && kind !== 'change')) continue;
        const key = scope + ':' + id;
        const other = first.get(key);
        if (!other) {
            first.set(key, node);
            continue;
        }
        if (other.dataset.diffLinkSide === side) continue;
        const pair = side === 'from' ? { from: node, to: other } : { from: other, to: node };
        if (node === inspected || other === inspected) return [{ kind, ...pair }];
        if (node.firstElementChild?.matches('[data-ink~="change"]') &&
                other.firstElementChild?.matches('[data-ink~="change"]')) pairs.push({ kind, ...pair });
    }
    return pairs;
}

/**
 * @param {number} [diffArrowsDomGeneration]
 * @returns {boolean}
 */
function updateDiffMoveArrows(diffArrowsDomGeneration) {
    if (diffArrowsDomGeneration !== undefined &&
            !diffArrowsDomGenerationCurrent(diffArrowsDomGeneration)) {
        return false;
    }
    const diff = diffRuntime();
    if (diff.savedDiffState === null ||
            diff.diffA === null || diff.diffB === null) {
        return clearDiffMoveArrows();
    }

    const pairs = visibleDiffLinks();
    if (!pairs.length) return clearDiffMoveArrowsForCommit();
    let viewport = diffMoveViewportSize();
    if (!viewport) return clearDiffMoveArrowsForCommit();
    const svg = ensureDiffMoveArrowOverlayForCommit(viewport.width, viewport.height);
    viewport = diffMoveViewportFromOverlay(svg, viewport);
    let count = 0;
    for (const pair of pairs) {
        const from = visibleMoveEndpointGeometry(pair.from, viewport);
        const to = visibleMoveEndpointGeometry(pair.to, viewport);
        if (!from || !to) continue;
        // Inline A and B may have been picked in reverse timeline order.
        const forward = from.visibleRight < to.visibleLeft;
        if (!forward && to.visibleRight >= from.visibleLeft) continue;
        appendDiffConnectorForCommit(svg, innerEndpoint(from, forward), innerEndpoint(to, !forward), pair.kind);
        if (++count === MAX_VISIBLE_CONNECTORS) break;
    }
    if (!count) return clearDiffMoveArrowsForCommit(svg);
    bumpDiffArrowsDomGeneration();
    return true;
}

export {
    bindDiffMoveArrowEvents,
    cancelDiffMoveArrowUpdate,
    clearDiffMoveArrows,
    scheduleDiffMoveArrows,
    syncDiffMoveArrowsForTraceScroll
};
