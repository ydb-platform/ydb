/**
 * @param {HTMLElement} button
 * @returns {HTMLElement | null}
 */
function graphFrameForControl(button) {
    return /** @type {HTMLElement | null} */ (button.closest('.info-graph-frame')) ??
        /** @type {HTMLElement | null | undefined} */ (button.closest('.info-switcher')?.querySelector(
            ':scope > .info-switcher-body > .info-section > .info-graph-frame'
        )) ?? /** @type {HTMLElement | null | undefined} */ (button.closest('.info-tabs-head')?.nextElementSibling?.querySelector(
            ':scope > .info-section > .info-graph-frame'
        )) ?? null;
}

/**
 * @param {HTMLElement} button
 * @param {HTMLElement} frame
 * @param {boolean} actual
 */
function setGraphSize(button, frame, actual) {
    if (frame.classList.contains('actual') === actual) return;
    frame.classList.toggle('actual', actual);
    button.textContent = actual ? 'Fit' : '1:1';
    button.title = actual ? 'Fit graph to panel' : 'Show at actual size';
    button.setAttribute('aria-label', actual ? button.title : 'Show graph at actual size');
}

// A single drawing has a fixed viewport below its tabs. Its SVG is also
// the scroll content at 1:1, so a zoom can follow the point under the cursor
// without transforming the surrounding panel or any plan above it.
/** @type {WeakSet<HTMLElement>} */
const bound = new WeakSet();

/**
 * @param {HTMLElement} frame
 * @param {HTMLElement} button
 * @param {SVGSVGElement} svg
 * @param {number | null} scale
 * @param {{ x: number; y: number }} [point]
 */
function resizeGraph(
    frame, button, svg,
    scale, point
) {
    const host = svg.parentElement;
    if (!host) return;
    const before = svg.getBoundingClientRect();
    const bounds = host.getBoundingClientRect();
    const pin = svg.querySelector('.info-target-selected')?.getBoundingClientRect() ?? before;
    const x = point?.x ?? (pin.left + pin.right) / 2;
    const y = point?.y ?? (pin.top + pin.bottom) / 2;
    const { width, height } = svg.viewBox.baseVal;
    setGraphSize(button, frame, scale !== null);
    svg.style.width = scale === null ? '' : width * scale + 'px';
    svg.style.height = scale === null ? '' : height * scale + 'px';
    // A tall drawing may still be narrower than the panel after zooming.
    // Give each edge room to reach the center so scroll clamping cannot
    // move the point under the cursor or prevent a drag on the shorter axis.
    svg.style.margin = scale !== null && point ? bounds.height / 2 + 'px ' + bounds.width / 2 + 'px' : '';
    if (scale === null) {
        host.scrollTo(0, 0);
        return;
    }
    button.hidden = false;
    const after = svg.getBoundingClientRect();
    if (!(before.width && before.height)) return;
    host.scrollLeft += after.left + (x - before.left) / before.width * after.width - (point?.x ?? bounds.left + bounds.width / 2);
    host.scrollTop += after.top + (y - before.top) / before.height * after.height - (point?.y ?? bounds.top + bounds.height / 2);
}

/** @param {HTMLElement} button */
function toggleGraphSize(button) {
    const frame = graphFrameForControl(button);
    const svg = /** @type {SVGSVGElement | null | undefined} */ (frame?.querySelector('svg'));
    if (frame && svg) resizeGraph(frame, button, svg, frame.classList.contains('actual') ? null : 1);
}

/**
 * @param {HTMLElement} host
 * @param {HTMLButtonElement} button
 * @param {HTMLElement} frame
 * @param {SVGSVGElement} svg
 */
function bindGraphNavigation(host, button, frame, svg) {
    if (bound.has(host)) return;
    bound.add(host);
    host.addEventListener('wheel', event => {
        if ((!event.ctrlKey && !event.metaKey) || !event.deltaY || event.defaultPrevented) return;
        const { width, height } = svg.viewBox.baseVal;
        const current = svg.getBoundingClientRect().width / width;
        if (!(current > 0) || !host.clientHeight) return;
        const fit = Math.min(1, host.clientWidth / width, host.clientHeight / height);
        const delta = event.deltaY * (event.deltaMode === 1 ? 16 : event.deltaMode === 2 ? host.clientHeight : 1);
        const scale = Math.min(4, current * Math.exp(-Math.max(-1, Math.min(1, delta * 0.003))));
        event.preventDefault();
        event.stopPropagation();
        resizeGraph(frame, button, svg, scale <= fit + 0.0001 ? null : scale, { x: event.clientX, y: event.clientY });
    }, { passive: false });

    // A compound join can cover the entire viewport. Start on its ink
    // too, retaining the original click target until a real drag occurs.
    /** @type {{ pointer: number; x: number; y: number; left: number; top: number } | null} */
    let drag = null;
    let moved = false;
    host.addEventListener('pointerdown', event => {
        moved = false;
        if (event.pointerType !== 'mouse' || event.button || !frame.classList.contains('actual')) return;
        event.preventDefault();
        const target = (/** @type {Element} */ (event.target)).closest('[role="button"]') ?? host;
        target.setPointerCapture(event.pointerId);
        drag = {
            pointer: event.pointerId, x: event.clientX, y: event.clientY,
            left: host.scrollLeft, top: host.scrollTop
        };
    });
    host.addEventListener('pointermove', event => {
        if (drag?.pointer !== event.pointerId) return;
        const dx = drag.x - event.clientX, dy = drag.y - event.clientY;
        if (!moved && Math.abs(dx) + Math.abs(dy) < 4) return;
        moved = true;
        host.classList.add('panning');
        host.scrollTo(drag.left + dx, drag.top + dy);
    });
    host.addEventListener('lostpointercapture', event => {
        if (event.pointerId !== drag?.pointer) return;
        host.classList.remove('panning');
        drag = null;
    });
    host.addEventListener('click', event => {
        if (moved && event.detail) event.stopPropagation();
        moved = false;
    }, true);
}

/** @param {ParentNode} root */
function syncGraphControls(root) {
    for (const button of /** @type {NodeListOf<HTMLButtonElement>} */ (root.querySelectorAll('.info-graph-scale'))) {
        const frame = graphFrameForControl(button);
        const svg = /** @type {SVGSVGElement | null | undefined} */ (frame?.querySelector('svg'));
        const host = svg?.parentElement;
        if (!frame || !svg || !host || !host.clientWidth) continue;
        if (button.closest('.info-tabs-head') || button.closest('.info-tab-panel > .info-section:only-child > .info-switcher:only-child')) {
            bindGraphNavigation(host, button, frame, svg);
        }
        if (!frame.classList.contains('actual')) {
            const size = svg.viewBox.baseVal;
            const bounds = svg.getBoundingClientRect();
            button.hidden = bounds.width + 1 >= size.width && bounds.height + 1 >= size.height;
        }
    }
}

export { syncGraphControls, toggleGraphSize };
