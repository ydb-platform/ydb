import { appendSqlText } from './06_syntax.js';
import { TraceSearch } from './04_core_services.js';
import { TraceSearchMarkup } from './16_search_markup.js';
import { ruleDisplayName } from './12_trace_access.js';
import { ViewSessionStore } from './12_view_sessions.js';
import { activeSearchMatch } from './21_runtime_search.js';
import { reactivateActiveSearchMatchForRule } from './21_search_projection.js';

/** @import { RuleRef } from './types/model' */
/** @import { TextView } from './types/plans' */
/** @import { ViewSessionScopePolicy } from './types/runtime' */

/* Keep native text layout/selection/copy, with a bounded window of marks.
 * Text nodes before/after the window always contain the complete source.
 * Packed offsets cost eight bytes per match; no per-hit objects or DOM exist. */
const TEXT_HIGHLIGHT_LIMIT = 512;
/** @type {WeakMap<HTMLElement, TextView>} */
let views = new WeakMap();
const positions = ViewSessionStore.createRuleScope('text-position', /** @type {ViewSessionScopePolicy<{ top: number; left: number }>} */ ({
    clone: value => ({ ...value })
}));

function disposeAllTextViews() {
    // Trace teardown has captured the old positions. Its DOM may outlive its rule indices.
    views = new WeakMap();
}

/**
 * @param {Element | null} container
 * @returns {boolean}
 */
function captureTextViewPaneScroll(container) {
    if (!(container instanceof window.HTMLElement)) return false;
    const view = views.get(container);
    if (!view || view.pre.parentElement !== container || !view.pre.isConnected || container.closest('[inert]')) return false;
    if (container.getClientRects().length === 0 || container.clientWidth === 0 || container.clientHeight === 0) return false;
    positions.set(view.ref, { top: container.scrollTop, left: container.scrollLeft });
    return true;
}

/**
 * @param {TextView} view
 * @returns {number | null}
 */
function offsetAtViewport(view) {
    const box = view.container.getBoundingClientRect();
    if (box.width <= 0 || box.height <= 0 || view.container.closest('[inert]')) return null;
    const content = view.pre.getBoundingClientRect();
    const x = Math.max(0, Math.min(window.innerWidth - 1, box.left + Math.min(60, box.width / 2)));
    // Hit the first visible text line. Empty space below a short <pre> makes
    // caret hit testing choose its end, even when the user is looking at its start.
    const y = Math.max(0, Math.min(window.innerHeight - 1, content.bottom - 1,
        Math.max(box.top + 8, content.top + 8)));
    // Engines expose different caret hit-test APIs despite lib.dom declaring
    // both as universally available. Keep the capability checks explicit.
    /**
     * @type {{ caretPositionFromPoint?: Document['caretPositionFromPoint']; caretRangeFromPoint?: Document['caretRangeFromPoint'] }}
     */
    const capabilities = document;
    const caret = capabilities.caretPositionFromPoint?.(x, y);
    const fallback = caret ? null : capabilities.caretRangeFromPoint?.(x, y);
    const node = caret?.offsetNode ?? fallback?.startContainer;
    const offset = caret?.offset ?? fallback?.startOffset;
    if (node === undefined || offset === undefined || !view.pre.contains(node)) return null;
    const range = document.createRange();
    range.selectNodeContents(view.pre);
    range.setEnd(node, offset);
    return range.toString().length;
}

/**
 * @param {Uint32Array} offsets
 * @param {number} sourceOffset
 * @returns {number}
 */
function occurrenceAtOffset(offsets, sourceOffset) {
    let lo = 0, hi = offsets.length / 2;
    while (lo < hi) {
        const mid = (lo + hi) >>> 1;
        if (offsets[mid * 2 + 1] <= sourceOffset) lo = mid + 1;
        else hi = mid;
    }
    return Math.min(lo, Math.max(0, offsets.length / 2 - 1));
}

/**
 * @param {TextView} view
 * @param {number} occurrence
 */
function projectTextHighlights(view, occurrence) {
    const count = view.offsets.length / 2;
    const first = Math.max(0, Math.min(count - TEXT_HIGHLIGHT_LIMIT, occurrence - TEXT_HIGHLIGHT_LIMIT / 2));
    const end = Math.min(count, first + TEXT_HIGHLIGHT_LIMIT);
    if (view.first === first && view.end === end) return;
    const fragment = document.createDocumentFragment();
    const target = TraceSearchMarkup.contextTargetId(view.field, { type: 'rule', ...view.ref });
    let position = 0;
    for (let index = first; index < end; index++) {
        const start = view.offsets[index * 2], finish = view.offsets[index * 2 + 1];
        fragment.append(document.createTextNode(view.text.slice(position, start)));
        const mark = document.createElement('mark');
        mark.dataset.searchField = view.field;
        mark.dataset.searchMatchId = TraceSearchMarkup.renderedMatchId(target, index);
        mark.textContent = view.text.slice(start, finish);
        fragment.append(mark);
        position = finish;
    }
    if (view.language === 'sql' && !view.query) appendSqlText(fragment, view.text);
    else fragment.append(document.createTextNode(view.text.slice(position)));
    const { scrollTop, scrollLeft } = view.container;
    view.pre.replaceChildren(fragment);
    view.first = first;
    view.end = end;
    view.container.scrollTop = scrollTop;
    view.container.scrollLeft = scrollLeft;
    reactivateActiveSearchMatchForRule(view.ref.si, view.ref.gi, view.ref.ri);
}

/** @param {HTMLElement} container */
function refreshTextHighlights(container) {
    const view = views.get(container);
    if (view === undefined || !view.pre.isConnected || view.pre.parentElement !== container ||
            view.offsets.length / 2 <= TEXT_HIGHLIGHT_LIMIT) return;
    // Replacing text nodes would discard a user's native text selection.
    const selection = window.getSelection();
    if (selection && !selection.isCollapsed && selection.containsNode(view.pre, true)) return;
    const offset = offsetAtViewport(view);
    if (offset === null) return;
    const occurrence = occurrenceAtOffset(view.offsets, offset);
    // Leave slack so ordinary scrolling does not replace the text every event.
    const slack = TEXT_HIGHLIGHT_LIMIT / 4;
    if (occurrence >= view.first + slack && occurrence < view.end - slack ||
            view.first === 0 && occurrence < slack ||
            view.end === view.offsets.length / 2 && occurrence >= view.end - slack) return;
    projectTextHighlights(view, occurrence);
}

/**
 * @param {HTMLElement} container
 * @param {string} text
 * @param {string} query
 * @param {RuleRef} ref
 * @param {'label' | 'text'} [field]
 * @param {'sql'} [language]
 */
function renderBoundedText(container, text, query, ref, field = 'label', language) {
    captureTextViewPaneScroll(container);
    container.classList.add('rule-text-wrap');
    container.tabIndex = 0;
    container.setAttribute('role', 'region');
    container.setAttribute('aria-label', ruleDisplayName(ref));
    const saved = positions.get(ref);
    const scrollTop = saved?.top ?? 0, scrollLeft = saved?.left ?? 0;
    const previous = views.get(container);
    const offsets = previous?.text === text && previous.query === query
        ? previous.offsets : TraceSearch.packedRanges(text, query);
    const offset = previous?.pre.isConnected ? offsetAtViewport(previous) : null;
    const pre = document.createElement('pre');
    pre.className = 'rule-text-content';
    /** @type {TextView} */
    const view = { container, pre, text, language, query, ref, field, offsets, first: -1, end: -1 };
    views.set(container, view);
    if (previous === undefined) container.addEventListener('scroll', () => {
        captureTextViewPaneScroll(container);
        refreshTextHighlights(container);
    }, { passive: true });
    container.replaceChildren(pre);
    const active = activeSearchMatch();
    const occurrence = active?.type === 'rule' && active.nodeId === undefined && active.field === field &&
        active.si === ref.si && active.gi === ref.gi && active.ri === ref.ri ? active.occurrence
        : offset === null ? 0 : occurrenceAtOffset(offsets, offset);
    projectTextHighlights(view, occurrence);
    container.scrollTop = scrollTop;
    container.scrollLeft = scrollLeft;
}

/**
 * @param {HTMLElement} container
 * @param {number} occurrence
 */
function revealTextSearchOccurrence(container, occurrence) {
    const view = views.get(container);
    if (view === undefined || view.pre.parentElement !== container || occurrence < 0 ||
            occurrence >= view.offsets.length / 2) return;
    projectTextHighlights(view, occurrence);
}

export { captureTextViewPaneScroll, disposeAllTextViews, renderBoundedText, revealTextSearchOccurrence };
