import { TraceSearchMarkup } from './16_search_markup.js';
import { activeSearchMatch, currentSearchQuery } from './21_runtime_search.js';

/** @import { TraceSearchMatch } from './types/search' */

/* Read-only search selection projection. No navigation, scheduling, or scrolling. */

/**
 * @param {TraceSearchMatch} match
 * @returns {HTMLElement | null}
 */
function searchMarkForMatch(match) {
    const targetId = TraceSearchMarkup.renderedTargetId(match);
    const occurrence = match.type === 'rule' && match.recordOccurrence !== undefined
        ? match.recordOccurrence : match.occurrence;
    const matchId = TraceSearchMarkup.renderedMatchId(targetId, occurrence);
    const marks = /** @type {NodeListOf<HTMLElement>} */ (document.querySelectorAll('mark[data-search-match-id]'));
    for (const mark of marks) {
        if (mark.getAttribute('data-search-match-id') !== matchId &&
                mark.getAttribute('data-search-alias-id') !== matchId) continue;
        if (mark.offsetParent !== null && !mark.closest('[inert], [data-tree-primary="false"]')) return mark;
    }
    const dense = TraceSearchMarkup.revealWindow(targetId, occurrence, currentSearchQuery());
    if (dense) return dense;
    return null;
}

/* A graph card clamps or ellipsizes its label, which can hide the active
 * mark. The active card shows a clipped, unclamped label instead, scrolled
 * within the same box so the mark is visible; the card keeps its size. */
/** @param {HTMLElement | null} mark */
function revealMarkInGraphCard(mark) {
    const card = /** @type {HTMLElement | null | undefined} */ (mark?.closest('.plan-graph-card')) ?? null;
    for (const active of document.querySelectorAll('.plan-graph-card.search-active-card')) {
        if (active !== card) active.classList.remove('search-active-card');
    }
    const label = /** @type {HTMLElement | null | undefined} */ (mark?.closest('.tree-label'));
    if (card === null || !mark || !label) return;
    card.classList.add('search-active-card');
    const top = mark.offsetTop - label.offsetTop, left = mark.offsetLeft - label.offsetLeft;
    // Whole lines only: the mark's line second, after the line before it.
    const line = parseFloat(window.getComputedStyle(label).lineHeight) || mark.offsetHeight;
    label.scrollTop = Math.max(0, (Math.floor(top / line) - 1) * line);
    label.scrollLeft = Math.max(0, left - (label.clientWidth - mark.offsetWidth) / 2);
}

/** @param {HTMLElement | null} mark */
function markSearchMatchActive(mark) {
    for (const active of document.querySelectorAll('.active-search-match')) {
        if (active !== mark) active.classList.remove('active-search-match');
    }
    mark?.classList.add('active-search-match');
    revealMarkInGraphCard(mark);
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {boolean}
 */
function reactivateActiveSearchMatchForRule(si, gi, ri) {
    const match = activeSearchMatch();
    if (match === null || match.type !== 'rule' ||
            match.si !== si || match.gi !== gi || match.ri !== ri) return false;
    const mark = searchMarkForMatch(match);
    if (mark === null) return false;
    markSearchMatchActive(mark);
    return true;
}

export { markSearchMatchActive, reactivateActiveSearchMatchForRule, searchMarkForMatch };
