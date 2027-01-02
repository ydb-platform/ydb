import { TraceSearch, htmlEscape } from './04_core_services.js';

/** @import { SearchTargetContext, SearchTargetIdentity, SearchTextDecoration } from './types/layout' */
/** @import { TraceSearchMarkupApi } from './types/layout' */
/** @import { RuleRef } from './types/model' */

/* Search-result markup shared by tree and search projections. */

/**
 * @param {RuleRef} ref
 * @returns {string}
 */
function symbolSourceAttrs(ref, idScope = '') {
    return ' data-symbol-source data-si="' + ref.si + '" data-gi="' + ref.gi + '" data-ri="' + ref.ri +
        '" data-info-id-scope="' + htmlEscape(idScope) + '"';
}

const TraceSearchMarkup = (/** @returns {TraceSearchMarkupApi} */ function() {
    /**
     * @param {string} targetId
     * @param {number} occurrence
     * @returns {string}
     */
    function renderedMatchId(targetId, occurrence) {
        return targetId + '|occurrence=' + occurrence;
    }

    /**
     * @param {string} targetId
     * @param {number} occurrence
     * @param {string} [aliasTargetId]
     * @returns {string}
     */
    function markAttrs(targetId, occurrence, aliasTargetId) {
        return ' data-search-match-id="' +
            htmlEscape(renderedMatchId(targetId, occurrence)) + '"' +
            (aliasTargetId === undefined || aliasTargetId === targetId ? '' :
                ' data-search-alias-id="' + htmlEscape(renderedMatchId(aliasTargetId, occurrence)) + '"');
    }

    /**
     * @param {string} text
     * @param {string} query
     * @param {string} field
     * @param {string} targetId
     * @param {SearchTextDecoration | null} [decoration]
     * @param {string} [aliasTargetId]
     * @param {readonly SearchTextDecoration[]} [syntax]
     * @returns {string}
     */
    function highlight(
        text,
        query,
        field,
        targetId,
        decoration = null,
        aliasTargetId,
        focus = 0,
        syntax
    ) {
        // Compose annotations over source-text ranges, never over generated HTML.
        // A match crossing a diff boundary remains one navigable mark.
        // Consume sorted, disjoint syntax spans once. Splitting a token at
        // a search or diff boundary must not split the navigable search hit.
        let token = 0;

        /**
         * @param {number} start
         * @param {number} end
         * @returns {string}
         */
        function colored(start, end) {
            if (start >= end) return '';
            if (!syntax?.length) return htmlEscape(text.slice(start, end));
            let html = '';
            while (token < syntax.length && syntax[token].start < end) {
                const span = syntax[token];
                const left = Math.max(start, span.start);
                const right = Math.min(end, span.end);
                html += htmlEscape(text.slice(start, left)) +
                    '<span class="' + htmlEscape(span.className) + '"' +
                    (span.title ? ' title="' + htmlEscape(span.title) + '"' : '') +
                    (span.symbol ? ' data-symbol-id="' + htmlEscape(span.symbol) + '"' : '') +
                    (span.definition ? ' data-trace-action="activate-info-target" data-definition="' + htmlEscape(span.definition) + '"' : '') +
                    '>' +
                    htmlEscape(text.slice(left, right)) + '</span>';
                start = right;
                if (right < span.end) break;
                token++;
            }
            return html + htmlEscape(text.slice(start, end));
        }

        /**
         * @param {number} start
         * @param {number} end
         * @returns {string}
         */
        function segment(start, end) {
            if (start >= end) return '';
            if (decoration === null || decoration.end <= start || decoration.start >= end) {
                return colored(start, end);
            }
            const left = Math.max(start, decoration.start);
            const right = Math.min(end, decoration.end);
            return colored(start, left) +
                '<span class="' + htmlEscape(decoration.className) + '">' +
                colored(left, right) + '</span>' + colored(right, end);
        }

        if (!query) return segment(0, text.length);

        const fieldAttrs = ' data-search-field="' + htmlEscape(field) + '"';
        let result = '';
        let position = 0;
        const ranges = TraceSearch.packedRanges(text, query);
        const count = ranges.length / 2;
        const limit = 512;
        const first = Math.max(0, Math.min(count - limit, focus - limit / 2));
        for (let occurrence = first; occurrence < Math.min(first + limit, count); occurrence++) {
            const start = ranges[2 * occurrence], end = ranges[2 * occurrence + 1];
            result += segment(position, start);
            result += '<mark' + fieldAttrs + markAttrs(targetId, occurrence, aliasTargetId) + '>' +
                segment(start, end) + '</mark>';
            position = end;
        }
        result += segment(position, text.length);
        if (count <= limit) return result;
        const state = JSON.stringify({ targetId, aliasTargetId, field, decoration, syntax });
        return '<span data-search-window="' + htmlEscape(state) + '">' + result + '</span>';
    }

    // Only dense labels carry this metadata. Rebuild a bounded window when
    // navigation leaves it, preserving the original text and diff decoration.

    /**
     * @param {string} target
     * @param {number} occurrence
     * @param {string} query
     * @returns {HTMLElement | null}
     */
    function revealWindow(target, occurrence, query) {
        for (const span of /** @type {NodeListOf<HTMLElement>} */ (document.querySelectorAll('[data-search-window]'))) {
            if (span.offsetParent === null || span.closest('[inert], [data-tree-primary="false"]')) continue;
            const state = /** @type {{ targetId: string; aliasTargetId?: string; field: string; decoration: SearchTextDecoration | null; syntax?: SearchTextDecoration[] }} */ (JSON.parse(span.dataset.searchWindow ?? "{}"));
            if (state.targetId !== target && state.aliasTargetId !== target) continue;
            const template = document.createElement('template');
            template.innerHTML = highlight(span.textContent, query, state.field, state.targetId,
                state.decoration, state.aliasTargetId, occurrence, state.syntax);
            const replacement = template.content.firstElementChild;
            if (!replacement?.hasAttribute('data-search-window')) continue;
            const mark = Array.from(replacement.querySelectorAll('mark')).find(item =>
                item.dataset.searchMatchId === renderedMatchId(state.targetId, occurrence));
            if (mark) {
                span.replaceWith(replacement);
                return mark;
            }
        }
        return null;
    }

    /**
     * @param {SearchTargetIdentity} source
     * @returns {string}
     */
    function renderedTargetId(source) {
        const parts = ['type=' + source.type, 'si=' + source.si];
        if (source.type === 'rule') {
            parts.push('gi=' + source.gi);
        }
        if (source.type === 'rule') parts.push('ri=' + source.ri);
        parts.push('field=' + source.field);
        if (source.type === 'rule' && source.nodeId !== undefined) {
            parts.push('node=' + source.nodeId);
        }
        return parts.join('|');
    }

    /**
     * @param {string} field
     * @param {SearchTargetContext} context
     * @returns {string}
     */
    function contextTargetId(field, context) {
        return renderedTargetId({ ...context, field });
    }

    return Object.freeze({
        contextTargetId,
        highlight,
        revealWindow,
        renderedMatchId,
        renderedTargetId
    });
})();

export { TraceSearchMarkup, symbolSourceAttrs };
