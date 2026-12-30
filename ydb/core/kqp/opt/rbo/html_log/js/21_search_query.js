import { TracePayloads } from './01_trace_decode_repository.js';
import { TraceStore } from './02_trace_store.js';
import { TraceSearch } from './04_core_services.js';
import { TraceSearchMatches } from './04_search_matches.js';
import { currentTraceStore, effectiveRuleOpen, fullscreenCurrentRule, traceStageName } from './12_trace_access.js';
import { getTraceLayoutModel } from './13_layout_model.js';
import { stageModelIntersectsRange } from './14_projection_state.js';
import { firstRowItemIntersectingRange } from './14_rule_row_projection.js';
import { firstVisibleStageIntersectingRange } from './14_virtual_scroll_projection.js';
import { planViewMode } from './17_plan_view_state.js';
import { requiredShellElement } from './16_html_shell.js';
import { searchRuntime } from './21_runtime_search.js';
import { activeDiffResultForRender, currentDiffSession, isFullscreenDiff } from './22_diff_state.js';
import { diffRuntime } from './22_diff_runtime.js';
import { DiffRenderer } from './17_plan_diff_projection.js';
import { planGraphIndex } from './01_plan_graph.js';

/** @import { TraceLayoutItem, TraceLayoutRow } from './types/layout' */
/** @import { PlanNode, PlanNodeId, ProjectedTilePayload, RuleRef } from './types/model' */
/** @import { TraceGlobalSearchCursor, TraceRuleContentMatches, TraceRuleSearchMatch } from './types/search' */
/** @import { TraceRuleSearchMatchBase, TraceRuleSearchMatchContext, TraceSearchIntent } from './types/search' */
/** @import { TraceSearchMatch, TraceSearchQueryApi, TraceSearchViewportRange } from './types/search' */
/** @import { TraceGlobalSearchRuleTarget, TraceGlobalSearchTarget } from './types/services' */

/* Read-only search matching over the current model and viewport. */

const TraceSearchQuery = (/** @returns {TraceSearchQueryApi} */ function() {
    /**
     * @param {string} text
     * @param {string} query
     * @returns {number}
     */
    function countSearchOccurrences(text, query) {
        return TraceSearch.countOccurrences(text, query);
    }

    /**
     * @param {TraceSearchMatches<TraceRuleSearchMatch>} matches
     * @param {RuleRef} ref
     * @param {string} query
     * @returns {TraceRuleSearchMatchContext}
     */
    function ruleSearchMatchContext(matches, ref, query) {
        return {
            matches: matches,
            si: ref.si,
            gi: ref.gi,
            ri: ref.ri,
            query: query,
            fieldOccurrences: Object.create(null)
        };
    }

    /**
     * @param {TraceRuleSearchMatchContext} ctx
     * @param {TraceRuleSearchMatch['field']} field
     * @param {string} text
     * @param {PlanNodeId} [nodeId]
     */
    function pushRuleTextSearchMatches(ctx, field, text, nodeId) {
        const count = countSearchOccurrences(text, ctx.query);
        const start = ctx.fieldOccurrences[field] || 0;

        if (count > 0) {
            /** @type {TraceRuleSearchMatchBase} */
            const base = {
                type: 'rule',
                si: ctx.si,
                gi: ctx.gi,
                ri: ctx.ri,
                field: field,
                occurrence: start
            };
            if (nodeId === undefined) {
                ctx.matches.add(base, count);
            } else {
                ctx.matches.add({
                    ...base,
                    nodeId: nodeId,
                    recordOccurrence: 0
                }, count);
            }
        }

        ctx.fieldOccurrences[field] = start + count;
    }

    /**
     * @param {TraceRuleSearchMatchContext} ctx
     * @param {PlanNode} root
     */
    function pushTreeSearchMatches(ctx, root) {
        /** @type {PlanNode[]} */
        const stack = [root];
        while (stack.length) {
            const node = stack[stack.length - 1];
            stack.length--;
            pushRuleTextSearchMatches(ctx, 'label', node.l, node.id);
            const children = node.c;
            for (let i = children.length - 1; i >= 0; i--) {
                const child = children[i];
                if (!('ref' in child)) stack.push(child);
            }
        }
    }

    /**
     * @param {TraceSearchMatches} matches
     * @param {number} si
     * @param {string} query
     */
    function pushStageSearchMatches(matches, si, query) {
        const count = countSearchOccurrences(traceStageName(si), query);
        matches.add({ type: 'stage', si: si, field: 'stage', occurrence: 0 }, count);
    }

    // Refreshes on scroll reuse decoded matches for immutable payloads.
    /** @type {Map<object, TraceRuleContentMatches> | null} */
    let collectingContentMatches = null;

    /**
     * @param {string} query
     * @param {RuleRef} ref
     * @param {ProjectedTilePayload} payload
     * @returns {TraceSearchMatches<TraceRuleSearchMatch>}
     */
    function ruleContentSearchMatches(query, ref, payload) {
        let entry = searchRuntime().visibleContentMatches.get(payload);
        if (entry === undefined || entry.query !== query || entry.ref.si !== ref.si ||
                entry.ref.gi !== ref.gi || entry.ref.ri !== ref.ri) {
            /** @type {TraceSearchMatches<TraceRuleSearchMatch>} */
            const matches = new TraceSearchMatches();
            const ctx = ruleSearchMatchContext(matches, ref, query);
            if (payload.type === 'text') pushRuleTextSearchMatches(ctx, 'label', payload.text);
            else if (payload.text !== undefined && planViewMode(ref) === 'text') pushRuleTextSearchMatches(ctx, 'label', payload.text);
            else pushTreeSearchMatches(ctx, payload.tree);
            entry = { query, ref: { ...ref }, matches };
        }
        collectingContentMatches?.set(payload, entry);
        return entry.matches;
    }

    /**
     * @param {string} query
     * @param {RuleRef} ref
     * @returns {TraceSearchMatches<TraceRuleSearchMatch>}
     */
    function collectRuleSearchMatches(
        query,
        ref,
        includeContent = true
    ) {
        const store = currentTraceStore();
        const rule = TraceStore.ruleForRef(store, ref);
        /** @type {TraceSearchMatches<TraceRuleSearchMatch>} */
        const matches = new TraceSearchMatches();
        pushRuleTextSearchMatches(ruleSearchMatchContext(matches, ref, query), 'name', rule.title);
        if (!includeContent) return matches;
        const load = TracePayloads.load(store.payloads, rule.payload);
        if (load.state !== 'decoded') return matches;
        const content = ruleContentSearchMatches(query, ref, load.value);
        matches.append(content);
        return matches;
    }

    /** @returns {HTMLElement} */
    function traceElement() {
        return /** @type {HTMLElement} */ (requiredShellElement('trace-root'));
    }

    /**
     * @param {HTMLElement} traceEl
     * @returns {number}
     */
    function traceViewportWidth(traceEl) {
        return traceEl.clientWidth;
    }

    /**
     * @param {HTMLElement} traceEl
     * @returns {TraceSearchViewportRange}
     */
    function traceViewportRange(traceEl) {
        const left = traceEl.scrollLeft;
        const width = traceViewportWidth(traceEl);
        return { left: left, right: left + width, width: width };
    }

    /**
     * @param {TraceSearchViewportRange} a
     * @param {TraceSearchViewportRange} b
     * @returns {boolean}
     */
    function traceIntervalsIntersect(a, b) {
        return a.right > b.left && a.left < b.right;
    }

    /**
     * @param {TraceLayoutItem} item
     * @returns {TraceSearchViewportRange}
     */
    function layoutItemSearchInterval(item) {
        return {
            left: item.globalLeft,
            right: item.globalLeft + item.width
        };
    }

    /**
     * @param {TraceSearchMatches} matches
     * @param {TraceLayoutRow} row
     * @param {TraceSearchViewportRange} range
     * @param {string} query
     */
    function collectVisibleSearchRowMatches(matches, row, range, query) {
        const start = firstRowItemIntersectingRange(row, range);
        for (let i = start; i < row.items.length; i++) {
            const item = row.items[i];
            if (item.globalLeft >= range.right) break;
            if (!traceIntervalsIntersect(layoutItemSearchInterval(item), range)) continue;

            const ref = { si: item.si, gi: item.gi, ri: item.ri };
            const ruleMatches = collectRuleSearchMatches(
                query,
                ref,
                effectiveRuleOpen(ref.si, ref.gi, ref.ri)
            );
            matches.append(ruleMatches);
        }
    }

    /**
     * @param {string} query
     * @returns {TraceSearchMatches}
     */
    function collectVisibleSearchMatches(query) {
        /** @type {Map<object, TraceRuleContentMatches>} */
        const collected = new Map();
        collectingContentMatches = collected;
        try {
            return collectViewportSearchMatches(query);
        } finally {
            collectingContentMatches = null;
            searchRuntime().visibleContentMatches = collected;
        }
    }

    /* The combined graph draws one card per operator: B's label for matched
     * operators (identical A labels share its mark) and A's only for operators
     * A alone has. A label match counts only where a card shows it, so every
     * count is reachable. */
    /** @returns {((side: 'a' | 'b', match: TraceRuleSearchMatch) => boolean) | null} */
    function combinedShownLabel() {
        if (!diffRuntime().combined) return null;
        const result = activeDiffResultForRender();
        if (result === null) return null;
        const model = DiffRenderer.buildCombinedRenderModel(result);
        const rendered = planGraphIndex(model.tree).nodes;
        return function(side, match) {
            if (match.field !== 'label' || match.nodeId === undefined) return true;
            if (side === 'b') return rendered.has(match.nodeId);
            const union = model.idsFromA.get(match.nodeId);
            if (union === undefined || !rendered.has(union)) return false;
            const sources = model.sources.get(union);
            return sources?.b === null;
        };
    }

    /**
     * @param {string} query
     * @returns {TraceSearchMatches}
     */
    function collectViewportSearchMatches(query) {
        const matches = new TraceSearchMatches();
        if (!query) return matches;

        const fullscreen = fullscreenCurrentRule();
        if (fullscreen !== null) {
            const diff = currentDiffSession();
            if (!isFullscreenDiff() || diff.a === null || diff.b === null) {
                matches.append(collectRuleSearchMatches(query, fullscreen));
                return matches;
            }
            const self = diff.a.si === diff.b.si && diff.a.gi === diff.b.gi && diff.a.ri === diff.b.ri;
            const shown = combinedShownLabel();
            for (const [side, ref] of self ? [/** @type {const} */ (['b', diff.b])] : [/** @type {const} */ (['a', diff.a]), /** @type {const} */ (['b', diff.b])]) {
                const ruleMatches = collectRuleSearchMatches(query, ref);
                matches.append(shown === null ? ruleMatches : ruleMatches.filterRecords(match => shown(side, match)));
            }
            return matches;
        }

        const model = getTraceLayoutModel();
        const range = traceViewportRange(traceElement());
        const stages = model.visibleStages;
        const start = firstVisibleStageIntersectingRange(stages, range);

        for (let i = start; i < stages.length; i++) {
            const stage = stages[i];
            if (stage.left >= range.right) break;
            if (!stageModelIntersectsRange(stage, range)) continue;
            pushStageSearchMatches(matches, stage.si, query);
            if (stage.open && stage.row !== null) {
                collectVisibleSearchRowMatches(matches, stage.row, range, query);
            }
        }
        return matches;
    }

    /**
     * @param {TraceSearchMatch} a
     * @param {TraceSearchMatch} b
     * @returns {boolean}
     */
    function sameSearchMatch(a, b) {
        if (a.type === 'stage') {
            return b.type === 'stage' && a.si === b.si && a.occurrence === b.occurrence;
        }
        return b.type === 'rule' &&
            a.si === b.si && a.gi === b.gi && a.ri === b.ri &&
            a.field === b.field && a.nodeId === b.nodeId &&
            a.occurrence === b.occurrence &&
            a.recordOccurrence === b.recordOccurrence;
    }

    /**
     * @param {TraceSearchIntent} intent
     * @param {TraceGlobalSearchRuleTarget} target
     * @returns {TraceSearchMatches<TraceRuleSearchMatch>}
     */
    function exactGlobalRuleMatches(intent, target) {
        return collectRuleSearchMatches(intent.query, target).filterRecords(function(match) {
            return match.field === target.field;
        });
    }

    /**
     * @param {TraceGlobalSearchTarget} target
     * @param {number} occurrence
     * @returns {TraceSearchMatch}
     */
    function globalSearchMatchAt(target, occurrence) {
        if (target.type === 'stage') {
            return { type: 'stage', si: target.si, field: 'stage', occurrence };
        }
        return {
            type: 'rule',
            si: target.si,
            gi: target.gi,
            ri: target.ri,
            field: target.field,
            occurrence
        };
    }

    /**
     * @param {readonly TraceGlobalSearchTarget[]} targets
     * @param {TraceGlobalSearchCursor | null} current
     * @param {-1 | 1} direction
     * @returns {TraceGlobalSearchCursor}
     */
    function nextGlobalSearchCursor(targets, current, direction) {
        if (current === null) {
            const targetIndex = direction < 0 ? targets.length - 1 : 0;
            return {
                targetIndex,
                occurrence: direction < 0 ? targets[targetIndex].count - 1 : 0
            };
        }

        const occurrence = current.occurrence + direction;
        const currentTarget = targets[current.targetIndex];
        if (occurrence >= 0 && occurrence < currentTarget.count) {
            return { targetIndex: current.targetIndex, occurrence };
        }

        const targetIndex =
            (current.targetIndex + direction + targets.length) % targets.length;
        return {
            targetIndex,
            occurrence: direction < 0 ? targets[targetIndex].count - 1 : 0
        };
    }

    return Object.freeze({
        collectRule: collectRuleSearchMatches,
        collectVisible: collectVisibleSearchMatches,
        exactGlobalRuleMatches,
        globalMatchAt: globalSearchMatchAt,
        nextGlobalCursor: nextGlobalSearchCursor,
        same: sameSearchMatch
    });
})();

export { TraceSearchQuery };
