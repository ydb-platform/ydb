import { TraceDocuments } from './01_trace_document.js';
import { TraceStore } from './02_trace_store.js';
import { TraceState } from './03_trace_state.js';
import { TraceDiffState } from './04_core_services.js';
import { currentUiState } from './12_runtime.js';
import { currentTraceStore, rulesWithinDiffCountLimits } from './12_trace_access.js';
import { seedPlanNode, setPlanViewMode } from './17_plan_view_state.js';
import { seedInfoLink, setRuleInfoPanelPreferredHeight } from './18_rule_panel_state.js';
import { seedReviewColumns } from './25_rule_resize_drag.js';

/** @import { InitialInfoLink } from './types/details' */
/** @import { PlanNodeId, RuleHandle, RuleRef } from './types/model' */
/** @import { PlanViewMode } from './types/plans' */
/** @import { InitialFocus, InitialView, TraceSession } from './types/runtime' */

/**
 * @param {unknown} value
 * @returns {value is InitialInfoLink}
 */
function validInfoLink(value) {
    if (!value || typeof value !== 'object' || !('tab' in value) || !('section' in value)) return false;
    const index = /** @param {unknown} n */ (n) => typeof n === 'number' && Number.isSafeInteger(n) && n >= 0;
    if (!index(value.tab) || !index(value.section)) return false;
    if ('symbol' in value && (typeof value.symbol !== 'string' || !('tabOnly' in value))) return false;
    if ('tabOnly' in value) return value.tabOnly === true && !('graphNode' in value) && !('graphEdge' in value);
    if ('graphNode' in value) return !('graphEdge' in value) && typeof value.graphNode === 'string';
    return !('graphEdge' in value) || typeof value.graphEdge === 'string';
}

// Hints are optional data, never script or a sequence of UI commands. A stale
// hint must not prevent the original log from opening normally.
/** @returns {InitialView | null} */
function readInitialView() {
    const archive = TraceDocuments.archiveSelection();
    if (!archive || archive.indexes.length !== 1) return null;
    const index = archive.indexes[0];
    const entry = TraceDocuments.initialView(index);
    if (!entry || typeof entry !== 'object' || !('tiles' in entry) ||
        !Array.isArray(entry.tiles) || !entry.tiles.length) return null;
    const mode = 'mode' in entry ? entry.mode : undefined;
    const info = 'info' in entry ? entry.info : undefined;
    const infoHeight = 'infoHeight' in entry ? entry.infoHeight : undefined;
    const columns = 'columns' in entry ? entry.columns : undefined;
    const compare = 'compare' in entry ? entry.compare : undefined;
    const change = 'change' in entry ? entry.change : undefined;
    if (change !== undefined && (!compare || typeof change !== 'number' || !Number.isSafeInteger(change) || change < 1)) return null;
    if (mode !== undefined && mode !== 'tree' && mode !== 'graph' && mode !== 'text' ||
        info !== undefined && typeof info !== 'boolean' ||
        infoHeight !== undefined && (info === false || typeof infoHeight !== 'number' ||
            !Number.isSafeInteger(infoHeight) || infoHeight < 60 || infoHeight > 4096) ||
        columns !== undefined && (typeof columns !== 'number' || !Number.isSafeInteger(columns) ||
            columns < 1 || columns > entry.tiles.length) ||
        compare !== undefined && typeof compare !== 'boolean' && !Array.isArray(compare)) return null;

    const scope = 'query-' + (index + 1) + '/';
    /** @type {Map<string, RuleRef>} */
    const tiles = new Map();
    /** @type {Map<RuleRef, InitialInfoLink>} */
    const links = new Map();
    /** @type {Map<RuleRef, InitialFocus>} */
    const focus = new Map();
    /** @type {Map<RuleRef, PlanViewMode>} */
    const modes = new Map();
    for (const tile of entry.tiles) {
        const id = typeof tile === 'string' ? tile : tile?.id;
        if (typeof id !== 'string' || tiles.has(id)) return null;
        const ref = currentUiState().ruleIndex.get(/** @type {RuleHandle} */ ((scope + id)));
        if (!ref) return null;
        /** @type {PlanViewMode | undefined} */
        let tileMode = mode;
        if (typeof tile !== 'string') {
            if ('mode' in tile) {
                if (tile.mode !== 'tree' && tile.mode !== 'graph' && tile.mode !== 'text') return null;
                tileMode = tile.mode;
            }
            if ('highlight' in tile) {
                if (info === false || !validInfoLink(tile.highlight)) return null;
                links.set(ref, tile.highlight);
            }
            if ('focus' in tile) {
                if (typeof tile.focus !== 'string' || !tile.focus || (links.has(ref) && !links.get(ref)?.tabOnly)) return null;
                const symbol = tile.symbol ?? links.get(ref)?.symbol;
                if (symbol !== undefined && typeof symbol !== 'string') return null;
                focus.set(ref, { node: /** @type {PlanNodeId} */ (tile.focus), symbol });
            } else if (!links.has(ref) && !('mode' in tile)) return null;
        }
        if (tileMode === 'text') {
            const rule = TraceStore.ruleForRef(currentTraceStore(), ref);
            if (rule.type === 'plan' && (!rule.features.text || compare || links.has(ref) || focus.has(ref))) return null;
        }
        if (tileMode) modes.set(ref, tileMode);
        tiles.set(id, ref);
    }
    const refs = [...tiles.values()];
    /** @type {InitialView['pair']} */
    let pair = null;
    if (compare) {
        if (compare === true ? refs.length !== 2 : compare.length !== 2) return null;
        const [a, b] = compare === true ? refs : compare.map(id => tiles.get(id));
        if (!a || !b || a === b || !rulesWithinDiffCountLimits(a, b)) return null;
        pair = [a, b];
    }
    return { tiles: refs, modes, info, infoHeight, columns, pair, links, focus, change };
}

// Seed the normal session before the first virtual row is mounted. Returning
// to an entry uses the user's saved state, including a dismissed comparison.
/** @returns {TraceSession | null} */
function initialArchiveSession() {
    const view = readInitialView();
    if (!view) return null;
    const state = currentUiState();
    if (view.columns) seedReviewColumns(view.columns);
    // An authored selection takes precedence over auto-expanding large traces.
    TraceState.applyGlobalCycleState(state, 1, true);
    for (const ref of view.tiles) {
        const { si, gi, ri } = ref;
        const rule = TraceStore.ruleForRef(currentTraceStore(), ref);
        TraceState.openRulePath(state, si, gi, ri);
        const mode = view.modes.get(ref);
        if (mode && rule.type === 'plan') setPlanViewMode(ref, mode);
        const focus = view.focus.get(ref);
        const link = view.links.get(ref);
        if (focus && rule.type === 'plan') seedPlanNode(ref, focus.node, focus.symbol);
        const info = link || view.infoHeight ? true : view.info;
        if (info !== undefined && rule.features.info) TraceState.setRuleFeature(state, si, gi, ri, 'info', info);
        if (view.infoHeight && rule.features.info) setRuleInfoPanelPreferredHeight(ref, view.infoHeight);
        if (link) seedInfoLink(ref, link);
    }
    const layout = TraceState.snapshotLayout(state);
    const viewport = { traceLeft: 0, traceTop: 0, windowX: 0, windowY: 0 };
    const diff = view.pair ? TraceDiffState.beginInline(
        TraceDiffState.empty(...view.pair), layout, viewport
    ).session : null;
    return { layout, viewport, diff, search: null, initialFocus: view.change && view.pair ? view.pair[0] : view.tiles[0], initialChange: view.change };
}

export { initialArchiveSession };
