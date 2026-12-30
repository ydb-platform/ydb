import type { TraceSearchMatches } from '../04_search_matches.js';
import type { PlanNodeId, RuleRef } from './model';
import type { TraceLayoutSnapshot } from './runtime';
import type {
    TraceGlobalSearchRuleTarget,
    TraceGlobalSearchSummary,
    TraceGlobalSearchTarget,
    TraceViewportState,
    TraceWorkerOneShotJob
} from './services';

// 21_runtime_search
export interface TraceSearchIntent {
    readonly query: string;
}

export interface TraceStageSearchMatch {
    readonly type: 'stage';
    readonly si: number;
    readonly field: 'stage';
    readonly occurrence: number;
}

export interface TraceRuleSearchMatchBase extends RuleRef {
    readonly type: 'rule';
    readonly field: 'name' | 'label' | 'text';
    readonly occurrence: number;
}

export type TraceRuleSearchMatch = TraceRuleSearchMatchBase & (
    | { readonly nodeId?: never; readonly recordOccurrence?: never }
    | { readonly nodeId: PlanNodeId; readonly recordOccurrence: number }
);

export type TraceSearchMatch =
    | TraceStageSearchMatch
    | TraceRuleSearchMatch;

export interface TraceRuleSearchMatchContext extends RuleRef {
    readonly matches: TraceSearchMatches<TraceRuleSearchMatch>;
    readonly query: string;
    readonly fieldOccurrences: Record<string, number>;
}

export interface TraceRuleContentMatches {
    readonly query: string;
    readonly ref: RuleRef;
    readonly matches: TraceSearchMatches<TraceRuleSearchMatch>;
}

export interface TraceSearchSummaryEntry {
    readonly query: string;
    readonly summary: TraceGlobalSearchSummary;
}

export type TraceSearchSummaryJob = TraceWorkerOneShotJob<TraceGlobalSearchSummary>;

export interface TracePendingSearchActivation {
    readonly index: number;
    waitedForMount: boolean;
}

export interface TraceGlobalSearchCursor {
    readonly targetIndex: number;
    readonly occurrence: number;
}

export interface TraceSearchRuntimeState {
    active: boolean;
    restorePoint: {
        readonly layout: TraceLayoutSnapshot;
        readonly viewport: TraceViewportState;
        readonly insideDiff: boolean;
    } | null;
    query: string;
    searchFrame: ReturnType<typeof setTimeout> | null;
    searchDirty: boolean;
    globalSummary: TraceSearchSummaryEntry | null;
    // Keep an already built index while searching inside a dialog. A change
    // of query invalidates both entries, even if the dialog is still open.
    suspendedSummary: TraceSearchSummaryEntry | null;
    globalJob: TraceSearchSummaryJob | null;
    globalError: string;
    searchMatches: TraceSearchMatches;
    currentSearchMatchIndex: number;
    pendingSearchActivation: TracePendingSearchActivation | null;
    // Archive payloads may finish decoding after the saved session is mounted.
    pendingRestoredMatch: TraceRuleSearchMatch | null;
    globalCursor: TraceGlobalSearchCursor | null;
    // Navigation works through one ordered list: from the first Next/Previous
    // until the query or the user's layout changes, refreshes and the reveal
    // and scrolling navigation itself does never recount it.
    listFrozen: boolean;
    revealedEmptyStages: Set<number>;
    // Content matches of the last visible collection, keyed by immutable
    // decoded payload; bounded to the rules that collection examined.
    visibleContentMatches: Map<object, TraceRuleContentMatches>;
}

// 21_search_query
export interface TraceSearchViewportRange {
    readonly left: number;
    readonly right: number;
    readonly width?: number;
}

export interface TraceSearchQueryApi {
    collectRule(query: string, ref: RuleRef): TraceSearchMatches<TraceRuleSearchMatch>;
    collectVisible(query: string): TraceSearchMatches;
    exactGlobalRuleMatches(
        intent: TraceSearchIntent,
        target: TraceGlobalSearchRuleTarget
    ): TraceSearchMatches<TraceRuleSearchMatch>;
    globalMatchAt(
        target: TraceGlobalSearchTarget,
        occurrence: number
    ): TraceSearchMatch;
    nextGlobalCursor(
        targets: readonly TraceGlobalSearchTarget[],
        current: TraceGlobalSearchCursor | null,
        direction: -1 | 1
    ): TraceGlobalSearchCursor;
    same(left: TraceSearchMatch, right: TraceSearchMatch): boolean;
}

// 21_search_results
export interface TraceSearchReplaceOptions {
    readonly deferStatus?: boolean;
}

export type StructuralSearchKind = 'stage' | 'rule';

export type StructuralSearchField = 'stage' | 'name';

// 21_search_ui
export interface TraceSearchRestoreOptions {
    readonly deferVisibleRuleScan?: boolean;
}

export interface TraceSessionSearchIntent {
    readonly query: string;
    readonly revealedEmptyStages: readonly number[];
    readonly activeMatch: TraceSearchMatch | null;
    readonly restorePoint: ReturnType<typeof import('../21_runtime_search.js').searchRuntime>['restorePoint'];
    readonly globalSummary: TraceGlobalSearchSummary | null;
    readonly globalCursor: TraceGlobalSearchCursor | null;
}
