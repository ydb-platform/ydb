import type { RuleRef, TracePayloadEnvelope, TracePayloadExpectation } from './model';
import type { TraceLayoutSnapshot } from './runtime';

// 00_trace_worker_protocol
export interface TraceWorkerRequest<TPayload> {
    requestId: number;
    traceGeneration: number;
    operation: string;
    payload: TPayload;
}

export interface TraceWorkerErrorDetails {
    name: string;
    message: string;
    stack: string;
}

export interface TraceWorkerResult<TPayload> {
    requestId: number;
    traceGeneration: number;
    payload: TPayload;
}

export interface TraceWorkerFailure {
    requestId: number;
    traceGeneration: number;
    error: TraceWorkerErrorDetails;
}

export type TraceWorkerResponse<TPayload> = TraceWorkerResult<TPayload> | TraceWorkerFailure;

export interface TraceWorkerProtocolState {
    traceGeneration: number;
    nextRequestId: number;
    pending: Set<number>;
}

export type TraceWorkerCompletion = {
    accepted: false;
    reason: 'stale-generation' | 'unknown-request';
} | {
    accepted: true;
};

export interface TraceWorkerOneShotJob<TResult> {
    promise: Promise<TResult | null>;
    cancel(): void;
}

// 04_core_services
export type TraceBrowserStorageName = 'localStorage' | 'sessionStorage';

export type TraceWorkerHost = Pick<typeof globalThis, 'Blob' | 'URL' | 'Worker'>;

export interface TraceWorkerPort {
    onmessage: ((event: MessageEvent) => void) | null;
    onerror: ((event: ErrorEvent) => void) | null;
    onmessageerror: ((event: MessageEvent) => void) | null;
    postMessage(message: unknown): void;
    terminate(): void;
}

export type PreviewOperation<T> = (request: T, stopped: () => boolean) => unknown;

export interface TraceSearchRange {
    readonly start: number;
    readonly end: number;
}

export interface TraceSearchIndexer {
    countOccurrences(text: string, query: string): number;
    matchRanges(text: string, query: string): TraceSearchRange[];
    packedRanges(text: string, query: string): Uint32Array;
}

export type TraceDiffSide = 'a' | 'b';

export type TraceDiffSelection = TraceDiffSide | 'both';

export interface TraceViewportState {
    readonly traceLeft: number;
    readonly traceTop: number;
    readonly windowX: number;
    readonly windowY: number;
}

export type TraceDiffSession =
    | { readonly kind: 'selecting'; readonly a: RuleRef | null; readonly b: RuleRef | null;
        readonly savedState: null; readonly savedViewport: null }
    | { readonly kind: 'active'; readonly a: RuleRef; readonly b: RuleRef;
        readonly savedState: TraceLayoutSnapshot; readonly savedViewport: TraceViewportState };

export type TraceDiffSelectOutcome =
    | {
        readonly action: 'exit-keep-other';
        readonly keepWhich: TraceDiffSide;
        readonly session: TraceDiffSession;
    }
    | {
        readonly action: 'deselect';
        readonly clearWhich: TraceDiffSide;
        readonly session: TraceDiffSession;
    }
    | {
        readonly action: 'select';
        readonly clearWhich: TraceDiffSide;
        readonly shouldShowInline: boolean;
        readonly session: TraceDiffSession;
    };

export interface TraceDiffCloseOutcome {
    readonly restoreState: TraceLayoutSnapshot | null;
    readonly restoreViewport: TraceViewportState | null;
    readonly session: TraceDiffSession;
}

export interface TraceDiffExitOutcome extends TraceDiffCloseOutcome {
    readonly clearWhich: TraceDiffSide;
}

// 05_trace_search_worker
export interface TraceGlobalSearchStageEntry {
    kind: 'stage';
    si: number;
    title: string;
}

export interface TraceGlobalSearchRuleLocation {
    si: number;
    gi: number;
    ri: number;
}

export interface TraceGlobalSearchRuleEntry extends TraceGlobalSearchRuleLocation {
    kind: 'plan-rule' | 'text-rule';
    title: string;
    envelope: TracePayloadEnvelope;
    expectation: TracePayloadExpectation;
}

export interface SearchableRule extends TraceGlobalSearchRuleLocation {
    kind: 'indexed-rule';
    title: string;
    labels: string[];
}

export type SearchableEntry = TraceGlobalSearchStageEntry | SearchableRule;

export type TraceGlobalSearchEntry = SearchableEntry | TraceGlobalSearchRuleEntry;

export interface TraceGlobalSearchRequest {
    entries: TraceGlobalSearchEntry[];
    query: string;
    indexBudget: number;
}

export interface TraceGlobalSearchStageTarget {
    type: 'stage';
    si: number;
    field: 'stage';
    count: number;
}

export interface TraceGlobalSearchRuleTarget extends TraceGlobalSearchRuleLocation {
    type: 'rule';
    field: 'name' | 'label' | 'text';
    count: number;
}

export type TraceGlobalSearchTarget =
    | TraceGlobalSearchStageTarget
    | TraceGlobalSearchRuleTarget;

export interface TraceGlobalSearchSummary {
    totalCount: number;
    targets: TraceGlobalSearchTarget[];
}

export interface SearchBatch extends TraceGlobalSearchSummary {
    index: SearchableEntry[] | undefined;
    remaining: number;
}
