import type { PlanDiffResult } from './comparison';
import type { PlanNode, RuleRef } from './model';
import type { TraceDiffSession, TraceViewportState, TraceWorkerOneShotJob } from './services';

// 22_diff_lifecycle
export interface DiffCloseEffects {
    restoreViewport(state: TraceViewportState): void;
    rerenderTrees(query: string): void;
}

// 22_diff_runtime
export interface PendingDiffJobBase {
    readonly initialChange: number | undefined;
    readonly pairKey: string;
    readonly traceGeneration: number;
    readonly sharedIdentity: boolean;
    readonly compareFields: string[];
}

export interface PendingDiffPayloadJob extends PendingDiffJobBase {
    readonly phase: 'payloads';
}

export interface PendingDiffWorkerJob extends PendingDiffJobBase {
    readonly phase: 'worker';
    readonly planA: PlanNode;
    readonly planB: PlanNode;
    workerJob: TraceWorkerOneShotJob<PlanDiffResult> | null;
}

export type PendingDiffJob = PendingDiffPayloadJob | PendingDiffWorkerJob;

export interface PlanDiffWorkerRequest {
    readonly a: PlanNode;
    readonly b: PlanNode;
    readonly sharedIdentity: boolean;
    readonly compareFields: readonly string[];
}

export interface TraceDiffRuntimeState {
    session: TraceDiffSession;
    activeDiffCache: {
        readonly pairKey: string;
        readonly result: PlanDiffResult;
    } | null;
    lastDiffError: string;
    pendingDiffJob: PendingDiffJob | null;
    // Fullscreen presentation: one union graph instead of two panes.
    combined: boolean;
    // The change last stepped to; belongs to one compared pair.
    changeCursor: { readonly pairKey: string; readonly index: number } | null;
}

export interface DiffArrowRuntimeState {
    diffMoveArrowOverlay: SVGSVGElement | null;
    diffMoveArrowTraceScrollLeft: number | null;
    diffMoveArrowTraceScrollTop: number | null;
    diffMoveArrowTranslateX: number;
    diffMoveArrowTranslateY: number;
    diffArrowsDomGeneration: number;
}

export interface DiffUiRuntimeState {
    readonly diff: TraceDiffRuntimeState;
    readonly arrows: DiffArrowRuntimeState;
}

// 22_diff_state
export interface DiffRulePair {
    readonly a: RuleRef;
    readonly b: RuleRef;
}

// 22_diff_view_arrows
export interface DiffMoveViewport {
    width: number;
    height: number;
    offsetLeft: number;
    offsetTop: number;
}

export interface DiffMoveRect {
    left: number;
    right: number;
    top: number;
    bottom: number;
}

export interface DiffMoveEndpointGeometry {
    visibleLeft: number;
    visibleRight: number;
    visibleTop: number;
    visibleBottom: number;
}

export interface DiffMovePoint {
    x: number;
    y: number;
}

export type DiffLinkKind = 'move' | 'change';

export interface DiffLinkPair {
    kind: DiffLinkKind;
    from: Element;
    to: Element;
}
