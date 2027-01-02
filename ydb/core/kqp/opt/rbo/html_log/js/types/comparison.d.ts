import type { InfoGraphEdge, InfoGraphNode, PlanNode, PlanNodeId } from './model';

// 04_graph_changes
export type DiagramChange<T> =
    | { status: 'removed'; a: T; b?: undefined }
    | { status: 'added'; a?: undefined; b: T }
    | { status: 'modified'; a: T; b: T; membership?: boolean };

export interface DiagramChanges {
    nodes: DiagramChange<InfoGraphNode>[];
    edges: DiagramChange<InfoGraphEdge>[];
}

// 04_plan_changes
export interface PlanDiffChangeStop {
    readonly a: readonly PlanNodeId[];
    readonly b: readonly PlanNodeId[];
    readonly anchorA: PlanNodeId | null;
    readonly anchorB: PlanNodeId | null;
}

// 04_plan_diff
export type PlanDiffSide = 'a' | 'b';

export type PlanDiffStatus = 'same' | 'modified' | 'added' | 'removed';

export type PlanDiffEdgeStatus = 'same' | 'added' | 'removed';

export type PlanMatchReason = 'id' | 'structure' | 'content' | 'assignment' | 'refined';

export interface PlanDiffFieldChange { a: string; b: string; presentA: boolean; presentB: boolean }

export type PlanDiffFieldChanges = ReadonlyMap<string, PlanDiffFieldChange>;

export interface PlanDiffMatch { a: PlanNodeId; b: PlanNodeId; reason: PlanMatchReason }

export interface PlanDiffNodeChange {
    status: PlanDiffStatus;
    moved: boolean;
    match: number | null;
    otherLabel: string;
    fieldChanges: PlanDiffFieldChanges | null;
}

export interface PlanDiffSideResult {
    tree: PlanNode;
    nodes: ReadonlyMap<PlanNodeId, PlanDiffNodeChange>;
    edges: ReadonlyMap<PlanNodeId, readonly PlanDiffEdgeStatus[]>;
}

export interface PlanDiffStatistics {
    work: number;
    assignmentCells: number;
    refined: number;
    limited: boolean;
    cost: number;
}

export interface PlanDiffResult {
    a: PlanDiffSideResult;
    b: PlanDiffSideResult;
    matches: readonly PlanDiffMatch[];
    statistics: PlanDiffStatistics;
}

export interface PlanDiffOptions { compareFields: readonly string[]; sharedIdentity?: boolean }

export interface PlanDiffModule {
    diff(a: PlanNode, b: PlanNode, options: PlanDiffOptions): PlanDiffResult;
    withinNodeCountLimit(count: number): boolean;
    withinNodeCountLimits(a: number, b: number): boolean;
}

export interface DiffEdge { from: number; to: number; input: number; label: string }

// Nodes are addressed by dense traversal indexes; edges by their index in `edges`.
export interface DiffGraph {
    tree: PlanNode;
    nodes: PlanNode[];
    byId: Map<PlanNodeId, number>;
    inputs: number[][];
    incoming: number[][];
    outgoing: number[][];
    edges: DiffEdge[];
    payload: number[];
    shape: number[];
    tokens: ReadonlySet<string>[];
}

// 04_search_matches
export interface SearchMatchRun<T> { readonly first: T; readonly count: number; readonly start: number }
