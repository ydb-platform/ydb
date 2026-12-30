import type { PlanDiffMatch } from './comparison';
import type { PlanNode, PlanNodeId, PlanRule, RuleRef } from './model';
import type { CombinedPlanInputSources } from './plans';
import type { TraceStoreData } from './runtime';
import type { TraceWorkerOneShotJob } from './services';

// 17_plan_alignment
export interface AlignedPlanInputSources {
    readonly side: 'a' | 'b';
    readonly edges: ReadonlyMap<string, CombinedPlanInputSources>;
    // Indexed exactly like sharedBackEdges; display labels are never parsed.
    readonly backEdges: readonly CombinedPlanInputSources[];
}

export interface AlignedRoute {
    readonly points: readonly GraphPoint[];
    readonly backward: boolean;
}

export interface AlignedRouteQueue { routes: AlignedRoute[]; next: number }

export type AlignedRouteTargets = Map<number, Map<string, AlignedRouteQueue>>;

export interface StabilityMatch { readonly a: PlanNodeId; readonly b: PlanNodeId }

// 17_plan_dagre_layout
export interface DagreNumericInput {
    expanded: number;
    compactRanks: boolean;
    nodes: Array<{ width: number; height: number }>;
    edges: Array<{ from: number; to: number; input: number }>;
}

export interface DagreNumericOutput {
    nodes: Array<GraphPoint & { rank: number }>;
    edges: GraphPoint[][];
    width: number;
    height: number;
}

export interface DagreNumericGraph {
    setGraph(settings: { rankdir: 'TB' | 'BT'; align?: 'UL' | 'DL'; alignroot?: string;
        ranker: 'network-simplex' | 'tight-tree' | 'longest-path'; ranksep: number;
        nodesep: number; edgesep: number; marginx: number; marginy: number }): void;
    setDefaultEdgeLabel(factory: () => object): void;
    setNode(id: string, value: { width: number; height: number }): void;
    setEdge(from: string, to: string, value: object, name: string): void;
    node(id: string): GraphPoint;
    edge(descriptor: { v: string; w: string; name: string }): { points: GraphPoint[] };
    graph(): { width: number; height: number; marginx: number; nodesep: number };
}

export interface DagreNumericEngine {
    graphlib: { Graph: new(options: { directed: boolean; multigraph: boolean }) => DagreNumericGraph };
    layout(graph: DagreNumericGraph, options?: { pause?: () => Promise<void>; maxExpanded?: number }): void | Promise<void>;
}

export interface DagreLayoutRequest {
    promise: Promise<PlanGraphLayout>;
    cancel(): void;
}

export interface DagreLayoutJob {
    graph: PlanGraph;
    generation: number;
    resolve(value: PlanGraphLayout): void;
    reject(error: Error): void;
    worker: TraceWorkerOneShotJob<DagreNumericOutput> | null;
    timer: ReturnType<typeof setTimeout> | null;
    settled: boolean;
}

// 17_plan_follow
// A camera transfer never needs a payload or a layout after its source scrolls
// away. Sample across the whole plan for similarity, then anchor by a shared
// card in the visible region. Decoder-generated addresses have no identity
// between snapshots.
export interface Identity { readonly id: PlanNodeId; readonly op: string }

export interface Point extends Identity { readonly x: number; readonly y: number }

export interface FollowFrame {
    // At most one extra sample per series. Manual frames never chain.
    readonly opening: FollowFrame | undefined;
    readonly source: string;
    readonly version: number;
    readonly count: number;
    readonly height: number;
    readonly sample: readonly Identity[];
    readonly points: readonly Point[];
    readonly scale: number;
}

// 17_plan_graph_layout
export interface GraphPoint { x: number; y: number }

export interface GraphNode {
    node: PlanNode;
    width: number;
    height: number;
    captionWidth?: number;
    incoming: number[];
    outgoing: number[];
}

export interface GraphNodeLayout extends GraphNode, GraphPoint {
    // Explicit bands: Dagre centers unequal cards within each rank.
    rank: number;
}

export interface GraphEdge {
    from: number;
    to: number;
    input: number;
}

export interface GraphEdgeLayout extends GraphEdge {
    // An aligned source input can follow a union back-edge corridor. It keeps
    // its original input identity, but exits above and enters below the cards.
    backward?: boolean;
    // Ports and bends; renderers add vertical stubs and round the joints.
    points: GraphPoint[];
    bounds: { left: number; top: number; right: number; bottom: number };
}

export interface GraphBackEdgeLayout {
    from: number;
    to: number;
    label?: string;
    points: GraphPoint[];
    bounds: GraphEdgeLayout['bounds'];
}

export interface PlanGraph {
    nodes: GraphNode[];
    byId: ReadonlyMap<PlanNodeId, number>;
    edges: GraphEdge[];
}

export interface PlanGraphLayout {
    nodes: GraphNodeLayout[];
    byId: ReadonlyMap<PlanNodeId, number>;
    edges: GraphEdgeLayout[];
    width: number;
    height: number;
}

export type DashWindow = GraphEdgeLayout['bounds'] & { period: number };

export type GraphRoute = GraphEdgeLayout | GraphBackEdgeLayout;

// 17_plan_graph_projection
export interface CardField {
    key: string;
    label: string;
    value: string;
    metaIndex: number;
    side: 'a' | 'b' | null;
    caption?: string;
}

export interface GraphProjection {
    readonly graph: PlanGraph;
    readonly positionStatus?: 'pending' | 'stable' | 'independent';
    watch(changed: () => void): () => void;
    // Null until Dagre places the cards; a failed layout stays null.
    layout: PlanGraphLayout | null;
    fields: ReadonlyMap<PlanNode, CardField[]>;
    dagreStatus: 'idle' | 'pending' | 'ready' | 'failed';
    failure: string;
}

export interface IntrinsicGraphProjection extends GraphProjection {
    job: ReturnType<typeof import('../17_plan_dagre_layout.js').requestDagreLayout> | null;
    listeners: Set<() => void>;
}

// 17_plan_graph_view
export interface MountedEdge {
    group: SVGGElement;
    path: SVGPathElement;
    hit: SVGPathElement;
    clipDashes: boolean;
}

// 17_plan_neighbor_projection
export interface NeighborProjectionScope {
    readonly releases: Set<() => void>;
    request: NeighborAlignmentRequest | null;
}

// 17_plan_neighborhood
export interface NeighborAlignmentOptions {
    readonly store: TraceStoreData;
    readonly ref: RuleRef;
    readonly root: PlanNode;
    readonly layout: PlanGraphLayout;
    // The caller supplies its own field/dimension/backend projection policy.
    // This callback must never request neighboring alignment recursively.
    readonly referenceLayout: (ref: RuleRef, root: PlanNode) => PlanGraphLayout | Promise<PlanGraphLayout>;
}

export interface NeighborAlignmentRequest {
    readonly promise: Promise<PlanGraphLayout>;
    cancel(): void;
}

export interface NeighborCandidate { readonly ref: RuleRef; readonly rule: PlanRule }

export interface NeighborAlignmentJob {
    readonly options: NeighborAlignmentOptions;
    readonly generation: number;
    readonly resolve: (layout: PlanGraphLayout) => void;
    readonly reject: (error: Error) => void;
    worker: TraceWorkerOneShotJob<PlanDiffMatch[]> | null;
    timer: ReturnType<typeof setTimeout> | null;
    settled: boolean;
}
