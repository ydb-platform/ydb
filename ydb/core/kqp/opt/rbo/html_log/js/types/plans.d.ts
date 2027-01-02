import type { PlanDiffEdgeStatus, PlanDiffFieldChanges, PlanDiffSide } from './comparison';
import type { PlanGraph, PlanGraphLayout } from './graph';
import type { PlanNode, PlanNodeId, RuleRef } from './model';
import type { TreeAnchorKey, TreeIdScope, TreeScrollBlock, TreeTarget } from './tree';

// 17_plan_diff_projection
export interface PlanDiffRowDecoration {
    className: string;
    attrs: string;
    labelChange: { readonly start: number; readonly end: number } | null;
    fieldChanges: PlanDiffFieldChanges | null;
    diffSide: PlanDiffSide;
    inputChanged?: boolean;
}

export interface CombinedPlanNodeSources {
    readonly a: PlanNode | null;
    readonly b: PlanNode | null;
    // Positions correspond to the union node's fields. The source index stays
    // in the original payload, including for fields deleted from B.
    readonly fields: readonly { readonly side: PlanDiffSide; readonly metaIndex: number }[];
}

export interface CombinedPlanViewSource {
    readonly ref: RuleRef;
    readonly ids: ReadonlyMap<PlanNodeId, PlanNodeId>;
    readonly showFields: boolean;
    readonly showPinned: boolean;
}

export interface CombinedPlanViewSources {
    readonly nodes: ReadonlyMap<PlanNodeId, CombinedPlanNodeSources>;
    readonly a: CombinedPlanViewSource;
    readonly b: CombinedPlanViewSource;
}

export interface CombinedPlanInputSources {
    readonly a: string | null;
    readonly b: string | null;
}

export interface PlanDiffRenderOptions {
    rowDecorations: ReadonlyMap<string, PlanDiffRowDecoration>;
    edgeDecorations: ReadonlyMap<string, string>;
    // Combined diffs only: one union graph shows changed fields as old → new,
    // and removed inputs that would close a cycle are drawn as back edges.
    combined?: boolean;
    peerPinned?: boolean;
    sources?: CombinedPlanViewSources;
    inputSources?: ReadonlyMap<string, CombinedPlanInputSources>;
    backEdges?: ReadonlyArray<CombinedPlanInputSources & {
        readonly from: PlanNodeId; readonly to: PlanNodeId; readonly label: string;
    }>;
    alignment?: {
        readonly key: string;
        readonly tree: PlanNode;
        readonly ids: ReadonlyMap<PlanNodeId, PlanNodeId>;
        readonly side: 'a' | 'b';
        readonly options: PlanDiffRenderOptions;
    };
    // Changed nodes of this view in reading order. A view opening a new pair
    // starts there instead of where the plain plan was last looked at.
    initialFocus?: readonly PlanNodeId[];
    // The other rule of a compared pair, with its node ids mapped into this
    // view, so a mounting graph can continue where the peer was looked at.
    anchorPeer?: { readonly ref: RuleRef; readonly ids: ReadonlyMap<PlanNodeId, PlanNodeId>; readonly onlyFromCombined: boolean };
}

export interface UnionEdge {
    to: PlanNodeId;
    status: PlanDiffEdgeStatus;
    sources: CombinedPlanInputSources;
    // The original occurrence, not just its target: parallel inputs can carry
    // different producer argument labels and must survive independently.
    aInput: number | null;
}

export interface CombinedPlanRenderModel {
    tree: PlanNode;
    renderOptions: PlanDiffRenderOptions;
    idsFromA: ReadonlyMap<PlanNodeId, PlanNodeId>;
    idsFromB: ReadonlyMap<PlanNodeId, PlanNodeId>;
    sources: ReadonlyMap<PlanNodeId, CombinedPlanNodeSources>;
}

// 17_plan_runtime
export interface PlanTargetView {
    clearPick(): boolean;
    visibleTargetElements(targets: readonly TreeTarget[]): HTMLElement[];
    // Offscreen previews are local to the mounted pane. Finish on leave or click.
    previewTarget(target: TreeTarget): ((commit: boolean) => void) | null;
    revealTarget(target: TreeTarget, block: TreeScrollBlock, onReveal?: (element: HTMLElement) => void,
        group?: readonly TreeTarget[]): HTMLElement | null;
}

export interface PlanGraphMetadataSource {
    readonly ref: RuleRef;
    readonly node: PlanNode;
    readonly metaIndex: number;
    readonly idScope: TreeIdScope;
}

export interface PlanGraphView extends PlanTargetView {
    readonly alignmentKey?: string;
    readonly series?: string;
    readonly rowGraph: PlanGraph | null;
    readonly tree: PlanNode;
    visibleNodeElements(ids: ReadonlySet<PlanNodeId>): HTMLElement[];
    container: HTMLElement;
    ref: RuleRef;
    idScope: TreeIdScope;
    metadataSourceForElement(element: Element): PlanGraphMetadataSource | null;
    targetViewForSource(ref: RuleRef, idScope?: TreeIdScope): PlanTargetView | null;
    fit(): void;
    zoom(factor: number): void;
    actualSize(): void;
    currentNode(): PlanNode | null;
    refresh(): void;
    follow(): void;
    dispose(): void;
}

// 17_plan_view_state
export type PlanViewMode = 'tree' | 'graph' | 'text';

export interface AlignedGraphSession {
    key: string;
    version: number;
    anchor: PlanNodeId | null;
    camera: GraphCamera | null;
    basis: PlanGraphLayout | null;
    frame?: GraphViewportFrame;
}

// Graph cameras: the plain plan, one diff side, or the combined diff of a pair.
export type PlanGraphAnchorKey = TreeAnchorKey | `combined:${string}`;

export interface GraphCamera { x: number; y: number; scale: number; framing?: 'initial' | 'fit' }

export interface GraphAnchorPoint {
    readonly nodes: readonly PlanNodeId[];
    readonly dx: number;
    readonly dy: number;
    readonly scale: number | null;
    readonly selected: PlanNodeId | null;
}

export interface GraphAnchor {
    readonly version: number;
    readonly source: PlanGraphAnchorKey | 'tree';
    point(): GraphAnchorPoint | null;
}

export interface PlanSelection {
    symbol?: string;
    selected: PlanNodeId | null;
    // Input slots disambiguate parallel connections across layout changes.
    connection?: { readonly consumer: PlanNodeId; readonly source: PlanNodeId; readonly input: number | null };
}

export interface GraphSession {
    pick: PlanSelection;
    camera: GraphCamera | null;
    // The layout and anchor version the camera was last valid for.
    basis: { layout: object; version: number } | null;
    // Where the camera was last painted: a view remounted at the same place
    // with only a new height (a panel opened below it) keeps the top edge.
    frame?: GraphViewportFrame;
}

export interface GraphViewportFrame {
    readonly width: number;
    readonly height: number;
    readonly outerHeight: number;
    readonly graphWidth: number;
    readonly graphHeight: number;
}

export interface PlanViewSession {
    initialNode?: { selected: PlanNodeId; symbol?: string };
    mode: PlanViewMode;
    plain: GraphSession;
    diff: { key: string; a: GraphSession; b: GraphSession } | null;
    combined: { key: string; view: GraphSession } | null;
    anchor: GraphAnchor | null;
}

// 17_text_view
export interface TextView {
    readonly container: HTMLElement;
    readonly pre: HTMLPreElement;
    readonly text: string;
    readonly language: 'sql' | undefined;
    readonly query: string;
    readonly ref: RuleRef;
    readonly field: 'label' | 'text';
    readonly offsets: Uint32Array;
    first: number;
    end: number;
}
