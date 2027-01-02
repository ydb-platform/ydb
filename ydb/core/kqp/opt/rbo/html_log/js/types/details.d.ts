import type { PlanDiffResult, PlanDiffSide } from './comparison';
import type {
    InfoGraphEdge,
    InfoGraphNode,
    InfoGraphSection,
    InfoGraphTarget,
    InfoGraphTargetOwner,
    InfoSection,
    PlanNode,
    PlanNodeId,
    RuleRef
} from './model';
import type { PlanTargetView } from './plans';
import type { TreeIdScope, TreeTarget } from './tree';

// 09_info_target_controller
export interface InfoTargetContext extends RuleRef {
    idScope: TreeIdScope;
}

export interface InfoTargetSet {
    primary: TreeTarget | null;
    targets: TreeTarget[];
}

export interface ChangeHighlightEntry {
    readonly containerId: string;
    readonly nodeIds: ReadonlySet<PlanNodeId>;
}

export interface ActiveInfoHighlight {
    host: Element;
    targets: readonly TreeTarget[];
    context: InfoTargetContext;
    pendingReveal?: ((view: PlanTargetView) => void) | null;
    paused?: boolean;
    finishPreview?: ((commit: boolean) => void) | null;
}

// 10_info_graph_model
export interface InfoGraphRenderContext {
    si: number;
    gi: number;
    ri: number;
    sectionIndex: number;
    idScope: TreeIdScope;
    domIndex: number;
    path: string;
}

export interface InfoGraphHelpers {
    infoTargetDataAttrs(
        targets: InfoGraphTarget[],
        primary: InfoGraphTarget | null,
        options: { idScope: TreeIdScope }
    ): string;
    traceActionAttr(action: string, si: number, gi: number, ri: number): string;
}

export interface DagrePoint {
    x: number;
    y: number;
}

export interface DiagramCaption {
    width: number;
    height: number;
    split: number;
}

export interface DagreNodeInput extends DiagramCaption {
    model: InfoGraphNode;
}

export interface DagreNodeLayout extends DagreNodeInput {
    x: number;
    y: number;
}

export interface DagreEdgeInput extends DiagramCaption {
    model: InfoGraphEdge;
    labelpos: 'c';
}

export interface DagreEdgeLayout extends DagreEdgeInput {
    points: DagrePoint[];
    x: number;
    y: number;
}

export interface DagreEdgeDescriptor {
    v: string;
    w: string;
    name: string;
}

export interface DagreGraph {
    setGraph(settings: {
        rankdir: InfoGraphSection['layout']['rankdir'];
        ranksep: number;
        nodesep: number;
        marginx: number;
        marginy: number;
    }): void;
    graph(): { width: number; height: number };
    setDefaultEdgeLabel(factory: () => object): void;
    setNode(id: string, value: DagreNodeInput): void;
    node(id: string): DagreNodeLayout;
    nodes(): string[];
    setEdge(
        from: string,
        to: string,
        value: DagreEdgeInput,
        name: string
    ): void;
    edge(descriptor: DagreEdgeDescriptor): DagreEdgeLayout;
    edges(): DagreEdgeDescriptor[];
}

export interface DagreRuntime {
    graphlib: {
        Graph: new(options: { multigraph: boolean; directed: boolean }) => DagreGraph;
    };
    layout(graph: DagreGraph): void;
}

// A node can have both outgoing and returning connections on a
        // side. Spread their ends in the same order as the next lanes.
export type DagrePort = { tip: DagrePoint; bend: DagrePoint; lane: number };

// 10_info_hypergraph
export type Targets = (owner: InfoGraphTargetOwner, role: 'node' | 'edge', name: string) => string;

// 18_rule_panel_state
export type RuleBodyBucket = 'trees' | 'text';

export type RuleBodyPayloadState = 'pending' | 'failed' | 'rendered' | 'empty';

export type RuleBodyRenderState =
    | 'empty'
    | 'render-queued'
    | 'payload-pending'
    | 'payload-failed'
    | 'rendered';

export type RuleRenderSignature = {
    kind: 'plain-tree';
    query: string;
    showFields: boolean;
    showPinned: boolean;
    pinnedFields: string;
    payloadState: RuleBodyPayloadState;
} | {
    kind: 'diff-tree';
    query: string;
    diffSide: PlanDiffSide;
    diffPair: string;
    diffResult: PlanDiffResult;
    showFields: boolean;
    showPinned: boolean;
    pinnedFields: string;
} | {
    kind: 'info';
    payloadState: 'decoded' | 'failed';
};

export interface InfoScopeOptions {
    idScope?: TreeIdScope;
}

export interface InfoRenderOptionsInput extends InfoScopeOptions {
    disableSectionIds?: boolean;
    sharedSectionIndex?: number;
    embedded?: boolean;
    domIndex?: number;
    switcherPath?: string;
    switcherDepth?: number;
}

export interface InfoRenderOptions {
    idScope: TreeIdScope;
    graphControlInHeader?: boolean;
    currentField?: number;
    disableSectionIds: boolean;
    sharedSectionIndex: number | null;
    embedded: boolean;
    domIndex: number | null;
    switcherPath: string;
    switcherDepth: number;
}

export interface DraftFieldDetails {
    key: 'details:draft';
    node: PlanNode;
    metaIndex: number;
    previousTabKey: string;
    pinned: false;
}

export interface PinnedFieldDetails {
    key: string;
    node: PlanNode;
    metaIndex: number;
    previousTabKey: string;
    pinned: true;
}

export type FieldDetailsState = DraftFieldDetails | PinnedFieldDetails;

export interface InitialInfoLink {
    readonly tab: number;
    readonly section: number;
    readonly tabOnly?: boolean;
    readonly symbol?: string;
    readonly graphNode?: string;
    readonly graphEdge?: string;
}

export interface RuleInfoTabSession {
    activeTabKey: string;
    initialLink?: InitialInfoLink;
    fieldDetails: DraftFieldDetails | null;
    pinnedFieldDetails: PinnedFieldDetails[];
    preferredHeight: number | null;
    switchers: Map<string, number>;
    symbols?: { readonly filter: string; readonly page: number };
}

export interface InfoFieldDetailsHeaderSection {
    type: 'fieldDetailsHeader';
    label: string;
    node: PlanNode;
}

export interface InfoFieldDetailsTableRow {
    key: string;
    value: string;
    metaIndex: number;
}

export interface InfoFieldDetailsTableSection {
    node: PlanNode;
    type: 'fieldDetailsTable';
    rows: InfoFieldDetailsTableRow[];
}

export interface InfoFieldDetailsGroupSection {
    type: 'fieldDetailsGroup';
    key: string;
    metaIndex: number;
    details: InfoSection[];
}

export type RenderedInfoSection =
    | InfoSection
    | InfoFieldDetailsHeaderSection
    | InfoFieldDetailsTableSection
    | InfoFieldDetailsGroupSection;

export interface InfoTabViewBase {
    key: string;
    switcherRootKey: string;
    title: string;
    targets: InfoGraphTarget[];
    hoverMode: 'preview';
}

export interface ProducerInfoTabView extends InfoTabViewBase {
    kind: 'producer';
    sections: InfoSection[];
    primaryTarget: InfoGraphTarget | null;
    topIndex: number;
}

export interface FieldDetailsInfoTabView extends InfoTabViewBase {
    kind: 'field-details';
    sections: RenderedInfoSection[];
    primaryTarget: InfoGraphTarget;
    state: FieldDetailsState;
}

export type InfoTabView = ProducerInfoTabView | FieldDetailsInfoTabView;

export interface InfoTabsModel {
    tabs: [InfoTabView, ...InfoTabView[]];
}

export interface InfoTargetSummary {
    targets: InfoGraphTarget[];
    primary: InfoGraphTarget | null;
}

export interface PlainTreeRenderResult {
    query: string;
    showFields: boolean;
    showPinned: boolean;
    payloadState: RuleBodyPayloadState;
}

export interface EnsureRuleBodyOptions {
    query?: string;
    force?: boolean;
    render?: boolean;
    placeholder?: boolean;
    reason?: string;
    /* Visibility already measured in a batched read phase. */
    visible?: boolean | undefined;
}

export interface EnsureRuleBodyResult {
    rendered: boolean;
    placeholder: boolean;
}

export interface RuleRenderJob extends RuleRef {
    key: string;
    force: boolean;
    traceGeneration: number;
}

export interface VisibleRuleCheckJob extends RuleRef {
    traceGeneration: number;
}

export interface RulePanelLazyRuntime {
    ruleRenderQueue: RuleRenderJob[];
    queuedRuleRenders: Record<string, RuleRenderJob | undefined>;
    pendingVisibleRuleChecks: Record<string, VisibleRuleCheckJob>;
}

export interface FeatureBulkStatus {
    total: number;
    visible: number;
}

// 18_rule_payloads
export interface RulePayloadRendering {
    readonly settled: (ref: RuleRef) => void;
}
