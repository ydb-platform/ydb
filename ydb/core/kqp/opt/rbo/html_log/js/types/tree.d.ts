import type { PlanDiffSide } from './comparison';
import type { PlanNode, PlanNodeId, PlanReference, RuleRef, TraceFieldRow } from './model';
import type { PlanDiffRowDecoration, PlanSelection } from './plans';

// 17_tree_model
export type TreeRowKey = `node:${string}` | `field:${string}:${number}`;

export type TreeAncestorSegment = 'pipe' | 'space';

export type TreeConnectorSegment = TreeAncestorSegment | 'branch' | 'elbow';

export type TreeActionName = 'tree-toggle' | 'tree-meta-toggle' | 'open-metadata-details' |
    'tree-reference-menu' | 'tree-reference-goto' | 'tree-reference-back';

export type TreeIdScope = '' | 'fs' | 'fsdiff-a' | 'fsdiff-b';

export type PlanDiffAnchorKey = `diff:${string}:${PlanDiffSide}`;

export type TreeAnchorKey = 'plain' | PlanDiffAnchorKey;

export type TreeScrollBlock = 'center' | 'nearest' | 'context' | 'search' | 'definition';

export interface TreeSearchContext {
    type: 'rule';
    si: number;
    gi: number;
    ri: number;
    nodeId?: PlanNodeId;
}

export interface IndexedTraceFieldRow extends TraceFieldRow {
    metaIndex: number;
}

export interface TreeRowBase {
    node: PlanNode;
    occurrenceId: string;
    decorationKey: string;
    hasChildren: boolean;
    collapsed: boolean;
    top: number;
    height: number;
}

export interface TreeNodeRow extends TreeRowBase {
    kind: 'node';
    parentNodeRowIndex: number;
    depth: number;
    subtreeEnd: number;
    isRoot: boolean;
    isLast: boolean;
    hasMeta: boolean;
    reference: boolean;
    primary: boolean;
    sharedIndex: number | null;
    uses: number;
    // Input slot under the parent; with the parent ID, names a reference site.
    childIndex: number;
}

export interface TreeFieldRow extends TreeRowBase {
    kind: 'fields';
    meta: IndexedTraceFieldRow;
    nodeRowIndex: number;
    keyAlignCh: number;
}

export type TreeRow = TreeNodeRow | TreeFieldRow;

export interface TreeRowIndexes {
    nodeIndexById: Map<PlanNodeId, number>;
    repeatedRows: Map<PlanNodeId, TreeRowRange>;
    rowIndexByKey: Map<TreeRowKey, number>;
}

export interface TreeRowModel extends TreeRowIndexes {
    readonly sessionVersion: number;
    rows: TreeRow[];
    totalHeight: number;
    minWidth: number;
}

export interface TreeBuildOptions {
    showFields: boolean;
    // Pinned keys appear as columns (and not as field rows) only when shown.
    showPinned: boolean;
    pinnedWidth: number;
    // A comparison's decorations: changed diff fields widen their rows.
    rowDecorations: ReadonlyMap<string, PlanDiffRowDecoration> | null;
}

export interface TreeBuildFrame {
    node: PlanNode | PlanReference;
    context: readonly (string | number)[];
    childIndex: number;
    duplicateIndex: number;
    parentNodeRowIndex: number;
    depth: number;
    isRoot: boolean;
    isLast: boolean;
}

export interface TreeViewportRange {
    top: number;
    bottom: number;
}

export interface TreeProjection {
    start: number;
    end: number;
    topSpacerHeight: number;
    bottomSpacerHeight: number;
    error: string | null;
}

export interface TreeAnchor {
    rowKey: TreeRowKey;
    nodeId: PlanNodeId;
    // Signed so the viewport can retain the gap before the first row.
    offsetPx: number;
    scrollLeft: number;
    columnOffset: number;
    ancestorRowKeys?: readonly TreeRowKey[];
}

export interface TreeSession {
    collapsed: Set<string>;
    expandedReferences: Set<string>;
    openFieldRows: Set<string>;
    closedFieldRows: Set<string>;
    plainAnchor: TreeAnchor | null;
    diffAnchors: { key: string; a: TreeAnchor | null; b: TreeAnchor | null } | null;
    version: number;
}

export interface TreeTarget {
    symbol?: string;
    type: 'node' | 'subtree';
    nodeId: PlanNodeId;
    // A diagram connection identifies specific occurrences. Other links
    // to the same operator still select all visible uses.
    connection?: { from: PlanNodeId; to: PlanNodeId };
}

export interface TreeRowRange {
    start: number;
    end: number;
}

export interface TreeTargetRange extends TreeRowRange {
    nodeId: PlanNodeId;
}

export interface TreeRenderState {
    // A return is scoped to the current pane and the visible jump destination.
    referenceBack: { anchor: TreeAnchor; focusKey: TreeRowKey | null; destination: TreeRowKey } | null;
    tree: PlanNode;
    ref: RuleRef;
    anchorKey: TreeAnchorKey;
    idScope: TreeIdScope;
    container: HTMLElement;
    session: TreeSession;
    pick: PlanSelection;
    showFields: boolean;
    showPinned: boolean;
    columnOffset: number;
    columnJump: HTMLButtonElement | null;
    query: string;
    rowDecorations: ReadonlyMap<string, PlanDiffRowDecoration> | null;
    availableFields: ReadonlySet<string>;
    rowModel: TreeRowModel;
    rowModelSignature: string;
    renderedStart: number;
    renderedEnd: number;
    parentByNodeId: ReadonlyMap<PlanNodeId, PlanNodeId | null> | null;
    rootEl: HTMLElement;
    rowsEl: HTMLElement;
    // Last session anchor applied/captured by this projection. A peer may have
    // advanced the shared session while this pane was hidden or inert.
    paneAnchor: TreeAnchor | null;
    // A hover may temporarily pan this pane without moving its saved anchor.
    previewScroll: { left: number; top: number } | null;
    // Focus held by the pane while its row is outside the mounted window.
    parkedFocus: { key: TreeRowKey | null; index: number } | null;
    // Last row the user pointed at or focused; carried across view switches.
    currentNodeId: PlanNodeId | null;
}

export interface TreeMaterializer {
    readonly state: TreeRenderState;
    readonly resizeObserver: ResizeObserver;
    readonly scrollListener: EventListener;
    readonly references: TreeReferenceProjection;
    clearPick(): boolean;
    visibleTargetRange(target: TreeTarget): TreeTargetRange | null;
    previewTarget(target: TreeTarget): ((commit: boolean) => void) | null;
    revealTarget(target: TreeTarget, block: TreeScrollBlock, group?: readonly TreeTarget[]): TreeTargetRange;
}

export interface TreeReferenceProjection {
    refresh(): void;
    dispose(): void;
    notify(message: string): void;
    openMenu(row: TreeNodeRow, badge: HTMLElement): void;
    closeMenu(): void;
}

export interface TreeActionContext {
    materializer: TreeMaterializer;
    state: TreeRenderState;
    ref: RuleRef;
    row: TreeRow;
    idScope: TreeIdScope;
}

// 17_tree_outline
export interface Band {
    readonly left: number;
    readonly top: number;
    readonly bottom: number;
}

// 17_tree_projection
export type RuleFeatureButtonState = boolean | 'mixed';
