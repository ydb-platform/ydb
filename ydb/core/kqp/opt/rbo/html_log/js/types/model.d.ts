import type { TraceWorkerPort } from './services';

// 01_plan_graph
export interface PlanReferenceSite {
    readonly parentId: PlanNodeId;
    readonly childIndex: number;
}

export interface PlanGraphIndex {
    readonly nodes: ReadonlyMap<PlanNodeId, PlanNode>;
    readonly parents: ReadonlyMap<PlanNodeId, PlanNodeId | null>;
    readonly shared: ReadonlyMap<PlanNodeId, number>;
    readonly uses: ReadonlyMap<PlanNodeId, number>;
    readonly references: ReadonlyMap<PlanNodeId, readonly PlanReferenceSite[]>;
}

// 01_trace_data
declare const traceStableIdBrand: unique symbol;

export type TraceStableId<Name extends string> = string & {
    readonly [traceStableIdBrand]: Name;
};

export type TraceId = TraceStableId<'trace'>;

export type StageId = TraceStableId<'stage'>;

export type GroupId = TraceStableId<'group'>;

export type RuleHandle = TraceStableId<'rule'>;

export type PayloadBlockId = TraceStableId<'payload'>;

export type PlanNodeId = TraceStableId<'plan-node'>;

export type InfoGraphNodeId = TraceStableId<'info-graph-node'>;

export type TraceFieldKey = TraceStableId<'field'>;

export interface TracePayloadEnvelope {
    readonly compression: 'brotli';
    readonly encoding: 'base64url';
    readonly rawBytes: number;
    readonly body: string;
}

export interface InfoGraphTarget {
    type: 'node' | 'subtree';
    nodeId: PlanNodeId;
}

export interface InfoGraphTargetOwner {
    targets?: InfoGraphTarget[];
    primaryTarget?: InfoGraphTarget;
}

export interface WireInfoWidgetBase extends InfoGraphTargetOwner {
    title: string;
}

export interface WireInfoTextWidget extends WireInfoWidgetBase {
    type: 'text';
    text: string;
    wrap?: false;
    lineNumbers?: true;
}

export interface WireInfoTableWidget extends WireInfoWidgetBase {
    type: 'table';
    rows: [string, string][];
    monospace?: { key?: true; value?: true };
}

export interface WireInfoListWidget extends WireInfoWidgetBase {
    type: 'list';
    ordered?: true;
    items: Array<{ text: string; detail?: string }>;
    monospace?: { text?: true; detail?: true };
}

export type InfoWarningSeverity = 'warning' | 'error' | 'info';

export interface WireInfoWarningWidget extends WireInfoWidgetBase {
    type: 'warning';
    severity: InfoWarningSeverity;
    message: string;
    details: string;
}

export interface WireInfoGraphNode extends InfoGraphTargetOwner {
    id: InfoGraphNodeId;
    title: string;
    text?: string;
}

export interface InfoGraphEdge extends InfoGraphTargetOwner {
    id: string;
    from: InfoGraphNodeId;
    to: InfoGraphNodeId;
    label?: string;
    text?: string;
}

export interface InfoHyperedge extends Omit<InfoGraphEdge, 'from' | 'to'> {
    left: InfoGraphNodeId[];
    right: InfoGraphNodeId[];
}

export interface WireInfoHypergraphWidget extends WireInfoWidgetBase {
    type: 'hypergraph';
    nodes: WireInfoGraphNode[];
    edges: InfoHyperedge[];
}

export interface InfoGraphLayout {
    rankdir: 'TB' | 'BT' | 'LR' | 'RL';
    ranksep?: number;
    nodesep?: number;
}

export interface WireInfoGraphWidget extends WireInfoWidgetBase {
    type: 'graph';
    graph: {
        comparisonKey?: string;
        layout: InfoGraphLayout;
        directed?: false;
        nodes: WireInfoGraphNode[];
        edges: InfoGraphEdge[];
    };
    monospace?: { node?: true; edge?: true };
}

export interface WireInfoSwitcherOption {
    title: string;
    widgets: WireInfoWidget[];
}

export interface WireInfoSwitcherWidget extends WireInfoWidgetBase {
    type: 'switcher';
    options: [WireInfoSwitcherOption, ...WireInfoSwitcherOption[]];
}

export type WireInfoWidget =
    | WireInfoTextWidget
    | WireInfoTableWidget
    | WireInfoListWidget
    | WireInfoWarningWidget
    | WireInfoGraphWidget
    | WireInfoHypergraphWidget
    | WireInfoSwitcherWidget;

export interface WireInfoTab extends InfoGraphTargetOwner {
    title: string;
    widgets: WireInfoWidget[];
}

export interface WireInfoPanel {
    tabs: WireInfoTab[];
}

// Exact text ranges refer back to a producer symbol. Never infer navigation
// from a label that merely resembles an identifier.
export interface PlanSymbol {
    id: string;
    name: string;
    detail: string;
    definition?: PlanNodeId;
}

export interface SymbolUse {
    start: number;
    end: number;
    symbol: PlanSymbol;
}

export interface InfoSymbolSection extends InfoGraphTargetOwner {
    type: 'symbols';
    title: string;
    headers: string[];
    rows: PlanSymbol[];
}

export interface WirePlanField {
    note?: string;
    uses?: SymbolUse[];
    key: TraceFieldKey;
    value: string;
    details?: WireInfoWidget[];
}

export interface PlanReference {
    ref: PlanNodeId;
}

export interface WirePlanNode {
    uses?: SymbolUse[];
    id: PlanNodeId;
    // Decoder-owned provenance; omitted producer IDs are local addresses only.
    generatedId?: true;
    op: string;
    color?: 'blue' | 'teal' | 'violet' | 'amber' | 'rose';
    overviewLabel?: string;
    label: string;
    fields: WirePlanField[];
    children: Array<WirePlanNode | PlanReference>;
    // Labels belong to parent input occurrences, including repeated references.
    inputLabels?: string[];
}

export interface WirePlanPayload {
    symbols?: InfoSymbolSection;
    tree: WirePlanNode;
    text?: string;
    infoPanel?: WireInfoPanel;
}

export interface WireTextPayload {
    language?: 'sql';
    text: string;
    tree?: never;
    infoPanel?: WireInfoPanel;
}

export type WireTilePayload = WirePlanPayload | WireTextPayload;

export interface InfoTextSection extends InfoGraphTargetOwner {
    type: 'text';
    title: string;
    content: string;
    wrap: boolean;
    lineNumbers: boolean;
}

export interface InfoTableSection extends InfoGraphTargetOwner {
    type: 'table';
    title: string;
    rows: [string, string][];
    monospace?: { key?: true; value?: true };
}

export interface InfoListSection extends InfoGraphTargetOwner {
    type: 'list';
    title: string;
    ordered: boolean;
    items: Array<{ text: string; detail: string }>;
    monospace?: { text?: true; detail?: true };
}

export interface InfoWarningSection extends InfoGraphTargetOwner {
    type: 'warning';
    title: string;
    severity: InfoWarningSeverity;
    message: string;
    details: string;
}

export interface InfoGraphNode extends InfoGraphTargetOwner {
    id: InfoGraphNodeId;
    label: string;
    text?: string;
}

export interface InfoGraphSection extends InfoGraphTargetOwner {
    type: 'graphModel';
    comparisonKey?: string;
    title: string;
    layout: InfoGraphLayout;
    directed?: false;
    nodes: InfoGraphNode[];
    edges: InfoGraphEdge[];
    monospace?: { node?: true; edge?: true };
}

export interface InfoSwitcherOption {
    title: string;
    widgets: InfoSection[];
}

export interface InfoSwitcherSection extends InfoGraphTargetOwner {
    type: 'switcher';
    title: string;
    options: [InfoSwitcherOption, ...InfoSwitcherOption[]];
}

export type InfoSection =
    | InfoTextSection
    | InfoTableSection
    | InfoSymbolSection
    | InfoListSection
    | InfoWarningSection
    | InfoGraphSection
    | WireInfoHypergraphWidget
    | InfoSwitcherSection;

export interface InfoTab extends InfoGraphTargetOwner {
    type: 'tab';
    title: string;
    hoverMode: 'preview';
    sections: InfoSection[];
}

export interface TraceFieldRow {
    uses?: SymbolUse[];
    key: string;
    value: string;
    fieldKey?: string;
    details?: InfoSection[];
}

export interface PlanFieldRow extends TraceFieldRow {
    note?: string;
    key: TraceFieldKey;
}

export interface PlanNode {
    uses?: SymbolUse[];
    id: PlanNodeId;
    generatedId?: true;
    op: string;
    color?: WirePlanNode['color'];
    overviewLabel?: WirePlanNode['overviewLabel'];
    l: string;
    a: PlanFieldRow[];
    c: Array<PlanNode | PlanReference>;
    inputLabels?: string[];
}

export interface PlanPayload {
    type: 'plan';
    tree: PlanNode;
    text?: string;
    info: InfoTab[];
}

export interface TextPayload {
    language?: 'sql';
    type: 'text';
    text: string;
    tree?: never;
    info: InfoTab[];
}

export type ProjectedTilePayload = PlanPayload | TextPayload;

export type PayloadLoad<TPayload extends ProjectedTilePayload> =
    | { readonly state: 'unloaded' }
    | { readonly state: 'loading'; readonly promise: Promise<TPayload> }
    | { readonly state: 'decoded'; readonly value: TPayload }
    | { readonly state: 'failed'; readonly error: Error };

export type StartedTracePayloadLoad<TPayload extends ProjectedTilePayload> = Exclude<
    PayloadLoad<TPayload>,
    { state: 'unloaded' }
>;

export interface TracePayloadBlock<TPayload extends ProjectedTilePayload> {
    readonly id: PayloadBlockId;
    readonly kind: TPayload['type'];
    readonly envelope: TracePayloadEnvelope;
    readonly rawBytes: number;
}

export type AnyTracePayloadBlock =
    | TracePayloadBlock<PlanPayload>
    | TracePayloadBlock<TextPayload>;

export type StartedAnyTracePayloadLoad =
    | StartedTracePayloadLoad<PlanPayload>
    | StartedTracePayloadLoad<TextPayload>;

export interface PlanRuleFeatures {
    tree: true;
    fields: boolean;
    pinned: boolean;
    info: boolean;
    infoCollapsed?: true;
    text: boolean;
    diff: true;
}

export interface TextRuleFeatures {
    tree: false;
    fields: false;
    pinned: false;
    info: boolean;
    text: true;
    diff: false;
}

export interface RuleRef {
    readonly si: number;
    readonly gi: number;
    readonly ri: number;
}

export interface TraceRuleBase {
    handle: RuleHandle;
    title: string;
    stageOrdinal: number;
}

export interface PlanRule extends TraceRuleBase {
    type: 'plan';
    series?: string;
    nodeCount: number;
    features: PlanRuleFeatures;
    payload: TracePayloadBlock<PlanPayload>;
}

export interface TextRule extends TraceRuleBase {
    type: 'text';
    features: TextRuleFeatures;
    payload: TracePayloadBlock<TextPayload>;
}

export type TraceRule = PlanRule | TextRule;

export interface TraceGroup {
    id: GroupId;
    name: string;
    rules: TraceRule[];
}

export interface TraceStage {
    // Set on composed selections. Producer IDs are local to the source trace.
    readonly sourceTraceId?: TraceId;
    readonly sourceComparisonFields?: TraceFieldKey[];
    readonly sourceTraceTitle?: string;
    id: StageId;
    name: string;
    groups: TraceGroup[];
}

export interface TraceFieldDefinition {
    inlineDiff?: true;
    key: TraceFieldKey;
    label: string;
}

export interface TraceFieldPreset {
    label: string;
    keys: TraceFieldKey[];
}

declare const tracePayloadRepositoryBrand: unique symbol;

export interface TracePayloadRepository {
    readonly [tracePayloadRepositoryBrand]: true;
}

export interface TraceStoreSource {
    stages: TraceStage[];
    nodeFields: TraceFieldDefinition[];
    pinnedFields: TraceFieldKey[];
    comparisonFields?: TraceFieldKey[];
    pinnedFieldPresets: TraceFieldPreset[];
}

export interface TraceData extends TraceStoreSource {
    // Older v3 documents may supply these. Preserve them on replay only.
    diffFieldPresets: TraceFieldPreset[];
    id: TraceId;
    title: string;
}

export interface TraceDocument {
    schemaVersion: 3;
    complete: boolean;
    traces: TraceData[];
}

export interface RuleLocation {
    readonly rule: TraceRule;
    readonly ref: RuleRef;
    readonly navigationIndex: number;
}

export interface WireTraceMetadata {
    id: TraceId;
    name: string;
    fieldDefinitions: TraceFieldDefinition[];
    pinnedFields: TraceFieldKey[];
    comparisonFields?: TraceFieldKey[];
    pinnedFieldPresets: TraceFieldPreset[];
    diffFieldPresets: TraceFieldPreset[];
}

export interface WireTraceRecord {
    type: 'trace';
    trace: WireTraceMetadata;
}

export interface WireStageRecord {
    type: 'stage';
    traceId: TraceId;
    stage: { id: StageId; name: string };
}

export interface WireGroupRecord {
    type: 'group';
    stageId: StageId;
    group: { id: GroupId; name: string };
}

export interface WireTileRecordBase {
    groupId: GroupId;
    tile: {
        id: RuleHandle;
        title: string;
        features: { fields: boolean; pinned: boolean; info: boolean; infoCollapsed?: true; text?: true };
    };
}

export interface WirePlanTileRecord extends WireTileRecordBase {
    type: 'tile';
    tile: WireTileRecordBase['tile'] & { type: 'tree'; nodeCount: number; series?: string };
}

export interface WireTextTileRecord extends WireTileRecordBase {
    type: 'tile';
    tile: WireTileRecordBase['tile'] & { type: 'text' };
}

export type WireTileRecord = WirePlanTileRecord | WireTextTileRecord;

export interface WireCompleteRecord {
    type: 'complete';
}

export type WireNonTileRecord =
    | WireTraceRecord
    | WireStageRecord
    | WireGroupRecord
    | WireCompleteRecord;

export interface WireNonTileBlock {
    schemaVersion: number;
    sequence: number;
    record: WireNonTileRecord;
}

export interface WireTileBlock {
    schemaVersion: number;
    sequence: number;
    record: WireTileRecord;
    payload: TracePayloadEnvelope;
    columnNames?: number | { ids: TracePayloadEnvelope; explain: TracePayloadEnvelope };
}

export type WireTraceBlock = WireNonTileBlock | WireTileBlock;

export type PortableDecoderFactory = (imports: object) => object;

export interface TraceBrotliDecoder {
    usePortableDecoder(factory: PortableDecoderFactory): void;
    decodeWithLimit(input: Uint8Array, maximumOutputBytes: number): Uint8Array;
    setWasmBase64(value: string): void;
    workerSource: string;
    wasmBase64: string;
}

// 01_trace_decode
export interface TracePayloadExpectation {
    readonly bindingMode?: 0 | 1 | 2 | undefined;
    readonly projectedBytes?: number | undefined;
    readonly kind: ProjectedTilePayload['type'];
    readonly nodeCount: number | null;
    readonly fields: boolean;
    readonly pinned: boolean;
    readonly info: boolean;
    readonly text?: boolean;
    readonly pinnedFieldKeys: readonly TraceFieldKey[];
}

export type PayloadObject = Record<string, unknown>;

export interface PayloadFacts {
    nodes: number;
    fields: number;
    widgets: number;
    collectionItems: number;
    targets: number;
    hasFields: boolean;
    hasPinnedValues: boolean;
    hasInfo: boolean;
}

export interface PendingTarget {
    readonly target: InfoGraphTarget;
    readonly label: string;
}

export interface PendingNode {
    readonly raw: PayloadObject;
    readonly node: WirePlanNode;
    readonly depth: number;
    readonly label: string;
}

// 01_trace_decode_repository
export interface TracePayloadRepositoryEntry {
    requestId: number;
    load: PayloadLoad<ProjectedTilePayload>;
    readonly expectation: TracePayloadExpectation;
}

export interface TracePayloadRepositoryState {
    entries: Map<AnyTracePayloadBlock, TracePayloadRepositoryEntry>;
    retainedRawBytes: number;
    byteLimit: number;
    revision: number;
    nextRequestId: number;
    slots: TracePayloadWorkerSlot[];
    queue: TracePayloadDecodeJob[];
}

export interface TracePayloadWorkerRequest {
    requestId: number;
    payload: TracePayloadEnvelope;
}

export interface TracePayloadDecodeJobBase {
    repository: TracePayloadRepository;
    requestId: number;
    reject(cause: unknown): void;
}

export interface TracePlanPayloadDecodeJob extends TracePayloadDecodeJobBase {
    kind: 'plan';
    block: TracePayloadBlock<PlanPayload>;
    resolve(value: PlanPayload): void;
}

export interface TraceTextPayloadDecodeJob extends TracePayloadDecodeJobBase {
    kind: 'text';
    block: TracePayloadBlock<TextPayload>;
    resolve(value: TextPayload): void;
}

export type TracePayloadDecodeJob = TracePlanPayloadDecodeJob | TraceTextPayloadDecodeJob;

export interface TracePayloadWorkerSlot {
    worker: TraceWorkerPort;
    job: TracePayloadDecodeJob | null;
}

// 01_trace_document
export type ColumnNameMode = 'ids' | 'explain' | 'debug';

export interface PreparedTraceDocument {
    readonly root: TraceDocument;
    readonly payloads: TracePayloadRepository;
}

export type TraceDocumentCheckpoint =
    | { readonly state: 'loaded'; readonly document: PreparedTraceDocument }
    | { readonly state: 'failed'; readonly error: unknown };

export type WireObject = Record<string, unknown>;

export interface WireCollectionBudget {
    remaining: number;
}

export type EmbeddedTraceDataOwner = { readonly state: 'unloaded' } | TraceDocumentCheckpoint;

export interface TraceStageReplayLocation {
    trace: TraceData;
    stage: TraceStage;
    si: number;
    nextRuleOrdinal: number;
}

export interface TraceGroupReplayLocation {
    stage: TraceStageReplayLocation;
    group: TraceGroup;
    gi: number;
}

export interface TraceReplayState {
    scope: string;
    root: TraceDocument;
    payloads: TracePayloadRepository;
    traces: Map<TraceId, TraceData>;
    stages: Map<StageId, TraceStageReplayLocation>;
    groups: Map<GroupId, TraceGroupReplayLocation>;
    rules: Set<RuleHandle>;
    rawPayloadBytes: number;
    nextSequence: number;
    completed: boolean;
}

// An archive contains independent, possibly still streaming schema-v3 documents.
export interface ArchiveView {
    readonly indexes: readonly number[];
    readonly errors: readonly string[];
    readonly hasPartialEntry: boolean;
}
