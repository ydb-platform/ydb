import type { ThemeFamily } from '../20_display_navigation_controls.js';
import type { PointerDragLease } from './actions';
import type { InitialInfoLink } from './details';
import type { TraceRuleLayoutInterval, TraceViewportPoint } from './layout';
import type {
    GroupId,
    PlanNodeId,
    PlanPayload,
    PlanRule,
    PreparedTraceDocument,
    RuleHandle,
    RuleLocation,
    RuleRef,
    StageId,
    TextPayload,
    TextRule,
    TraceDocument,
    TraceDocumentCheckpoint,
    TraceFieldDefinition,
    TraceFieldKey,
    TraceId,
    TracePayloadRepository,
    TraceRule,
    TraceStoreSource
} from './model';
import type { PlanViewMode } from './plans';
import type { TraceSessionSearchIntent } from './search';
import type { TraceDiffSession, TraceViewportState } from './services';

// 02_trace_store
export interface TraceStoreData extends TraceStoreSource {
    readonly payloads: TracePayloadRepository;
    traceGeneration: number;
    ruleLocations: RuleLocation[];
    ruleIndex: Map<RuleHandle, RuleLocation>;
    stageIndex: Map<StageId, number>;
    nodeFieldMap: Map<TraceFieldKey, TraceFieldDefinition>;
}

export type TracePayloadBucket = 'trees' | 'info' | 'text' | 'diff';

export type TracePayloadViewState =
    | { state: 'unavailable' | 'unrequested' | 'pending' | 'rendered' | 'empty' }
    | { state: 'failed'; error: Error };

export type DecodedTraceRule =
    | { type: 'plan'; rule: PlanRule; payload: PlanPayload }
    | { type: 'text'; rule: TextRule; payload: TextPayload };

// 03_trace_state
export type RuleFeature = 'fields' | 'pinned' | 'info';

export type FullscreenMode = 'rule' | 'diff';

export interface RuleUiState {
    readonly handle: RuleHandle;
    readonly kind: TraceRule['type'];
    open: boolean;
    fields: boolean;
    pinned: boolean;
    info: boolean;
}

export interface GroupUiState {
    readonly id: GroupId;
    rules: RuleUiState[];
}

export interface StageUiState {
    readonly id: StageId;
    open: boolean;
    groups: GroupUiState[];
}

export type FullscreenUiState =
    | { mode: null; currentRule: null }
    | { mode: FullscreenMode; currentRule: RuleRef };

export type GlobalCycleState = 0 | 1 | 2;

export interface TraceUiState {
    stages: StageUiState[];
    readonly stageIndex: Map<StageId, number>;
    readonly ruleIndex: Map<RuleHandle, RuleRef>;
    fullscreen: FullscreenUiState;
}

export interface RuleLayoutSnapshot {
    readonly handle: RuleHandle;
    readonly kind: TraceRule['type'];
    readonly open: boolean;
    readonly fields: boolean;
    readonly pinned: boolean;
    readonly info: boolean;
}

export interface GroupLayoutSnapshot {
    readonly id: GroupId;
    readonly rules: readonly RuleLayoutSnapshot[];
}

export interface StageLayoutSnapshot {
    readonly id: StageId;
    readonly open: boolean;
    readonly groups: readonly GroupLayoutSnapshot[];
}

export type TraceLayoutSnapshot = readonly StageLayoutSnapshot[];

export interface TraceTransitionSummary {
    changed: boolean;
    stages: Set<StageId>;
    rules: Set<RuleHandle>;
}

export type TraceLayoutCommand =
    | { readonly type: 'toggle-stage'; readonly stageId: StageId }
    | { readonly type: 'toggle-stage-rules'; readonly stageId: StageId }
    | { readonly type: 'toggle-rule'; readonly ruleHandle: RuleHandle }
    | { readonly type: 'open-rule-path'; readonly ruleHandle: RuleHandle }
    | { readonly type: 'apply-global-cycle-state'; readonly state: GlobalCycleState; readonly exact?: boolean };

export type TraceLocalLayoutCommand = Extract<TraceLayoutCommand, {
    readonly type:
        | 'toggle-stage'
        | 'toggle-stage-rules'
        | 'toggle-rule';
}>;

export type TraceRevealLayoutCommand = Extract<TraceLayoutCommand, {
    readonly type: 'open-rule-path';
}>;

export type TraceStableLayoutCommand = Extract<TraceLayoutCommand, {
    readonly type: 'apply-global-cycle-state';
}>;

export type TraceLayoutTransitionCommit = (change: TraceTransitionSummary) => boolean;

// 12_runtime
// The kernel owns document lifetime, not feature state or projection caches.
export type TraceSelection = readonly [number, ...number[]];

export type MutableTraceSelection = [number, ...number[]];

export type TraceIdentitySelection = readonly TraceId[];

export type ActiveTraceRuntimeState =
    | { readonly kind: 'unloaded'; readonly selection: TraceSelection;
        readonly traceIds: TraceIdentitySelection }
    | { readonly kind: 'loaded'; readonly selection: TraceSelection;
        readonly traceIds: TraceIdentitySelection; readonly store: TraceStoreData;
        readonly uiState: TraceUiState };

export type LoadedTraceRuntimeState = Extract<ActiveTraceRuntimeState, { kind: 'loaded' }>;

export type RuntimeDisposer = () => void;

export interface RuntimeDisposerOwner {
    add(disposer: RuntimeDisposer): void;
    dispose(): void;
}

export type TraceMountRuntimeState =
    | { readonly state: 'idle' }
    | { readonly state: 'waiting-dom'; readonly cancelDomReady: RuntimeDisposer }
    | { readonly state: 'mounted'; readonly listeners: RuntimeDisposerOwner };

// 12_runtime_jobs
export type RenderFrameDiscardReason = 'cancelled' | 'reset' | 'stale';

export interface RenderFrameWorkOptions {
    readonly onDiscard?: (reason: RenderFrameDiscardReason) => void;
}

export interface RenderFrameJob {
    readonly key: string;
    traceGeneration: number;
    run: () => void;
    onDiscard: ((reason: RenderFrameDiscardReason) => void) | null;
    state: 'queued' | 'running' | 'finished' | 'discarded';
}

export interface FrameSlotOptions {
    readonly onDiscard?: () => void;
    readonly requeueAfterReset?: boolean;
}

export interface FrameSlot {
    readonly pending: () => boolean;
    readonly schedule: (run: () => void) => void;
    readonly cancel: () => void;
}

// 12_trace_field_preferences
export interface PinnedFieldAutoWidths {
    readonly signature: string;
    readonly widths: Readonly<Record<string, number>>;
}

export interface FieldPreferencesCheckpoint {
    readonly pinnedFieldSelections: Map<string, readonly TraceFieldKey[] | null>;
    readonly pinnedFieldWidths: Map<string, Record<string, number>>;
}

// 12_view_sessions
export type ViewSessionFactory<T extends object> = () => T;

export interface ViewSessionScopePolicy<T extends object> {
    clone(value: T): T;
    reconcileDocument?(value: T, columnsOnly: boolean): T;
    // Where something was looked at (cameras, scroll, expansion), cleared by
    // Settings > Reset view. Rule-scoped sessions always are.
    positional?: boolean;
}

export interface ViewSessionScope<T extends object, K> {
    get(key: K): T | null;
    getOrCreate(key: K, create: ViewSessionFactory<T>): T;
    set(key: K, value: T): void;
    remove(key: K): void;
}

export interface ViewSessionIdentityIndex {
    readonly traces: ReadonlySet<TraceId>;
    readonly ruleKinds: ReadonlyMap<RuleHandle, TraceRule['type']>;
}

export type ScopeToken = object;

export type SessionBucket = Record<string, object | undefined>;

export type ViewSessionState = Map<ScopeToken, SessionBucket>;

export interface ErasedScopePolicy {
    clone(value: object): object;
    reconcileDocument?(value: object, columnsOnly: boolean): object;
    positional?: boolean;
}

// 20_display_navigation_controls
export interface LayoutTransitionDisplayOptions {
    readonly deferDiffMoveArrows?: boolean;
}

export type ThemeFamilyId = ThemeFamily['id'];

export type ThemeName = ThemeFamily['light'] | ThemeFamily['dark'];

export type ThemeSelection = ThemeFamilyId | ThemeName;

// 25_rule_resize_drag
export interface RuleResizeLogicalAnchor extends RuleRef, TraceViewportPoint {}

export interface RuleResizeAnchorContext {
    readonly traceEl: HTMLElement;
    readonly cell: HTMLElement;
    readonly ref: RuleRef;
    readonly interval: TraceRuleLayoutInterval;
}

export interface RuleResizeTarget extends RuleResizeAnchorContext {
    readonly handle: HTMLElement;
}

export interface RuleResizeDrag extends RuleResizeTarget, PointerDragLease {
    readonly pointerId: number;
    readonly startX: number;
    readonly startWidth: number;
    pendingWidth: number;
    readonly anchorClientLeft: number;
    readonly guideEl: HTMLDivElement;
    readonly guideLabelEl: HTMLSpanElement;
    readonly guideTop: number;
    readonly guideHeight: number;
}

export interface RuleResizeRuntimeState {
    ruleResizeDrag: RuleResizeDrag | null;
}

// 27_initial_views
export interface InitialFocus { node: PlanNodeId; symbol: string | undefined }

export interface InitialView {
    readonly tiles: RuleRef[];
    readonly change: number | undefined;
    readonly links: ReadonlyMap<RuleRef, InitialInfoLink>;
    readonly focus: ReadonlyMap<RuleRef, InitialFocus>;
    readonly modes: ReadonlyMap<RuleRef, PlanViewMode>;
    readonly info: boolean | undefined;
    readonly infoHeight: number | undefined;
    readonly columns: number | undefined;
    readonly pair: readonly [RuleRef, RuleRef] | null;
}

// 27_runtime_reset
export interface TraceSession {
    readonly initialFocus?: RuleRef;
    readonly initialChange?: number | undefined;
    readonly layout: TraceLayoutSnapshot;
    readonly viewport: TraceViewportState;
    readonly search: TraceSessionSearchIntent | null;
    readonly diff: TraceDiffSession | null;
}

export type TraceRenderMode = 'reset-scroll' | 'restore-session';

export interface TraceDocumentStateCheckpoint {
    readonly preferences: ReturnType<typeof import('../12_trace_field_preferences.js').captureFieldPreferences>;
    readonly viewSessions: ReturnType<typeof import('../12_view_sessions.js').ViewSessionStore.checkpoint>;
}

// 27_trace_reload
export interface PreparedTraceReload {
    readonly previousDocument: TraceDocumentCheckpoint;
    readonly previousRuntime: ActiveTraceRuntimeState;
    readonly replacementDocument: PreparedTraceDocument;
    readonly replacementRuntime: LoadedTraceRuntimeState;
    readonly replacementSelection: MutableTraceSelection;
    readonly mount: TraceMountRuntimeState;
    readonly preserveState: boolean;
}

export type TraceReloadStatePolicy = 'preserve' | 'reset';

export interface TraceReloadOptions {
    readonly state?: TraceReloadStatePolicy;
}

// 27_viewer_commands
// Integration speaks in stable identities and semantic commands. DOM events,
// positional coordinates, and partial lifecycle operations stay internal.
export type ViewerCommand =
    | { readonly type: 'toggle-stage'; readonly id: string }
    | { readonly type: 'toggle-rule'; readonly id: string }
    | { readonly type: 'cycle-layout' }
    | { readonly type: 'select-traces'; readonly ids: readonly string[] }
    | { readonly type: 'search'; readonly query: string }
    | { readonly type: 'search-next'; readonly direction: -1 | 1 }
    | { readonly type: 'diff-select'; readonly side: 'a' | 'b'; readonly id: string }
    | { readonly type: 'diff-clear'; readonly side: 'a' | 'b' | 'both' }
    | { readonly type: 'diff-close' }
    | { readonly type: 'fullscreen'; readonly id: string | null }
    | { readonly type: 'plan-view'; readonly id: string; readonly mode: 'tree' | 'graph' | 'text' }
    | { readonly type: 'pinned-field'; readonly key: string; readonly visible: boolean }
    | { readonly type: 'field-width'; readonly key: string; readonly width: number }
    | { readonly type: 'field-order'; readonly key: string; readonly index: number };

// 28_bootstrap
export interface OptimizerTraceViewerApi {
    execute(command: ViewerCommand): void;
    selectedTraceIds(): readonly string[];
    destroy(): void;
    getTraceData(): TraceDocument;
    mount(): OptimizerTraceViewerApi;
    reload(data: unknown, options?: TraceReloadOptions): void;
}
