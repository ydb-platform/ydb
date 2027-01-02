import type { PlanNodeId, RuleRef } from './model';
import type { TreeIdScope } from './tree';

// 13_layout_model
export interface TraceLayoutRange {
    readonly left: number;
    readonly right: number;
}

export interface TraceLayoutPosition {
    readonly globalLeft: number;
    readonly gapAfter: number;
}

export interface TraceRuleLayoutItemInput extends RuleRef {
    readonly kind: 'rule';
    readonly key: string;
    readonly width: number;
}

export type TraceRuleLayoutItem = TraceRuleLayoutItemInput & TraceLayoutPosition;

export type TraceLayoutItem = TraceRuleLayoutItem;

export interface TraceLayoutRow {
    readonly globalLeft: number;
    width: number;
    readonly items: TraceLayoutItem[];
}

export interface TraceRuleLayoutInterval extends RuleRef {
    readonly left: number;
    readonly right: number;
    readonly width: number;
}

export interface TraceHiddenStageLayout {
    readonly hidden: true;
    readonly si: number;
    readonly open: false;
    readonly left: number;
    readonly width: 0;
    readonly row: null;
}

export interface TraceCollapsedStageLayout {
    readonly hidden: false;
    readonly si: number;
    readonly open: false;
    readonly left: number;
    readonly width: number;
    readonly row: null;
}

export interface TraceExpandedStageLayout {
    readonly hidden: false;
    readonly si: number;
    readonly open: true;
    readonly left: number;
    readonly width: number;
    readonly row: TraceLayoutRow | null;
}

export type TraceVisibleStageLayout = TraceCollapsedStageLayout | TraceExpandedStageLayout;

export type TraceStageLayout = TraceHiddenStageLayout | TraceVisibleStageLayout;

export interface TraceLayoutModel {
    readonly stages: readonly TraceStageLayout[];
    readonly visibleStages: readonly TraceVisibleStageLayout[];
    readonly rules: ReadonlyMap<string, TraceRuleLayoutInterval>;
    readonly paddingLeft: number;
    readonly paddingRight: number;
    readonly totalWidth: number;
}

export interface StageHeaderMeasurements {
    readonly generation: number;
    readonly signature: string;
    readonly widths: Map<number, number>;
}

// 14_projection_state
export type DiffSelectionSide = 'a' | 'b';

export type RuleDomScope = TreeIdScope;

export interface VirtualSpacerRun {
    readonly kind: 'spacer';
    readonly width: number;
    readonly signature: 'spacer';
}

export interface VirtualRuleRun {
    readonly kind: 'rule';
    readonly item: TraceRuleLayoutItem;
    readonly width: number;
    readonly marginRight: number;
    readonly signature: string;
}

export type VirtualRowRun = VirtualSpacerRun | VirtualRuleRun;

export interface RulePaneScrollPosition {
    readonly fieldKey?: string;
    readonly left: number;
    readonly top: number;
    readonly selection?: {
        readonly index: number;
        readonly targets: string | null;
        readonly graphLeft: number;
        readonly graphTop: number;
    };
}

// The same rule can appear inline, in fullscreen, and on both sides of
// a comparison. Tab IDs already include the scope and the tab key.
export type RulePaneScrollSession = Map<string, RulePaneScrollPosition>;

export type TraceScrollIntent = 'position' | 'refresh' | 'input';

export interface VirtualRowsRefreshOptions {
    readonly desiredScrollLeft?: number;
}

export interface StageViewportRange extends TraceLayoutRange {
    readonly width: number;
}

export interface StageShellSpacerRun {
    readonly kind: 'spacer';
    readonly width: number;
}

export interface StageShellStageRun {
    readonly kind: 'stage';
    readonly si: number;
    readonly width: number;
    readonly open: boolean;
    readonly signature: string;
}

export type StageShellRun = StageShellSpacerRun | StageShellStageRun;

export interface StageProjectionCandidate {
    readonly stage: TraceVisibleStageLayout;
    forced: boolean;
    distance: number;
}

export interface VirtualProjection {
    readonly stages: readonly TraceVisibleStageLayout[];
    readonly stageKeys: Set<number>;
    readonly ruleKeys: Set<string>;
    readonly row: VirtualRowProjection;
}

export interface VirtualRowProjection {
    readonly range: TraceLayoutRange;
    readonly forcedRules: readonly TraceRuleLayoutInterval[];
}

export interface TraceScrollWidthCache {
    readonly target: HTMLElement;
    readonly traceCanvasDomGeneration: number;
    readonly clientWidth: number;
    readonly scrollWidth: number;
}

export interface VirtualRefreshStamp {
    readonly scrollLeft: number;
}

export interface VirtualizationRuntimeState {
    traceLayoutModel: TraceLayoutModel | null;
    virtualRange: TraceLayoutRange;
    mountedStageKeys: Set<number>;
    mountedRuleKeys: Set<string>;
    lastTraceViewportInteractionAt: number;
    traceCanvasDomGeneration: number;
    traceScrollWidthCache: TraceScrollWidthCache | null;
    lastVirtualRefresh: VirtualRefreshStamp | null;
}

// 15_trace_viewport_anchor
export interface TraceAnchorGeometry extends TraceLayoutRange {
    readonly width: number;
}

export interface TraceStageAnchorRef {
    readonly kind: 'stage';
    readonly si: number;
}

export interface TraceRuleAnchorRef extends RuleRef {
    readonly kind: 'rule';
}

export type TraceAnchorRef = TraceStageAnchorRef | TraceRuleAnchorRef;

export type TraceStageAnchorInterval = TraceStageAnchorRef & TraceAnchorGeometry;

export type TraceRuleAnchorInterval = TraceRuleAnchorRef & TraceAnchorGeometry;

export type TraceAnchorInterval =
    | TraceStageAnchorInterval
    | TraceRuleAnchorInterval;

export interface TraceViewportPoint {
    readonly pointRatio: number;
    readonly viewportX: number;
}

export type TraceStageViewportAnchor = TraceStageAnchorRef & TraceViewportPoint;

export type TraceRuleViewportAnchor = TraceRuleAnchorRef & TraceViewportPoint;

export type TraceViewportAnchor =
    | TraceStageViewportAnchor
    | TraceRuleViewportAnchor;

export type TraceAnchorCandidate = TraceAnchorInterval & {
    readonly priority: 1 | 2 | 3;
};

export interface RuleViewportAnchor extends RuleRef, TraceViewportPoint {}

export interface ActiveDiffRules {
    readonly a: RuleRef;
    readonly b: RuleRef;
}

export interface DiffCenterPlacement {
    readonly trace: HTMLElement;
    readonly model: TraceLayoutModel;
    readonly viewport: number;
    readonly target: number;
    readonly a: TraceRuleAnchorInterval;
    readonly b: TraceRuleAnchorInterval;
}

// 16_search_markup
export type SearchTargetContext =
    | { readonly type: 'stage'; readonly si: number }
    | ({ readonly type: 'rule'; readonly nodeId?: PlanNodeId } & RuleRef);

export type SearchTargetIdentity = SearchTargetContext & {
    readonly field: string;
};

export interface TraceSearchMarkupApi {
    contextTargetId(field: string, context: SearchTargetContext): string;
    highlight(text: string, query: string, field: string, targetId: string,
        decoration?: SearchTextDecoration | null, aliasTargetId?: string, focus?: number,
        syntax?: readonly SearchTextDecoration[]): string;
    revealWindow(target: string, occurrence: number, query: string): HTMLElement | null;
    renderedMatchId(targetId: string, occurrence: number): string;
    renderedTargetId(source: SearchTargetIdentity): string;
}

export interface SearchTextDecoration {
    readonly start: number;
    readonly end: number;
    readonly className: string;
    readonly definition?: PlanNodeId;
    readonly symbol?: string;
    readonly title?: string;
}

// 26_scroll_state
export type TraceScrollDirection = -1 | 0 | 1;

export type TraceWheelAxis = 'horizontal' | 'vertical';

export interface TraceWheelGesture {
    readonly axis: TraceWheelAxis;
    readonly target: HTMLElement;
    readonly coarse: boolean;
    readonly deltaMode: number;
    readonly shiftKey: boolean;
    readonly lastEventTime: number;
}

export interface TraceWheelRuntimeState {
    gesture: TraceWheelGesture | null;
    remaining: number;
    lastFrameTime: number | null;
    lastEventTime: number | null;
    burst: number;
    direction: TraceScrollDirection;
    // Unsnapped timeline position written by wheel input; survives resets.
    preciseScrollLeft: number | null;
}

export interface TraceScrollbarElements {
    readonly traceEl: HTMLElement;
    readonly bar: HTMLDivElement;
    readonly thumb: HTMLDivElement;
    readonly scrollTo: (scrollLeft: number) => boolean;
}

export interface TraceScrollbarGeometry {
    readonly clientWidth: number;
    readonly trackLeft: number;
    readonly maxScroll: number;
    readonly scrollable: boolean;
    readonly thumbTravel: number;
    readonly thumbWidth: number;
}

export interface TraceScrollbarGestureBase {
    readonly elements: TraceScrollbarElements;
    readonly pointerId: number;
}

export interface TraceScrollbarDragGesture extends TraceScrollbarGestureBase {
    readonly kind: 'drag';
    readonly grabOffset: number;
    readonly maxScroll: number;
    readonly thumbTravel: number;
    readonly trackLeft: number;
}

export interface TraceScrollbarTrackGesture extends TraceScrollbarGestureBase {
    readonly kind: 'track';
    readonly direction: -1 | 1;
    readonly distance: number;
    readonly maxScroll: number;
    readonly pageScroll: number;
    readonly targetScrollLeft: number;
    lastFrameTime: number | null;
}

export type TraceScrollbarGesture =
    | TraceScrollbarDragGesture
    | TraceScrollbarTrackGesture;

export interface TraceScrollbarRuntimeState {
    elements: TraceScrollbarElements | null;
    geometry: TraceScrollbarGeometry | null;
    pendingActive: boolean;
    activityTimer: ReturnType<typeof setTimeout> | null;
    gesture: TraceScrollbarGesture | null;
}

export interface TraceScrollingRuntimeState {
    readonly wheel: TraceWheelRuntimeState;
    readonly scrollbar: TraceScrollbarRuntimeState;
}

// 26_trace_wheel
export interface LegacyWheelEvent extends WheelEvent {
    readonly wheelDelta?: number;
}

export interface NestedWheelScrollInfo {
    readonly scrollable: boolean;
    readonly canMove: boolean;
}
