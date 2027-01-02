import type { PlanNodeId, RuleRef } from './model';
import type { TraceLocalLayoutCommand, TraceRevealLayoutCommand, TraceStableLayoutCommand } from './runtime';

// 06_syntax
export interface SyntaxRange {
    start: number;
    end: number;
    className: string;
    definition?: PlanNodeId;
    symbol?: string;
    title?: string;
}

// 07_layout_command_port
export type TraceLayoutTransaction =
    | readonly ['local', TraceLocalLayoutCommand]
    | readonly ['reveal', TraceRevealLayoutCommand]
    | readonly ['stable', TraceStableLayoutCommand];

export interface TraceLayoutTransactionAdapter {
    local(command: TraceLocalLayoutCommand): boolean;
    reveal(command: TraceRevealLayoutCommand): boolean;
    stable(command: TraceStableLayoutCommand): boolean;
}

// 08_action_00_context
export type TraceActionEvent = Event | null | undefined;

// 08_action_20_detail
export type CopyRuleFeedbackState = 'pending' | 'copied' | 'error';

export type PinnedFieldFeedbackFeature = 'fields' | 'pinned';

// 11_action_contracts
export type TraceActionCoordinate = number | undefined;

// 11_action_drags
export interface PinnedFieldResizeDrag extends PointerDragLease {
    readonly handle: HTMLElement;
    readonly key: string;
    readonly index: number;
    readonly pointerId: number;
    readonly startX: number;
    readonly startWidth: number;
    currentWidth: number;
}

export interface PinnedFieldReorderDrag extends PointerDragLease {
    readonly cell: HTMLElement;
    readonly header: HTMLElement;
    readonly key: string;
    readonly pointerId: number;
    readonly startX: number;
    readonly startY: number;
    readonly startIndex: number;
    dropIndex: number;
    active: boolean;
}

export interface InfoPanelDrag extends PointerDragLease {
    readonly resizer: HTMLElement;
    readonly panel: HTMLElement;
    readonly ref: RuleRef;
    readonly pointerId: number;
    readonly startY: number;
    readonly startH: number;
    readonly maxH: number;
    readonly startHeightStyle: string;
    readonly startMaxHeightStyle: string;
}

export interface ActionEventRuntimeState {
    pinnedFieldResizeDrag: PinnedFieldResizeDrag | null;
    pinnedFieldReorderDrag: PinnedFieldReorderDrag | null;
    infoPanelDrag: InfoPanelDrag | null;
}

// 11_action_hover
export interface CollapsedLabelLens {
    readonly overlay: HTMLDivElement;
    readonly element: HTMLDivElement;
    readonly label: HTMLSpanElement;
}

export interface DelayedInfoTargetHover {
    readonly host: Element;
    timer: ReturnType<typeof setTimeout>;
}

// 11_action_router
export type EventBindingMethod = 'addEventListener' | 'removeEventListener';

// 11_pointer_drag
export interface PointerDragLease {
    readonly release: () => void;
}

export type PointerDragKind = 'rule-resize' | 'pinned-resize' | 'pinned-reorder' | 'info-resize';
