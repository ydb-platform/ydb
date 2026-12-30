import { TraceDocuments, traceDataTraces } from './01_trace_document.js';
import { TraceStore } from './02_trace_store.js';
import { TraceActions } from './08_actions.js';
import { mountRuntime } from './12_runtime.js';
import { currentTraceStore, traceNodeFieldAvailableMap } from './12_trace_access.js';
import { activePinnedFieldKeys } from './12_trace_field_preferences.js';
import { requiredShellElement } from './16_html_shell.js';

/** @import { RuleHandle, RuleRef, StageId } from './types/model' */
/** @import { ViewerCommand } from './types/runtime' */

/**
 * @param {string} id
 * @returns {RuleRef}
 */
function requiredCommandRule(id) {
    if (typeof id !== 'string') throw new Error('Rule identity must be a string');
    return TraceStore.requiredLocationByHandle(currentTraceStore(), /** @type {RuleHandle} */ (id)).ref;
}

/**
 * @template {string | number} T
 * @param {unknown} value
 * @param {readonly T[]} choices
 * @returns {T}
 */
function commandChoice(value, choices) {
    for (const choice of choices) if (value === choice) return choice;
    throw new Error('Invalid command value: ' + String(value));
}

/** @type {Readonly<Record<ViewerCommand['type'], true>>} */
const commandTypes = Object.freeze({
    'toggle-stage': true, 'toggle-rule': true, 'cycle-layout': true,
    'select-traces': true, search: true, 'search-next': true,
    'diff-select': true, 'diff-clear': true, 'diff-close': true, fullscreen: true, 'plan-view': true,
    'pinned-field': true, 'field-width': true, 'field-order': true
});

/** @param {unknown} value */
function validateCommandType(value) {
    if (typeof value !== 'object' || value === null || !('type' in value) ||
            typeof value.type !== 'string' || !Object.hasOwn(commandTypes, value.type)) {
        throw new Error('Unknown viewer command');
    }
}

/** @param {ViewerCommand} command */
function executeViewerCommand(command) {
    validateCommandType(command);
    if (mountRuntime().state !== 'mounted') throw new Error('The viewer must be mounted');
    const store = currentTraceStore();
    switch (command.type) {
        case 'toggle-stage':
            TraceActions.layout.toggleStage(TraceStore.requiredStageIndex(store, /** @type {StageId} */ (command.id)));
            return;
        case 'toggle-rule': {
            const { si, gi, ri } = requiredCommandRule(command.id);
            TraceActions.layout.toggleRule(si, gi, ri);
            return;
        }
        case 'cycle-layout': TraceActions.layout.cycleGlobalState(); return;
        case 'select-traces': {
            const ids = TraceDocuments.archiveSelection()?.traceIds ?? traceDataTraces().map(trace => trace.id);
            if (!Array.isArray(command.ids) || command.ids.length === 0) {
                throw new Error('Select at least one trace identity');
            }
            const indices = Array.from(command.ids, id => {
                const index = ids.findIndex(traceId => traceId === id);
                if (index < 0) throw new Error('Unknown trace identity: ' + id);
                return index;
            });
            if (new Set(indices).size !== indices.length) throw new Error('Duplicate trace identity');
            TraceActions.trace.setActiveTraceSelection(indices);
            return;
        }
        case 'search':
            if (typeof command.query !== 'string') throw new Error('Search query must be a string');
            /** @type {HTMLInputElement} */ (requiredShellElement('search-box')).value = command.query;
            TraceActions.search.doSearch();
            return;
        case 'search-next':
            TraceActions.search.navigateSearchMatch(commandChoice(command.direction, [-1, 1]));
            return;
        case 'diff-select': {
            const { si, gi, ri } = requiredCommandRule(command.id);
            const side = commandChoice(command.side, ['a', 'b']);
            if (side === 'a') TraceActions.diff.setDiffA(si, gi, ri, undefined);
            else TraceActions.diff.setDiffB(si, gi, ri, undefined);
            return;
        }
        case 'diff-clear':
            if (!['a', 'b', 'both'].includes(command.side)) throw new Error('Invalid diff side');
            TraceActions.diff.clearDiffSelection(command.side);
            return;
        case 'diff-close': TraceActions.diff.closeDiffFull(); return;
        case 'fullscreen': {
            if (command.id === null) TraceActions.fullscreen.closeRuleFullscreen(undefined);
            else {
                const { si, gi, ri } = requiredCommandRule(command.id);
                TraceActions.fullscreen.setFullscreenRule(si, gi, ri);
            }
            return;
        }
        case 'plan-view': {
            const { si, gi, ri } = requiredCommandRule(command.id);
            TraceActions.plan.setView(si, gi, ri, commandChoice(command.mode, ['tree', 'graph', 'text']), undefined);
            return;
        }
        case 'pinned-field':
            if (!traceNodeFieldAvailableMap().has(command.key) || typeof command.visible !== 'boolean') {
                throw new Error('Invalid field visibility command');
            }
            TraceActions.detail.setPinnedFieldVisible(command.key, command.visible, undefined);
            return;
        case 'field-width':
            if (!traceNodeFieldAvailableMap().has(command.key) || !Number.isFinite(command.width)) {
                throw new Error('Invalid field width command');
            }
            TraceActions.detail.setPinnedFieldWidth(command.key, command.width, undefined);
            return;
        case 'field-order': {
            const keys = activePinnedFieldKeys();
            const from = keys.findIndex(key => key === command.key);
            if (from < 0 || !Number.isInteger(command.index) ||
                    command.index < 0 || command.index >= keys.length) {
                throw new Error('Invalid field order command');
            }
            // Drag gestures use insertion gaps; integrations use the final index.
            const gap = command.index + (from < command.index ? 1 : 0);
            TraceActions.detail.reorderPinnedField(command.key, gap, undefined);
            return;
        }
    }
}

export { executeViewerCommand };
