import { TraceDocuments, traceDataTraces } from './01_trace_document.js';
import { TraceStore } from './02_trace_store.js';
import { TraceState } from './03_trace_state.js';
import { traceBrowserStorage, traceStorageGet, traceStorageSet } from './04_core_services.js';
import { activeTraceRuntime, installActiveTraceRuntime } from './12_runtime.js';

/** @import { PreparedTraceDocument, TraceData, TraceFieldKey, TraceFieldPreset, TraceId } from './types/model' */
/** @import { TraceStoreSource } from './types/model' */
/** @import { ActiveTraceRuntimeState, LoadedTraceRuntimeState, MutableTraceSelection } from './types/runtime' */
/** @import { TraceIdentitySelection, TraceSelection } from './types/runtime' */

/* Stable-identity trace selection, composition, and load lifecycle. */

/**
 * @param {readonly (number | string)[]} selection
 * @param {readonly TraceData[]} [traces]
 * @returns {MutableTraceSelection}
 */
function normalizeTraceSelection(
    selection,
    traces = traceDataTraces()
) {
    /** @type {number[]} */
    const result = [];
    /** @type {Set<number>} */
    const seen = new Set();
    for (const value of selection) {
        const index = Number(value);
        if (!Number.isInteger(index) || index < 0 || index >= traces.length || seen.has(index)) {
            continue;
        }
        seen.add(index);
        result.push(index);
    }
    if (result.length === 0) {
        if (traces.length === 0) return [0];
        const current = activeTraceRuntime().selection[0];
        result.push(Math.max(0, Math.min(traces.length - 1, current)));
    }
    return [result[0], ...result.slice(1)];
}

/** @returns {MutableTraceSelection} */
function activeTraceSelection() {
    const selection = activeTraceRuntime().selection;
    return [selection[0], ...selection.slice(1)];
}

/** @returns {TraceId[]} */
function activeTraceIds() {
    return activeTraceRuntime().traceIds.slice();
}

/**
 * @param {readonly number[]} selection
 * @param {readonly TraceData[]} [traces]
 * @returns {TraceId[]}
 */
function traceIdsForSelection(
    selection,
    traces = traceDataTraces()
) {
    if (traces.length === 0) return [];
    return normalizeTraceSelection(selection, traces).map((index) => traces[index].id);
}

/**
 * @param {TraceIdentitySelection} traceIds
 * @param {readonly TraceData[]} [traces]
 * @returns {MutableTraceSelection | null}
 */
function traceSelectionForIds(
    traceIds,
    traces = traceDataTraces()
) {
    /** @type {Map<TraceId, number>} */
    const indexesById = new Map();
    traces.forEach((trace, index) => indexesById.set(trace.id, index));
    /** @type {number[]} */
    const selectedIndexes = [];
    for (const traceId of traceIds) {
        const index = indexesById.get(traceId);
        if (index === undefined || selectedIndexes.includes(index)) continue;
        selectedIndexes.push(index);
    }
    return selectedIndexes.length === 0
        ? null
        : [selectedIndexes[0], ...selectedIndexes.slice(1)];
}

/**
 * @param {readonly number[]} selection
 * @param {readonly string[]} titles
 * @returns {string}
 */
function traceSelectionTitle(selection, titles) {
    if (!titles.length) return '';
    const first = titles[selection[0]];
    if (selection.length === 1) return first;
    if (selection.length === 2) return '2 traces: ' + first + ' + ' + titles[selection[1]];
    return selection.length + ' traces: ' + first + ' + ' + (selection.length - 1) + ' more';
}

// A column preset is ordered. Identical sets in a different order are distinct.

/**
 * @param {readonly TraceData[]} traces
 * @returns {TraceFieldPreset[]}
 */
function combinedFieldPresets(traces) {
    /** @type {Map<string, { preset: TraceFieldPreset; source: string }>} */
    const choices = new Map();
    /** @type {Set<string>} */
    const names = new Set();
    /** @type {Set<string>} */
    const ambiguous = new Set();
    for (const trace of traces) {
        for (const preset of trace.pinnedFieldPresets) {
            const key = JSON.stringify(preset.keys);
            if (choices.has(key)) continue;
            choices.set(key, { preset, source: trace.title });
            if (names.has(preset.label)) ambiguous.add(preset.label);
            names.add(preset.label);
        }
    }
    return Array.from(choices.values(), ({ preset, source }) => ({
        label: ambiguous.has(preset.label) ? preset.label + ' · ' + source : preset.label,
        keys: preset.keys.slice()
    }));
}

/**
 * @param {TraceSelection} selection
 * @param {readonly TraceData[]} rawTraces
 * @returns {TraceStoreSource}
 */
function composeSelectedTraceData(selection, rawTraces) {
    if (selection.length === 1) return rawTraces[selection[0]];

    const normalized = selection.map(function(index) {
        return rawTraces[index];
    });
    /** @type {TraceStoreSource} */
    const composite = {
        stages: [],
        nodeFields: [],
        pinnedFields: [],
        ...(normalized.every(trace => trace.comparisonFields) && {
            comparisonFields: [...new Set(normalized.flatMap(trace => trace.comparisonFields ?? []))]
        }),
        pinnedFieldPresets: combinedFieldPresets(normalized)
    };
    /** @type {Set<TraceFieldKey>} */
    const fieldKeys = new Set();
    /** @type {Set<TraceFieldKey>} */
    const pinnedKeys = new Set();

    for (let ti = 0; ti < normalized.length; ti++) {
        const trace = normalized[ti];
        const traceTitle = trace.title;
        for (const field of trace.nodeFields) {
            if (fieldKeys.has(field.key)) continue;
            fieldKeys.add(field.key);
            composite.nodeFields.push({ ...field });
        }
        for (const key of trace.pinnedFields) {
            if (pinnedKeys.has(key)) continue;
            pinnedKeys.add(key);
            composite.pinnedFields.push(key);
        }
        for (let si = 0; si < trace.stages.length; si++) {
            const stage = trace.stages[si];
            composite.stages.push({
                id: stage.id,
                sourceTraceId: trace.id,
                ...(trace.comparisonFields && { sourceComparisonFields: trace.comparisonFields }),
                sourceTraceTitle: traceTitle,
                name: traceTitle + ' / ' + stage.name,
                groups: stage.groups
            });
        }
    }
    return composite;
}

/**
 * @param {PreparedTraceDocument} document
 * @param {readonly number[]} selection
 * @returns {LoadedTraceRuntimeState}
 */
function prepareTraceRuntime(document, selection) {
    const traces = document.root.traces;
    const normalizedSelection = normalizeTraceSelection(selection, traces);
    const traceIds = traceIdsForSelection(normalizedSelection, traces);
    /** @type {TraceStoreSource} */
    const trace = traces.length === 0
        ? {
            stages: [],
            nodeFields: [],
            pinnedFields: [],
            pinnedFieldPresets: []
        }
        : composeSelectedTraceData(normalizedSelection, traces);
    const store = TraceStore.create(
        trace,
        document.payloads,
        0
    );
    return {
        kind: 'loaded',
        selection: normalizedSelection,
        traceIds,
        store,
        uiState: TraceState.createInitialUiState(store)
    };
}

/** @param {LoadedTraceRuntimeState} prepared */
function installTraceRuntime(prepared) {
    installActiveTraceRuntime(prepared);
}

/** @param {ActiveTraceRuntimeState} previous */
function restoreTraceRuntime(previous) {
    installActiveTraceRuntime(previous);
}

/** @param {readonly number[]} selection */
function loadTraceData(selection) {
    installTraceRuntime(prepareTraceRuntime(TraceDocuments.current(), selection));
}

const SESSION_TRACE_IDS_KEY = 'otv_activeTraceIds';
const LEGACY_SESSION_TRACE_SELECTION_KEY = 'otv_activeTraceSelection';

/**
 * @param {string | null} serialized
 * @returns {TraceId[] | null}
 */
function parseStoredTraceIds(serialized) {
    if (serialized === null) return null;
    try {
        /** @type {unknown} */
        const parsed = JSON.parse(serialized);
        if (!Array.isArray(parsed) || parsed.some((value) => typeof value !== 'string')) {
            return null;
        }
        return /** @type {TraceId[]} */ (parsed);
    } catch {
        return null;
    }
}

/** @param {readonly number[]} selection */
function saveActiveTraceSelectionToSession(selection) {
    const traceIds = traceIdsForSelection(selection);
    traceStorageSet(
        traceBrowserStorage('sessionStorage'),
        SESSION_TRACE_IDS_KEY,
        JSON.stringify(traceIds)
    );
}

/**
 * @param {PreparedTraceDocument} document
 * @returns {MutableTraceSelection}
 */
function archiveTraceSelection(document) {
    const indexes = document.root.traces.map((_, i) => i);
    return [0, ...indexes.slice(1)];
}

function ensureActiveTraceLoaded() {
    if (activeTraceRuntime().kind === 'unloaded') {
        const storage = traceBrowserStorage('sessionStorage');
        const traces = traceDataTraces();
        if (TraceDocuments.archiveSelection()) {
            loadTraceData(archiveTraceSelection(TraceDocuments.current()));
            return;
        }
        const storedIds = parseStoredTraceIds(traceStorageGet(storage, SESSION_TRACE_IDS_KEY));
        let selection = storedIds === null
            ? activeTraceSelection()
            : traceSelectionForIds(storedIds, traces);
        if (storedIds === null) {
            const legacy = traceStorageGet(storage, LEGACY_SESSION_TRACE_SELECTION_KEY);
            if (legacy !== null) selection = normalizeTraceSelection(legacy.split(','), traces);
        }
        loadTraceData(selection ?? [0]);
        saveActiveTraceSelectionToSession(activeTraceSelection());
    }
}

export {
    archiveTraceSelection,
    activeTraceIds,
    activeTraceSelection,
    ensureActiveTraceLoaded,
    installTraceRuntime,
    loadTraceData,
    normalizeTraceSelection,
    prepareTraceRuntime,
    restoreTraceRuntime,
    saveActiveTraceSelectionToSession,
    traceSelectionForIds,
    traceSelectionTitle
};
