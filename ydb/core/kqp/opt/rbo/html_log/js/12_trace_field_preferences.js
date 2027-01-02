import { TracePayloads } from './01_trace_decode_repository.js';
import { TraceStore } from './02_trace_store.js';
import { traceBrowserStorage, traceStorageGet, traceStorageSet } from './04_core_services.js';
import {
    currentTraceStore,
    pinnedFieldSelectionKey,
    ruleState,
    stageHasRules,
    traceDefaultPinnedFieldKeys,
    traceNodeFieldAvailableMap,
    traceNodeFields,
    tracePinnedFieldPresets
} from './12_trace_access.js';
import { searchRevealsStage } from './21_runtime_search.js';

/** @import { PlanNode, TraceFieldKey } from './types/model' */
/** @import { FieldPreferencesCheckpoint, PinnedFieldAutoWidths, RuleFeature } from './types/runtime' */
/** @import { IndexedTraceFieldRow } from './types/tree' */

/* Column selection drives the pinned values and the comparison. */

const RULE_WIDTH_DEFAULT = 520;
const RULE_WIDTH_MIN = 360;
const RULE_WIDTH_MAX_ABSOLUTE = 1400;
const RULE_WIDTH_MAX_VIEWPORT_RATIO = 0.9;
const RULE_WIDTH_STORAGE_KEY = 'optimizerTraceRuleWidth';
let ruleWidthPreference = RULE_WIDTH_DEFAULT;
let emptyStagesVisible = false;

/** @returns {number} */
function preferredRuleWidth() { return ruleWidthPreference; }
/** @param {number} width */
function setPreferredRuleWidth(width) {
    if (!Number.isFinite(width)) throw new Error('Rule width must be finite');
    ruleWidthPreference = clampRuleWidthForLayout(width);
}

/**
 * @param {number} width
 * @returns {number}
 */
function clampRuleWidthForLayout(width, minimum = RULE_WIDTH_MIN) {
    return Math.max(minimum, Math.min(RULE_WIDTH_MAX_ABSOLUTE, Math.round(width)));
}
/** @returns {boolean} */
function showEmptyStages() { return emptyStagesVisible; }
/** @param {boolean} visible */
function setEmptyStagesVisible(visible) { emptyStagesVisible = visible; }

/** @type {FieldPreferencesCheckpoint & { pinnedFieldAutoWidths: PinnedFieldAutoWidths | null }} */
const fieldPreferences = {
    pinnedFieldSelections: new Map(), pinnedFieldWidths: new Map(),
    pinnedFieldAutoWidths: null
};

/**
 * @param {FieldPreferencesCheckpoint} source
 * @returns {FieldPreferencesCheckpoint}
 */
function cloneFieldPreferences(source) {
    return {
        pinnedFieldSelections: new Map([...source.pinnedFieldSelections].map(
            ([key, value]) => [key, value === null ? null : value.slice()]
        )),
        pinnedFieldWidths: new Map([...source.pinnedFieldWidths].map(
            ([key, value]) => [key, Object.assign(Object.create(null), value)]
        ))
    };
}

/** @returns {FieldPreferencesCheckpoint} */
function captureFieldPreferences() {
    return cloneFieldPreferences(fieldPreferences);
}

function resetFieldPreferences() {
    fieldPreferences.pinnedFieldSelections.clear();
    fieldPreferences.pinnedFieldWidths.clear();
    fieldPreferences.pinnedFieldAutoWidths = null;
}

/** @param {FieldPreferencesCheckpoint} checkpoint */
function restoreFieldPreferences(checkpoint) {
    const copy = cloneFieldPreferences(checkpoint);
    resetFieldPreferences();
    for (const [key, value] of copy.pinnedFieldSelections) {
        fieldPreferences.pinnedFieldSelections.set(key, value);
    }
    for (const [key, value] of copy.pinnedFieldWidths) {
        fieldPreferences.pinnedFieldWidths.set(key, value);
    }
}

const PINNED_FIELD_STORAGE_KEY = 'optimizerTracePinnedFields';
const FIELD_STORAGE_MAX_ENTRIES = 32;
const PINNED_FIELD_WIDTH_STORAGE_KEY = 'optimizerTracePinnedFieldWidths';
const PINNED_FIELD_WIDTH_DEFAULT = 72;
const PINNED_FIELD_WIDTH_MIN = 44;
const PINNED_FIELD_WIDTH_MAX = 260;
const PINNED_FIELD_WIDTH_AUTO_MAX = 180;
const PINNED_FIELD_WIDTH_TEXT_PX = 7;
const PINNED_FIELD_WIDTH_VALUE_PADDING = 18;
const PINNED_FIELD_WIDTH_HEADER_PADDING = 34;
const FIELD_STORAGE_MAX_CHARS = 256 * 1024;
const FIELD_STORAGE_MAX_KEYS_PER_SCHEMA = 10_000;

/** @returns {Storage | null} */
function pinnedFieldStorage() {
    return traceBrowserStorage('localStorage');
}

/**
 * Pinned field selections persist per field schema, not per trace index, so the
 * same kind of trace keeps its curated fields across reloads and files.
 */
/** @returns {string} */
function pinnedFieldSchemaSignature() {
    return JSON.stringify(traceNodeFields().map(field => field.key));
}

/**
 * @param {readonly TraceFieldKey[]} a
 * @param {readonly TraceFieldKey[]} b
 * @returns {boolean}
 */
function sameFieldKeySelection(a, b) {
    if (a.length !== b.length) return false;
    for (let i = 0; i < a.length; i++) {
        if (a[i] !== b[i]) return false;
    }
    return true;
}

/**
 * @template T
 * @returns {Record<string, T | undefined>}
 */
function emptyStoredFieldPreferences() {
    return /** @type {Record<string, T | undefined>} */ (Object.create(null));
}

/**
 * @param {string} storageKey
 * @returns {Record<string, unknown>}
 */
function readStoredFieldPreferenceObject(storageKey) {
    const serialized = traceStorageGet(pinnedFieldStorage(), storageKey);
    if (serialized === null || serialized.length > FIELD_STORAGE_MAX_CHARS) {
        return /** @type {Record<string, unknown>} */ (Object.create(null));
    }
    try {
        /** @type {unknown} */
        const parsed = JSON.parse(serialized);
        return typeof parsed === 'object' && parsed !== null && !Array.isArray(parsed)
            ? /** @type {Record<string, unknown>} */ (parsed)
            : /** @type {Record<string, unknown>} */ (Object.create(null));
    } catch {
        return /** @type {Record<string, unknown>} */ (Object.create(null));
    }
}

/**
 * @param {string} storageKey
 * @returns {readonly [string, unknown][]}
 */
function storedPreferenceEntries(storageKey) {
    return Object.entries(readStoredFieldPreferenceObject(storageKey)).slice(
        -FIELD_STORAGE_MAX_ENTRIES
    );
}

/**
 * @param {string} storageKey
 * @returns {Record<string, TraceFieldKey[] | undefined>}
 */
function readStoredFieldSelections(storageKey) {
    const result = emptyStoredFieldPreferences();
    for (const [signature, value] of storedPreferenceEntries(storageKey)) {
        if (!Array.isArray(value) || value.length > FIELD_STORAGE_MAX_KEYS_PER_SCHEMA ||
                value.some((key) => typeof key !== 'string')) continue;
        result[signature] = /** @type {TraceFieldKey[]} */ (value.slice());
    }
    return result;
}

/**
 * @template {object} T
 * @param {string} storageKey
 * @param {Record<string, T | undefined>} stored
 */
function persistStoredFieldPreferences(storageKey, stored) {
    // Apply the reader's limits before writing. A large schema must not make
    // every saved preference unreadable on the next visit.
    /** @type {string[]} */
    const entries = [];
    let length = 2; // JSON object braces.
    for (const [signature, value] of Object.entries(stored).reverse()) {
        if (entries.length === FIELD_STORAGE_MAX_ENTRIES) break;
        if (value === undefined || Object.keys(value).length > FIELD_STORAGE_MAX_KEYS_PER_SCHEMA) continue;
        const entry = JSON.stringify(signature) + ':' + JSON.stringify(value);
        const nextLength = length + entry.length + (entries.length ? 1 : 0);
        if (nextLength > FIELD_STORAGE_MAX_CHARS) continue;
        entries.push(entry);
        length = nextLength;
    }
    traceStorageSet(pinnedFieldStorage(), storageKey, '{' + entries.reverse().join(',') + '}');
}

/**
 * @param {string} storageKey
 * @param {readonly TraceFieldKey[] | null} keys
 */
function persistFieldSelection(storageKey, keys) {
    const signature = pinnedFieldSchemaSignature();
    const stored = readStoredFieldSelections(storageKey);
    delete stored[signature];
    if (keys !== null) stored[signature] = keys.slice();
    persistStoredFieldPreferences(storageKey, stored);
}

/** @returns {Record<string, TraceFieldKey[] | undefined>} */
function readStoredPinnedFieldSelections() {
    return readStoredFieldSelections(PINNED_FIELD_STORAGE_KEY);
}

/** @param {readonly TraceFieldKey[] | null} keys */
function persistPinnedFieldSelection(keys) {
    persistFieldSelection(PINNED_FIELD_STORAGE_KEY, keys);
}

/**
 * @param {number} width
 * @returns {number}
 */
function clampPinnedFieldWidth(width) {
    return Math.max(PINNED_FIELD_WIDTH_MIN, Math.min(PINNED_FIELD_WIDTH_MAX, Math.round(width)));
}

/** @returns {Record<string, Record<string, number> | undefined>} */
function readStoredPinnedFieldWidths() {
    const result = emptyStoredFieldPreferences();
    for (const [signature, value] of storedPreferenceEntries(PINNED_FIELD_WIDTH_STORAGE_KEY)) {
        if (typeof value !== 'object' || value === null || Array.isArray(value)) continue;
        /** @type {Record<string, number>} */
        const widths = Object.create(null);
        const entries = Object.entries(value);
        if (entries.length > FIELD_STORAGE_MAX_KEYS_PER_SCHEMA) continue;
        for (const [key, width] of entries) {
            if (typeof width === 'number' && Number.isFinite(width)) {
                widths[key] = clampPinnedFieldWidth(width);
            }
        }
        result[signature] = widths;
    }
    return result;
}

/** @param {Readonly<Record<string, number>>} widths */
function persistPinnedFieldWidths(widths) {
    const signature = pinnedFieldSchemaSignature();
    const stored = readStoredPinnedFieldWidths();
    delete stored[signature];
    /** @type {Record<string, number>} */
    const next = Object.create(null);
    const available = traceNodeFieldAvailableMap();
    for (const key of Object.keys(widths)) {
        if (!available.has(key)) continue;
        const width = clampPinnedFieldWidth(widths[key]);
        next[key] = width;
    }
    if (Object.keys(next).length > 0) stored[signature] = next;
    persistStoredFieldPreferences(PINNED_FIELD_WIDTH_STORAGE_KEY, stored);
}

function hydratePinnedFieldSelection() {
    const trace = fieldPreferences;
    const selectionKey = pinnedFieldSelectionKey();
    if (trace.pinnedFieldSelections.has(selectionKey)) return;
    const stored = readStoredPinnedFieldSelections()[pinnedFieldSchemaSignature()];
    trace.pinnedFieldSelections.set(selectionKey, stored?.slice() ?? null);
}

/** @returns {Record<string, number>} */
function hydratePinnedFieldWidths() {
    const trace = fieldPreferences;
    const selectionKey = pinnedFieldSelectionKey();
    const hydrated = trace.pinnedFieldWidths.get(selectionKey);
    if (hydrated !== undefined) return hydrated;
    const stored = readStoredPinnedFieldWidths()[pinnedFieldSchemaSignature()];
    /** @type {Record<string, number>} */
    const widths = Object.assign(Object.create(null), stored);
    trace.pinnedFieldWidths.set(selectionKey, widths);
    return widths;
}

/** @returns {TraceFieldKey[]} */
function activePinnedFieldKeys() {
    hydratePinnedFieldSelection();
    const selected = fieldPreferences.pinnedFieldSelections.get(pinnedFieldSelectionKey());
    const source = currentTraceStore().comparisonFields ? traceDefaultPinnedFieldKeys()
        : selected ?? traceDefaultPinnedFieldKeys();
    const available = traceNodeFieldAvailableMap();
    /** @type {TraceFieldKey[]} */
    const result = [];
    /** @type {Set<string>} */
    const seen = new Set();
    for (const fieldKey of source) {
        if (!available.has(fieldKey) || seen.has(fieldKey)) continue;
        seen.add(fieldKey);
        result.push(fieldKey);
    }
    return result;
}

/** @returns {Set<string>} */
function activePinnedFieldKeySet() {
    return new Set(activePinnedFieldKeys());
}

/** @returns {Record<string, number>} */
function pinnedFieldWidthMap() {
    return hydratePinnedFieldWidths();
}

/**
 * @param {string} text
 * @param {number} paddingPx
 * @returns {number}
 */
function estimatePinnedFieldTextWidth(text, paddingPx) {
    return Math.ceil(text.length * PINNED_FIELD_WIDTH_TEXT_PX + paddingPx);
}

/**
 * @param {number} width
 * @param {string} text
 * @param {number} paddingPx
 * @returns {number}
 */
function includePinnedFieldMeasuredText(width, text, paddingPx) {
    if (text.length === 0) return width;
    return Math.min(
        PINNED_FIELD_WIDTH_AUTO_MAX,
        Math.max(width, estimatePinnedFieldTextWidth(text, paddingPx))
    );
}

// Plans are immutable. Measure each once, irrespective of decode order, trace
// selection, or which columns happen to be visible when it is first rendered.
/** @type {WeakMap<PlanNode, ReadonlyMap<string, number>>} */
const planFieldWidths = new WeakMap();

/**
 * @param {PlanNode} root
 * @returns {ReadonlyMap<string, number>}
 */
function measuredPlanFieldWidths(root) {
    const cached = planFieldWidths.get(root);
    if (cached !== undefined) return cached;
    /** @type {Map<string, number>} */
    const measured = new Map();
    const stack = [root];
    for (let node = stack.pop(); node; node = stack.pop()) {
        for (const field of node.a) {
            const key = TraceStore.fieldRowKey(field);
            const width = measured.get(key) ?? 0;
            measured.set(key, includePinnedFieldMeasuredText(
                width, TraceStore.fieldRowValue(field), PINNED_FIELD_WIDTH_VALUE_PADDING
            ));
        }
        for (const child of node.c) if (!('ref' in child)) stack.push(child);
    }
    planFieldWidths.set(root, measured);
    return measured;
}

/**
 * @param {string} requestedKey
 * @returns {Readonly<Record<string, number>>}
 */
function buildPinnedFieldAutoWidths(requestedKey) {
    const store = currentTraceStore();
    /** @type {string[]} */
    const keys = activePinnedFieldKeys();
    if (requestedKey.length > 0 && !keys.includes(requestedKey)) keys.push(requestedKey);
    const signature = JSON.stringify([
        pinnedFieldSelectionKey(),
        pinnedFieldSchemaSignature(),
        TracePayloads.revision(store.payloads),
        keys
    ]);
    const trace = fieldPreferences;
    if (trace.pinnedFieldAutoWidths && trace.pinnedFieldAutoWidths.signature === signature) {
        return trace.pinnedFieldAutoWidths.widths;
    }

    /** @type {Record<string, number>} */
    const widths = Object.create(null);
    for (let i = 0; i < keys.length; i++) {
        const key = keys[i];
        widths[key] = Math.min(PINNED_FIELD_WIDTH_AUTO_MAX, Math.max(
            PINNED_FIELD_WIDTH_DEFAULT,
            estimatePinnedFieldTextWidth(
                TraceStore.nodeFieldLabel(store, /** @type {TraceFieldKey} */ (key)),
                store.comparisonFields ? 14 : PINNED_FIELD_WIDTH_HEADER_PADDING
            )
        ));
    }

    TraceStore.forEachDecodedRule(store, function(decoded) {
        if (decoded.type !== 'plan') return;
        const measured = measuredPlanFieldWidths(decoded.payload.tree);
        for (const key of keys) {
            widths[key] = Math.max(widths[key], measured.get(key) ?? 0);
        }
    });

    trace.pinnedFieldAutoWidths = { signature: signature, widths: widths };
    return widths;
}

/**
 * @param {string} key
 * @returns {number}
 */
function autoPinnedFieldWidthForKey(key) {
    if (key.length === 0) return PINNED_FIELD_WIDTH_DEFAULT;
    const widths = buildPinnedFieldAutoWidths(key);
    return Object.prototype.hasOwnProperty.call(widths, key)
        ? widths[key]
        : PINNED_FIELD_WIDTH_DEFAULT;
}

/**
 * @param {string} key
 * @returns {number | null}
 */
function pinnedFieldManualWidthForKey(key) {
    if (key.length === 0) return null;
    const map = pinnedFieldWidthMap();
    return Object.prototype.hasOwnProperty.call(map, key)
        ? clampPinnedFieldWidth(map[key])
        : null;
}

/**
 * @param {string} key
 * @returns {number}
 */
function pinnedFieldWidthForKey(key) {
    if (key.length === 0) return PINNED_FIELD_WIDTH_DEFAULT;
    const manualWidth = pinnedFieldManualWidthForKey(key);
    return manualWidth === null ? autoPinnedFieldWidthForKey(key) : manualWidth;
}

/** @returns {number} */
function activePinnedFieldWidthTotal() {
    const keys = activePinnedFieldKeys();
    let total = 0;
    for (let i = 0; i < keys.length; i++) total += pinnedFieldWidthForKey(keys[i]);
    return total;
}

/**
 * @param {string} key
 * @param {number} width
 * @returns {boolean}
 */
function setPinnedFieldWidth(key, width) {
    const available = traceNodeFieldAvailableMap();
    if (!available.has(key) || !Number.isFinite(width)) return false;
    const nextWidth = clampPinnedFieldWidth(width);
    const map = pinnedFieldWidthMap();
    const current = pinnedFieldWidthForKey(key);
    if (current === nextWidth) return false;
    if (nextWidth === autoPinnedFieldWidthForKey(key)) {
        delete map[key];
    } else {
        map[key] = nextWidth;
    }
    persistPinnedFieldWidths(map);
    return true;
}

/**
 * @param {readonly string[]} keys
 * @returns {boolean}
 */
function setPinnedFieldSelection(keys) {
    const available = traceNodeFieldAvailableMap();
    /** @type {TraceFieldKey[]} */
    const next = [];
    /** @type {Set<string>} */
    const seen = new Set();
    for (const fieldKey of keys) {
        if (!available.has(fieldKey) || seen.has(fieldKey)) continue;
        seen.add(fieldKey);
        next.push(/** @type {TraceFieldKey} */ (fieldKey));
    }
    const current = activePinnedFieldKeys();
    if (sameFieldKeySelection(next, current)) return false;

    fieldPreferences.pinnedFieldSelections.set(pinnedFieldSelectionKey(), next);
    persistPinnedFieldSelection(next);
    return true;
}

/**
 * @param {string} key
 * @param {number} dropIndex
 * @returns {boolean}
 */
function reorderPinnedField(key, dropIndex) {
    /** @type {string[]} */
    const keys = activePinnedFieldKeys().slice();
    const fromIndex = keys.indexOf(key);
    if (fromIndex === -1 || keys.length < 2) return false;

    dropIndex = Math.max(0, Math.min(keys.length, Math.round(dropIndex)));

    let insertIndex = dropIndex;
    if (fromIndex < insertIndex) insertIndex--;
    insertIndex = Math.max(0, Math.min(keys.length - 1, insertIndex));
    if (insertIndex === fromIndex) return false;

    keys.splice(fromIndex, 1);
    keys.splice(insertIndex, 0, key);
    return setPinnedFieldSelection(keys);
}

/**
 * @param {string} key
 * @param {boolean} visible
 * @returns {boolean}
 */
function setPinnedFieldVisible(key, visible) {
    const available = traceNodeFieldAvailableMap();
    if (!available.has(key)) return false;

    /** @type {string[]} */
    const next = activePinnedFieldKeys().slice();
    const index = next.indexOf(key);
    if (visible && index === -1) next.push(key);
    if (!visible && index !== -1) next.splice(index, 1);
    return setPinnedFieldSelection(next);
}

/**
 * @param {boolean} visible
 * @returns {boolean}
 */
function setAllPinnedFieldsVisible(visible) {
    if (!visible) return setPinnedFieldSelection([]);
    const fields = traceNodeFields();
    const keys = [];
    for (let i = 0; i < fields.length; i++) keys.push(fields[i].key);
    return setPinnedFieldSelection(keys);
}

/**
 * @param {string} key
 * @returns {boolean}
 */
function soloPinnedField(key) {
    return setPinnedFieldSelection([key]);
}

/**
 * @param {number} index
 * @returns {boolean}
 */
function setPinnedFieldPreset(index) {
    return setPinnedFieldSelection(tracePinnedFieldPresets()[index].keys);
}

/** @returns {boolean} */
function resetPinnedFieldsToDefault() {
    hydratePinnedFieldSelection();
    const trace = fieldPreferences;
    const selectionKey = pinnedFieldSelectionKey();
    if (trace.pinnedFieldSelections.get(selectionKey) === null) return false;
    trace.pinnedFieldSelections.set(selectionKey, null);
    persistPinnedFieldSelection(null);
    return true;
}

/* Settings > Reset all: field choices, column widths, rule width and empty
 * stages return to their defaults, in memory and in storage. */
function resetAllViewerPreferences() {
    resetPinnedFieldsToDefault();
    fieldPreferences.pinnedFieldWidths.set(pinnedFieldSelectionKey(), /** @type {Record<string, number>} */ (Object.create(null)));
    persistPinnedFieldWidths({});
    ruleWidthPreference = RULE_WIDTH_DEFAULT;
    traceStorageSet(pinnedFieldStorage(), RULE_WIDTH_STORAGE_KEY, '');
    emptyStagesVisible = false;
}

/** @returns {boolean} */
function pinnedFieldsAreDefault() {
    hydratePinnedFieldSelection();
    const trace = fieldPreferences;
    const selectionKey = pinnedFieldSelectionKey();
    return trace.pinnedFieldSelections.get(selectionKey) === null;
}

/** @returns {number} */
function pinnedFieldCount() { return activePinnedFieldKeys().length; }
/**
 * Identity of the current pinned field selection as rendered into rule trees.
 * Stored in mounted tree render signatures so lazy visibility scans re-render trees
 * whose pinned fields (and pinned-field-suppressed metadata rows) are out of date.
 */
/** @returns {string} */
function pinnedFieldRenderSignature() {
    const keys = activePinnedFieldKeys();
    const parts = [];
    for (let i = 0; i < keys.length; i++) {
        parts.push([keys[i], pinnedFieldWidthForKey(keys[i])]);
    }
    return JSON.stringify(parts);
}

// Comparisons are a producer decision. Only older traces without a contract
// use the column selection. In a combined document a third trace must never
// change the meaning of a comparison between A and B.

/**
 * @param {number} a
 * @param {number} b
 * @returns {string[]}
 */
function comparisonFieldsForStages(a, b) {
    const store = currentTraceStore();
    const keys = /** @param {number} si */ (si) => store.stages[si].sourceComparisonFields ??
        store.comparisonFields ?? activePinnedFieldKeys();
    return [...new Set([...keys(a), ...keys(b)])].sort();
}

// Only use the wire flag with the exact key set it describes. A custom
// selection can make a previously empty column useful (or vice versa).
// Reuse the immutable measurement cache without decoding offscreen plans.

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {boolean}
 */
function pinnedValuesAvailable(si, gi, ri) {
    const store = currentTraceStore();
    const rule = TraceStore.rule(store, si, gi, ri);
    if (rule.type !== 'plan' || !rule.features.fields) return false;
    const keys = activePinnedFieldKeys();
    if (!keys.length) return false;
    const defaults = TracePayloads.expectation(store.payloads, rule.payload).pinnedFieldKeys;
    if (keys.length === defaults.length && keys.every((key, index) => key === defaults[index])) {
        return rule.features.pinned;
    }
    const load = TracePayloads.load(store.payloads, rule.payload);
    if (load.state !== 'decoded') return load.state !== 'failed';
    const widths = measuredPlanFieldWidths(load.value.tree);
    return keys.some(key => (widths.get(key) ?? 0) > 0);
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {RuleFeature} feature
 * @returns {boolean}
 */
function effectiveRuleFeature(si, gi, ri, feature) {
    if (feature === 'pinned' && !pinnedValuesAvailable(si, gi, ri)) return false;
    return ruleState(si, gi, ri)[feature];
}

/**
 * @param {number} si
 * @returns {boolean}
 */
function stageVisible(si) { return showEmptyStages() || stageHasRules(si) || searchRevealsStage(si); }

/**
 * @param {number} col
 * @returns {TraceFieldKey}
 */
function tracePinnedFieldKey(col) {
    return activePinnedFieldKeys()[col];
}

/**
 * @param {number} col
 * @returns {string}
 */
function tracePinnedFieldName(col) {
    return TraceStore.nodeFieldLabel(currentTraceStore(), tracePinnedFieldKey(col));
}

/**
 * @param {PlanNode} node
 * @param {number} col
 * @returns {string}
 */
function tracePinnedFieldValue(node, col) {
    return TraceStore.pinnedFieldValue(node, tracePinnedFieldKey(col));
}

/* A node's field rows; pinned keys are left out only where the view already
 * shows them as pinned columns, so they never disappear entirely. */

/**
 * @param {PlanNode} node
 * @param {boolean} showsPinnedColumns
 * @returns {IndexedTraceFieldRow[]}
 */
function traceNodeFieldRows(node, showsPinnedColumns) {
    const store = currentTraceStore();
    const rows = TraceStore.nodeFieldRows(store, node);
    const excludeKeys = showsPinnedColumns ? activePinnedFieldKeySet() : /** @type {Set<string>} */ (new Set());
    /** @type {IndexedTraceFieldRow[]} */
    const result = [];
    for (let i = 0; i < rows.length; i++) {
        const row = rows[i];
        if (excludeKeys.has(TraceStore.fieldRowFieldKey(row))) continue;
        result.push({ ...row, metaIndex: i });
    }
    return result;
}

export {
    RULE_WIDTH_DEFAULT,
    RULE_WIDTH_MAX_ABSOLUTE,
    RULE_WIDTH_MAX_VIEWPORT_RATIO,
    RULE_WIDTH_MIN,
    RULE_WIDTH_STORAGE_KEY,
    resetAllViewerPreferences,
    activePinnedFieldKeys,
    activePinnedFieldWidthTotal,
    captureFieldPreferences,
    clampPinnedFieldWidth,
    clampRuleWidthForLayout,
    comparisonFieldsForStages,
    effectiveRuleFeature,
    pinnedFieldCount,
    pinnedFieldRenderSignature,
    pinnedFieldWidthForKey,
    pinnedFieldsAreDefault,
    pinnedValuesAvailable,
    preferredRuleWidth,
    reorderPinnedField,
    resetFieldPreferences,
    resetPinnedFieldsToDefault,
    restoreFieldPreferences,
    setAllPinnedFieldsVisible,
    setEmptyStagesVisible,
    setPinnedFieldPreset,
    setPinnedFieldVisible,
    setPinnedFieldWidth,
    setPreferredRuleWidth,
    showEmptyStages,
    soloPinnedField,
    stageVisible,
    traceNodeFieldRows,
    tracePinnedFieldKey,
    tracePinnedFieldName,
    tracePinnedFieldValue
};
