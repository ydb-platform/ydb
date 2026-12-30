import { TRACE_LIMITS, TRACE_SCHEMA_VERSION } from './01_trace_data.js';
import { TracePayloads } from './01_trace_decode_repository.js';

/** @import { ArchiveView, ColumnNameMode, EmbeddedTraceDataOwner, GroupId, PayloadBlockId } from './types/model' */
/** @import { PreparedTraceDocument, RuleHandle, StageId, TraceData, TraceDocument } from './types/model' */
/** @import { TraceDocumentCheckpoint, TraceFieldDefinition, TraceFieldKey, TraceFieldPreset } from './types/model' */
/** @import { TraceGroup, TraceGroupReplayLocation, TraceId, TracePayloadEnvelope } from './types/model' */
/** @import { TracePayloadRepository, TraceReplayState, TraceRule, TraceStableId, TraceStage } from './types/model' */
/** @import { TraceStageReplayLocation, WireCollectionBudget, WireGroupRecord } from './types/model' */
/** @import { WireNonTileRecord, WireObject, WireStageRecord, WireTileRecord, WireTraceBlock } from './types/model' */
/** @import { WireTraceRecord } from './types/model' */

/* Schema-v3 replay and atomic trace-document ownership. */

/* Opaque owner snapshot: an unreadable embedded document is not a previous document. */

const TraceDocuments = (function() {

/** @type {EmbeddedTraceDataOwner} */
let embeddedTraceDataOwner = { state: 'unloaded' };
/** @type {WeakSet<PreparedTraceDocument>} */
const preparedTraceDocuments = new WeakSet();

/** @type {ColumnNameMode} */
let columnNameMode = 'ids';
/** @type {WeakSet<TraceRule>} */
const namedRules = new WeakSet();
/** @type {WeakMap<PreparedTraceDocument, (mode: ColumnNameMode) => PreparedTraceDocument>} */
const columnSources = new WeakMap();

const BASE64URL_ALPHABET = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_';

/**
 * @param {string} label
 * @param {string} expected
 * @returns {never}
 */
function wireError(label, expected) {
    throw new Error('Invalid ' + label + ': expected ' + expected);
}

/**
 * @param {unknown} value
 * @param {string} label
 * @returns {WireObject}
 */
function wireObject(value, label) {
    if (typeof value !== 'object' || value === null || Array.isArray(value)) {
        return wireError(label, 'an object');
    }
    const descriptors = /** @type {Record<PropertyKey, PropertyDescriptor>} */ (/** @type {unknown} */ (Object.getOwnPropertyDescriptors(value)));
    const copy = /** @type {WireObject} */ (Object.create(null));
    for (const key of Reflect.ownKeys(descriptors)) {
        const descriptor = descriptors[key];
        if (typeof key !== 'string' || !descriptor.enumerable ||
                !Object.prototype.hasOwnProperty.call(descriptor, 'value') ||
                descriptor.value === undefined) {
            return wireError(label, 'a plain JSON data object');
        }
        copy[key] = descriptor.value;
    }
    return copy;
}

/**
 * @param {WireObject} value
 * @param {string} label
 * @param {readonly string[]} allowed
 */
function wireExactKeys(value, label, allowed) {
    for (const key of Object.keys(value)) {
        if (!allowed.includes(key)) {
            throw new Error('Invalid ' + label + ': unknown property ' + key);
        }
    }
}

/**
 * @param {unknown} value
 * @param {string} label
 * @param {number} [maximum]
 * @returns {readonly unknown[]}
 */
function wireArray(
    value,
    label,
    maximum = TRACE_LIMITS.collectionItems
) {
    if (!Array.isArray(value)) return wireError(label, 'an array');
    const descriptors = /** @type {Record<PropertyKey, PropertyDescriptor>} */ (/** @type {unknown} */ (Object.getOwnPropertyDescriptors(value)));
    const lengthDescriptor = descriptors.length;
    if (!Object.prototype.hasOwnProperty.call(lengthDescriptor, 'value') ||
            !Number.isSafeInteger(lengthDescriptor.value) || lengthDescriptor.value < 0) {
        return wireError(label, 'a plain JSON data array');
    }
    const length = /** @type {number} */ (lengthDescriptor.value);
    if (length > maximum) {
        throw new Error('Invalid ' + label + ': collection limit exceeded');
    }
    /** @type {Array<unknown>} */
    const copy = new Array(length);
    let itemCount = 0;
    for (const key of Reflect.ownKeys(descriptors)) {
        if (key === 'length') continue;
        const descriptor = descriptors[key];
        const index = typeof key === 'string' ? Number(key) : -1;
        if (!Number.isSafeInteger(index) || index < 0 || index >= length ||
                String(index) !== key || !descriptor.enumerable ||
                !Object.prototype.hasOwnProperty.call(descriptor, 'value') ||
                descriptor.value === undefined) {
            return wireError(label, 'a plain JSON data array');
        }
        copy[index] = descriptor.value;
        itemCount++;
    }
    if (itemCount !== length) return wireError(label, 'a dense JSON data array');
    return copy;
}

/**
 * @param {unknown} value
 * @param {string} label
 * @param {number} maximum
 * @returns {string}
 */
function wireStringWithLimit(value, label, maximum) {
    if (typeof value !== 'string') return wireError(label, 'a string');
    if (value.length > maximum) {
        throw new Error('Invalid ' + label + ': string limit exceeded');
    }
    return value;
}

/**
 * @param {unknown} value
 * @param {string} label
 * @returns {string}
 */
function wireString(value, label) {
    return wireStringWithLimit(value, label, TRACE_LIMITS.stringChars);
}

/**
 * @param {unknown} value
 * @param {string} label
 * @returns {boolean}
 */
function wireBoolean(value, label) {
    return typeof value === 'boolean' ? value : wireError(label, 'a boolean');
}

/**
 * @param {unknown} value
 * @param {string} label
 * @param {number} minimum
 * @returns {number}
 */
function wireInteger(value, label, minimum) {
    if (!Number.isSafeInteger(value) || (/** @type {number} */ (value)) < minimum) {
        return wireError(label, 'an integer greater than or equal to ' + minimum);
    }
    return /** @type {number} */ (value);
}

/**
 * @template {string} Name
 * @param {unknown} value
 * @param {string} label
 * @returns {TraceStableId<Name>}
 */
function wireId(value, label) {
    const id = wireString(value, label);
    if (id.length === 0) return wireError(label, 'a non-empty stable identity');
    return /** @type {TraceStableId<Name>} */ (id);
}

/**
 * @param {unknown} value
 * @param {string} label
 * @returns {TraceFieldKey}
 */
function wireFieldKey(value, label) {
    const key = wireString(value, label);
    if (key.length === 0) return wireError(label, 'a non-empty field identity');
    return /** @type {TraceFieldKey} */ (key);
}

/**
 * @param {readonly TraceFieldKey[]} keys
 * @param {string} label
 * @param {ReadonlySet<TraceFieldKey>} [declared]
 */
function requireUniqueFieldKeys(keys, label, declared) {
    /** @type {Set<TraceFieldKey>} */
    const seen = new Set();
    for (const key of keys) {
        if (seen.has(key)) throw new Error('Invalid ' + label + ': duplicate field key ' + key);
        if (declared && !declared.has(key)) {
            throw new Error('Invalid ' + label + ': undeclared field key ' + key);
        }
        seen.add(key);
    }
}

/**
 * @param {unknown} value
 * @param {string} label
 * @param {WireCollectionBudget} budget
 * @returns {readonly unknown[]}
 */
function consumeWireItems(value, label, budget) {
    const items = wireArray(value, label);
    if (items.length > budget.remaining) {
        throw new Error('Invalid ' + label + ': aggregate collection limit exceeded');
    }
    budget.remaining -= items.length;
    return items;
}

/**
 * @param {unknown} value
 * @param {string} label
 * @param {WireCollectionBudget} budget
 * @returns {TraceFieldKey[]}
 */
function wireFieldKeys(value, label, budget) {
    return consumeWireItems(value, label, budget).map(function(item, index) {
        return wireFieldKey(item, label + '[' + index + ']');
    });
}

/**
 * @param {unknown} value
 * @param {WireCollectionBudget} budget
 * @returns {TraceFieldDefinition[]}
 */
function wireFieldDefinitions(value, budget) {
    return consumeWireItems(value, 'trace.fieldDefinitions', budget).map(
        function(item, index) {
        const field = wireObject(item, 'trace.fieldDefinitions[' + index + ']');
        wireExactKeys(field, 'trace.fieldDefinitions[' + index + ']', ['key', 'label', 'inlineDiff']);
        if (field.inlineDiff !== undefined && field.inlineDiff !== true) return wireError('field.inlineDiff', 'true');
        return {
            key: wireFieldKey(field.key, 'field definition key'),
            label: wireString(field.label, 'field definition label'),
            ...(field.inlineDiff === true && { inlineDiff: /** @type {const} */ (true) })
        };
        }
    );
}

/**
 * @param {unknown} value
 * @param {string} label
 * @param {WireCollectionBudget} budget
 * @returns {TraceFieldPreset[]}
 */
function wireFieldPresets(value, label, budget) {
    return consumeWireItems(value, label, budget).map(function(item, index) {
        const preset = wireObject(item, label + '[' + index + ']');
        wireExactKeys(preset, label + '[' + index + ']', ['label', 'keys']);
        return {
            label: wireString(preset.label, 'field preset label'),
            keys: wireFieldKeys(preset.keys, 'field preset keys', budget)
        };
    });
}

/**
 * @param {WireObject} value
 * @returns {WireTraceRecord}
 */
function wireTraceRecord(value) {
    wireExactKeys(value, 'trace record', ['type', 'trace']);
    const trace = wireObject(value.trace, 'trace record');
    wireExactKeys(trace, 'trace metadata', [
        'id',
        'name',
        'fieldDefinitions',
        'pinnedFields',
        'comparisonFields',
        'pinnedFieldPresets',
        'diffFieldPresets'
    ]);
    /** @type {WireCollectionBudget} */
    const budget = { remaining: TRACE_LIMITS.collectionItems };
    const fieldDefinitions = wireFieldDefinitions(trace.fieldDefinitions, budget);
    const declaredFields = new Set(fieldDefinitions.map(function(field) { return field.key; }));
    if (declaredFields.size !== fieldDefinitions.length) {
        throw new Error('Invalid trace.fieldDefinitions: duplicate field key');
    }
    const pinnedFields = wireFieldKeys(
        trace.pinnedFields,
        'trace.pinnedFields',
        budget
    );
    const comparisonFields = trace.comparisonFields === undefined ? undefined
        : wireFieldKeys(trace.comparisonFields, 'trace.comparisonFields', budget);
    if (comparisonFields) {
        requireUniqueFieldKeys(comparisonFields, 'trace.comparisonFields', declaredFields);
    }
    const pinnedFieldPresets = wireFieldPresets(
        trace.pinnedFieldPresets,
        'trace.pinnedFieldPresets',
        budget
    );
    const diffFieldPresets = wireFieldPresets(
        trace.diffFieldPresets,
        'trace.diffFieldPresets',
        budget
    );
    requireUniqueFieldKeys(pinnedFields, 'trace.pinnedFields', declaredFields);
    for (let i = 0; i < pinnedFieldPresets.length; i++) {
        requireUniqueFieldKeys(
            pinnedFieldPresets[i].keys,
            'trace.pinnedFieldPresets[' + i + '].keys',
            declaredFields
        );
    }
    for (let i = 0; i < diffFieldPresets.length; i++) {
        requireUniqueFieldKeys(
            diffFieldPresets[i].keys,
            'trace.diffFieldPresets[' + i + '].keys',
            declaredFields
        );
    }
    return {
        type: 'trace',
        trace: {
            id: /** @type {TraceStableId<'trace'>} */ (wireId(trace.id, 'trace id')),
            name: wireString(trace.name, 'trace name'),
            fieldDefinitions,
            pinnedFields,
            ...(comparisonFields && { comparisonFields }),
            pinnedFieldPresets,
            diffFieldPresets
        }
    };
}

/**
 * @param {WireObject} value
 * @returns {WireStageRecord}
 */
function wireStageRecord(value) {
    wireExactKeys(value, 'stage record', ['type', 'traceId', 'stage']);
    const stage = wireObject(value.stage, 'stage record');
    wireExactKeys(stage, 'stage', ['id', 'name']);
    return {
        type: 'stage',
        traceId: /** @type {TraceStableId<'trace'>} */ (wireId(value.traceId, 'stage traceId')),
        stage: {
            id: /** @type {TraceStableId<'stage'>} */ (wireId(stage.id, 'stage id')),
            name: wireString(stage.name, 'stage name')
        }
    };
}

/**
 * @param {WireObject} value
 * @returns {WireGroupRecord}
 */
function wireGroupRecord(value) {
    wireExactKeys(value, 'group record', ['type', 'stageId', 'group']);
    const group = wireObject(value.group, 'group record');
    wireExactKeys(group, 'group', ['id', 'name']);
    return {
        type: 'group',
        stageId: /** @type {TraceStableId<'stage'>} */ (wireId(value.stageId, 'group stageId')),
        group: {
            id: /** @type {TraceStableId<'group'>} */ (wireId(group.id, 'group id')),
            name: wireString(group.name, 'group name')
        }
    };
}

/**
 * @param {WireObject} value
 * @returns {WireTileRecord}
 */
function wireTileRecord(value) {
    wireExactKeys(value, 'tile record', ['type', 'groupId', 'tile']);
    const tile = wireObject(value.tile, 'tile record');
    const features = wireObject(tile.features, 'tile features');
    wireExactKeys(features, 'tile features', ['fields', 'pinned', 'info', 'infoCollapsed', 'text']);
    if (features.infoCollapsed !== undefined &&
            (features.infoCollapsed !== true || features.info !== true || tile.type !== 'tree')) {
        return wireError('tile features.infoCollapsed', 'true on a plan with details');
    }
    if (features.text !== undefined && features.text !== true) {
        return wireError('tile features.text', 'true when a text representation is present');
    }
    const base = {
        id: /** @type {TraceStableId<'rule'>} */ (wireId(tile.id, 'tile id')),
        title: wireString(tile.title, 'tile title'),
        features: {
            fields: wireBoolean(features.fields, 'tile features.fields'),
            pinned: wireBoolean(features.pinned, 'tile features.pinned'),
            info: wireBoolean(features.info, 'tile features.info'),
            ...(features.infoCollapsed === true && { infoCollapsed: /** @type {const} */ (true) }),
            ...(features.text === true ? { text: /** @type {const} */ (true) } : {})
        }
    };
    const groupId = /** @type {TraceStableId<'group'>} */ (wireId(value.groupId, 'tile groupId'));
    const type = wireString(tile.type, 'tile type');
    if (type === 'text') {
        wireExactKeys(tile, 'text tile', ['id', 'title', 'features', 'type']);
        if (base.features.fields || base.features.pinned) {
            throw new Error('Invalid text tile features: fields and pinned must be false');
        }
        return { type: 'tile', groupId, tile: { ...base, type: 'text' } };
    }
    if (type === 'tree') {
        wireExactKeys(tile, 'tree tile', [
            'id', 'title', 'features', 'type', 'nodeCount', 'series'
        ]);
        const nodeCount = wireInteger(tile.nodeCount, 'tile nodeCount', 1);
        if (nodeCount > TRACE_LIMITS.treeNodes) {
            throw new Error('Invalid tile nodeCount: tree node limit exceeded');
        }
        return {
            type: 'tile',
            groupId,
            tile: {
                ...base,
                type: 'tree',
                ...(tile.series !== undefined && { series: /** @type {TraceStableId<'series'>} */ (wireId(tile.series, 'plan series')) }),
                nodeCount
            }
        };
    }
    return wireError('tile type', '"tree" or "text"');
}

/**
 * @param {unknown} value
 * @returns {TracePayloadEnvelope}
 */
function wirePayloadEnvelope(value) {
    const payload = wireObject(value, 'tile payload');
    wireExactKeys(payload, 'tile payload', [
        'compression', 'encoding', 'rawBytes', 'body'
    ]);
    if (payload.compression !== 'brotli') {
        return wireError('payload compression', '"brotli"');
    }
    if (payload.encoding !== 'base64url') {
        return wireError('payload encoding', '"base64url"');
    }
    const body = wireStringWithLimit(
        payload.body,
        'payload body',
        Math.ceil(TRACE_LIMITS.compressedBytes * 4 / 3) + 4
    );
    if (body.length === 0 || body.length % 4 === 1 || !/^[A-Za-z0-9_-]+$/.test(body)) {
        throw new Error('Invalid payload body: expected canonical base64url');
    }
    const trailingValue = BASE64URL_ALPHABET.indexOf(body[body.length - 1]);
    if (body.length % 4 === 2 && (trailingValue & 15) !== 0 ||
            body.length % 4 === 3 && (trailingValue & 3) !== 0) {
        throw new Error('Invalid payload body: non-canonical trailing bits');
    }
    return {
        compression: 'brotli',
        encoding: 'base64url',
        rawBytes: wireInteger(payload.rawBytes, 'payload rawBytes', 1),
        body
    };
}

/**
 * @param {unknown} value
 * @param {number} index
 * @returns {WireTraceBlock}
 */
function validateWireBlock(value, index) {
    const label = 'trace block ' + (index + 1);
    const block = wireObject(value, label);
    wireExactKeys(block, label, ['schemaVersion', 'sequence', 'record', 'payload', 'columnNames']);
    const schemaVersion = wireInteger(block.schemaVersion, label + ' schemaVersion', 0);
    const sequence = wireInteger(block.sequence, label + ' sequence', 1);
    const rawRecord = wireObject(block.record, label + ' record');
    const type = wireString(rawRecord.type, label + ' record type');
    if (schemaVersion !== TRACE_SCHEMA_VERSION) {
        throw new Error('Only optimizer trace schema version 3 is supported');
    }
    if (type !== 'tile' && Object.hasOwn(block, 'columnNames')) return wireError(label, 'column names on a tree tile');
    switch (type) {
        case 'trace':
            if (Object.hasOwn(block, 'payload')) return wireError(label, 'no trace payload');
            return { schemaVersion, sequence, record: wireTraceRecord(rawRecord) };
        case 'stage':
            if (Object.hasOwn(block, 'payload')) return wireError(label, 'no stage payload');
            return { schemaVersion, sequence, record: wireStageRecord(rawRecord) };
        case 'group':
            if (Object.hasOwn(block, 'payload')) return wireError(label, 'no group payload');
            return { schemaVersion, sequence, record: wireGroupRecord(rawRecord) };
        case 'tile': {
            const record = wireTileRecord(rawRecord);
            const payload = wirePayloadEnvelope(block.payload);
            if (!Object.hasOwn(block, 'columnNames')) return { schemaVersion, sequence, record, payload };
            if (record.tile.type !== 'tree') return wireError(label, 'column names on a tree tile');
            if (typeof block.columnNames === 'number') {
                const budget = wireInteger(block.columnNames, 'expanded text bytes', 1);
                if (budget > TRACE_LIMITS.decodedBlockBytes) throw new Error('Expanded text exceeds the tile byte limit');
                return { schemaVersion, sequence, record, payload, columnNames: budget };
            }
            const names = wireObject(block.columnNames, 'column names');
            wireExactKeys(names, 'column names', ['ids', 'explain']);
            return { schemaVersion, sequence, record, payload, columnNames: {
                ids: wirePayloadEnvelope(names.ids), explain: wirePayloadEnvelope(names.explain)
            } };
        }
        case 'complete':
            wireExactKeys(rawRecord, 'completion record', ['type']);
            if (Object.hasOwn(block, 'payload')) return wireError(label, 'no completion payload');
            return { schemaVersion, sequence, record: { type: 'complete' } };
        default:
            return wireError(label + ' record type', 'a schema-v3 record type');
    }
}

/**
 * @template TKey
 * @template TValue
 * @param {Map<TKey, TValue>} values
 * @param {TKey} key
 * @param {string} label
 * @returns {TValue}
 */
function requiredReplayParent(values, key, label) {
    const value = values.get(key);
    if (value === undefined) throw new Error('Missing trace ' + label + ' parent');
    return value;
}

/** @returns {TraceReplayState} */
function createTraceReplayState(scope = '') {
    const payloads = TracePayloads.create();
    return {
        scope,
        root: {
            schemaVersion: TRACE_SCHEMA_VERSION,
            complete: false,
            traces: []
        },
        payloads,
        traces: /** @type {Map<TraceId, TraceData>} */ (new Map()),
        stages: /** @type {Map<StageId, TraceStageReplayLocation>} */ (new Map()),
        groups: /** @type {Map<GroupId, TraceGroupReplayLocation>} */ (new Map()),
        rules: /** @type {Set<RuleHandle>} */ (new Set()),
        rawPayloadBytes: 0,
        nextSequence: 1,
        completed: false
    };
}

/**
 * @template TKey
 * @template TValue
 * @param {Map<TKey, TValue>} values
 * @param {TKey} key
 * @param {TValue} value
 * @param {string} label
 */
function addReplayIdentity(values, key, value, label) {
    if (values.has(key)) throw new Error('Duplicate trace ' + label + ' identity');
    values.set(key, value);
}

/**
 * @param {TraceReplayState} state
 * @param {WireNonTileRecord} record
 */
function replayNonTileRecord(state, record) {
    switch (record.type) {
        case 'trace': {
            const raw = record.trace;
            /** @type {TraceData} */
            const trace = {
                id: /** @type {TraceId} */ ((state.scope + raw.id)),
                title: raw.name,
                stages: [],
                nodeFields: raw.fieldDefinitions,
                pinnedFields: raw.pinnedFields,
                ...(raw.comparisonFields && { comparisonFields: raw.comparisonFields }),
                pinnedFieldPresets: raw.pinnedFieldPresets,
                diffFieldPresets: raw.diffFieldPresets
            };
            addReplayIdentity(state.traces, raw.id, trace, 'trace');
            state.root.traces.push(trace);
            return;
        }
        case 'stage': {
            if (state.stages.size >= TRACE_LIMITS.stages) {
                throw new Error('Trace document stage limit exceeded');
            }
            const trace = requiredReplayParent(state.traces, record.traceId, 'stage');
            const si = trace.stages.length;
            /** @type {TraceStage} */
            const stage = {
                id: /** @type {StageId} */ ((state.scope + record.stage.id)),
                name: record.stage.name,
                groups: []
            };
            trace.stages.push(stage);
            addReplayIdentity(
                state.stages,
                record.stage.id,
                { trace, stage, si, nextRuleOrdinal: 0 },
                'stage'
            );
            return;
        }
        case 'group': {
            if (state.groups.size >= TRACE_LIMITS.groups) {
                throw new Error('Trace document group limit exceeded');
            }
            const stage = requiredReplayParent(state.stages, record.stageId, 'group');
            const gi = stage.stage.groups.length;
            /** @type {TraceGroup} */
            const group = {
                id: /** @type {GroupId} */ ((state.scope + record.group.id)),
                name: record.group.name,
                rules: []
            };
            stage.stage.groups.push(group);
            addReplayIdentity(
                state.groups,
                record.group.id,
                { stage, group, gi },
                'group'
            );
            return;
        }
        case 'complete':
            state.completed = true;
    }
}

/**
 * @param {TraceReplayState} state
 * @param {WireTileRecord} record
 * @param {PayloadBlockId} blockId
 * @param {TracePayloadEnvelope} envelope
 * @param {0 | 1 | 2} [bindingMode]
 * @param {number} [projectedBytes]
 * @returns {TraceRule}
 */
function replayTileRecord(state, record, blockId, envelope, bindingMode, projectedBytes) {
    const group = requiredReplayParent(state.groups, record.groupId, 'tile');
    const raw = record.tile;
    if (state.rules.has(raw.id)) throw new Error('Duplicate trace rule identity');
    state.rules.add(raw.id);
    const stageOrdinal = group.stage.nextRuleOrdinal++;
    /** @type {TraceRule} */
    let rule;
    if (raw.type === 'text') {
        rule = {
            handle: /** @type {RuleHandle} */ ((state.scope + raw.id)),
            title: raw.title,
            stageOrdinal,
            type: 'text',
            features: {
                tree: false,
                fields: false,
                pinned: false,
                info: raw.features.info,
                text: true,
                diff: false
            },
            payload: TracePayloads.createBlock(
                state.payloads,
                blockId,
                envelope,
                {
                    kind: 'text',
                    nodeCount: null,
                    fields: false,
                    pinned: false,
                    info: raw.features.info,
                    pinnedFieldKeys: group.stage.trace.pinnedFields
                }
            )
        };
    } else {
        rule = {
            handle: /** @type {RuleHandle} */ ((state.scope + raw.id)),
            title: raw.title,
            stageOrdinal,
            type: 'plan',
            ...(raw.series !== undefined && { series: raw.series }),
            nodeCount: raw.nodeCount,
            features: {
                tree: true,
                fields: raw.features.fields,
                pinned: raw.features.pinned,
                info: raw.features.info,
                ...(raw.features.infoCollapsed && { infoCollapsed: true }),
                text: raw.features.text === true,
                diff: true
            },
            payload: TracePayloads.createBlock(
                state.payloads,
                blockId,
                envelope,
                {
                    kind: 'plan',
                    bindingMode, projectedBytes,
                    text: raw.features.text === true,
                    nodeCount: raw.nodeCount,
                    fields: raw.features.fields,
                    pinned: raw.features.pinned,
                    info: raw.features.info,
                    pinnedFieldKeys: group.stage.trace.pinnedFields
                }
            )
        };
    }
    group.group.rules.push(rule);
    return rule;
}

/**
 * @param {TraceReplayState} state
 * @param {WireTraceBlock} block
 * @param {ColumnNameMode} mode
 */
function replayTraceBlock(state, block, mode) {
    if (block.schemaVersion !== TRACE_SCHEMA_VERSION) {
        throw new Error('Only optimizer trace schema version 3 is supported');
    }
    const sequence = block.sequence;
    if (sequence !== state.nextSequence || state.completed) {
        throw new Error('Trace block sequence is missing, duplicate, or out of order');
    }
    if ('payload' in block) {
        const projectedBytes = typeof block.columnNames === 'number' ? block.columnNames : undefined;
        const variants = typeof block.columnNames === 'object' ? block.columnNames : undefined;
        const payload = variants && mode !== 'debug' ? variants[mode] : block.payload;
        let rawBytes = projectedBytes ?? 0;
        for (const candidate of variants ? [block.payload, variants.ids, variants.explain] : [payload]) {
            if (candidate.rawBytes > TRACE_LIMITS.decodedBlockBytes ||
                    Math.floor(candidate.body.length * 6 / 8) > TRACE_LIMITS.compressedBytes) {
                throw new Error('Trace block payload exceeds its byte limit');
            }
            rawBytes = Math.max(rawBytes, candidate.rawBytes);
        }
        if (state.rawPayloadBytes + rawBytes >
                TRACE_LIMITS.documentRawPayloadBytes) {
            throw new Error('Trace document raw payload byte limit exceeded');
        }
        const rule = replayTileRecord(
            state,
            block.record,
            /** @type {PayloadBlockId} */ ((state.scope + sequence)),
            payload,
            projectedBytes ? (/** @type {const} */ ({ debug: 0, ids: 1, explain: 2 }))[mode] : undefined,
            projectedBytes
        );
        if (block.columnNames) namedRules.add(rule);
        state.rawPayloadBytes += rawBytes;
    } else {
        replayNonTileRecord(state, block.record);
    }
    state.nextSequence++;
}

/**
 * @param {TraceReplayState} state
 * @returns {PreparedTraceDocument}
 */
function finalizeTraceReplay(state) {
    for (const trace of state.root.traces) {
        for (const stage of trace.stages) {
            stage.groups = stage.groups.filter(function(group) {
                return group.rules.length > 0;
            });
            for (const group of stage.groups) {
                for (const rule of group.rules) {
                    Object.freeze(rule.features);
                    Object.freeze(rule);
                }
                Object.freeze(group.rules);
                Object.freeze(group);
            }
            Object.freeze(stage.groups);
            Object.freeze(stage);
        }
        for (const field of trace.nodeFields) Object.freeze(field);
        for (const preset of trace.pinnedFieldPresets) {
            Object.freeze(preset.keys);
            Object.freeze(preset);
        }
        for (const preset of trace.diffFieldPresets) {
            Object.freeze(preset.keys);
            Object.freeze(preset);
        }
        Object.freeze(trace.stages);
        Object.freeze(trace.nodeFields);
        Object.freeze(trace.pinnedFields);
        if (trace.comparisonFields) Object.freeze(trace.comparisonFields);
        Object.freeze(trace.pinnedFieldPresets);
        Object.freeze(trace.diffFieldPresets);
        Object.freeze(trace);
    }
    state.root.complete = state.completed;
    Object.freeze(state.root.traces);
    Object.freeze(state.root);
    const prepared = Object.freeze({ root: state.root, payloads: state.payloads });
    preparedTraceDocuments.add(prepared);
    return prepared;
}

/**
 * @param {unknown} error
 * @returns {string}
 */
function traceErrorMessage(error) {
    return error instanceof Error ? error.message : String(error);
}

/**
 * @param {WireTraceBlock[]} blocks
 * @param {string} scope
 * @param {ColumnNameMode} mode
 * @returns {PreparedTraceDocument}
 */
function replayBlocks(blocks, scope, mode) {
    const state = createTraceReplayState(scope);
    for (const block of blocks) replayTraceBlock(state, block, mode);
    const prepared = finalizeTraceReplay(state);
    if (blocks.some(block => 'columnNames' in block)) {
        columnSources.set(prepared, next => replayBlocks(blocks, scope, next));
    }
    return prepared;
}

/**
 * @param {ParentNode} root
 * @returns {PreparedTraceDocument | null}
 */
function parseOptimizerTraceLogBlocks(root, scope = '', mode = columnNameMode) {
    const elements = /** @type {NodeListOf<HTMLScriptElement>} */ (root.querySelectorAll('script.ot-l'));
    if (!elements.length) return null;
    if (elements.length > TRACE_LIMITS.records) {
        throw new Error('Trace document record limit exceeded');
    }
    /** @type {WireTraceBlock[]} */
    const blocks = [];
    for (let i = 0; i < elements.length; i++) {
        const source = elements[i].text;
        if (source.length > TRACE_LIMITS.blockSourceChars) {
            throw new Error('Trace block source exceeds the byte limit');
        }
        /** @type {unknown} */
        let parsed;
        try {
            parsed = /** @type {unknown} */ (JSON.parse(source));
        } catch (error) {
            if (i === elements.length - 1 && blocks[blocks.length - 1]?.record.type !== 'complete') break;
            throw new Error('Invalid trace block ' + (i + 1) + ': ' +
                traceErrorMessage(error));
        }
        blocks.push(validateWireBlock(parsed, i));
    }
    return replayBlocks(blocks, scope, mode);
}

/**
 * @param {unknown} data
 * @param {boolean} requireComplete
 * @returns {PreparedTraceDocument}
 */
function parseTraceBlockData(data, requireComplete) {
    const input = wireObject(data, 'trace data');
    wireExactKeys(input, 'trace data', ['blocks']);
    const blocks = wireArray(input.blocks, 'trace data blocks', TRACE_LIMITS.records);
    /** @type {WireTraceBlock[]} */
    const validated = [];
    for (let i = 0; i < blocks.length; i++) {
        validated.push(validateWireBlock(blocks[i], i));
    }
    const prepared = replayBlocks(validated, '', columnNameMode);
    if (requireComplete && !prepared.root.complete) {
        throw new Error('Trace document is incomplete');
    }
    return prepared;
}

/** @type {WeakMap<PreparedTraceDocument, ArchiveView>} */
const archiveViews = new WeakMap();
/**
 * @type {{ templates: HTMLTemplateElement[]; titles: string[]; traceIds: string[]; initialViews: readonly unknown[] } | null}
 */
let archive = null;

/**
 * @param {number} count
 * @returns {readonly unknown[]}
 */
function readInitialViews(count) {
    const source = /** @type {HTMLScriptElement | null} */ (document.querySelector(
        'script#optimizer-trace-initial-views[type="application/json"]'
    ))?.text;
    if (!source || source.length > 1024 * 1024) return [];
    /** @type {unknown} */
    let raw;
    try { raw = JSON.parse(source); } catch { return []; }
    if (!raw || typeof raw !== 'object' || !('entries' in raw) ||
        !Array.isArray(raw.entries) || raw.entries.length !== count) return [];
    return raw.entries;
}

/**
 * @param {number} index
 * @returns {unknown}
 */
function initialView(index) { return archive?.initialViews[index]; }

/** @returns {number[]} */
function archiveHashSelection() {
    const match = /^#query-(\d+(?:,\d+)*)$/.exec(window.location.hash);
    if (!match || !archive) return [0];
    const indexes = match[1].split(',').map(value => Number(value) - 1);
    const count = archive.templates.length;
    return indexes.every(i => Number.isSafeInteger(i) && i >= 0 && i < count) &&
        new Set(indexes).size === indexes.length ? indexes : [0];
}

/**
 * @param {readonly number[]} indexes
 * @returns {PreparedTraceDocument}
 */
function prepareArchive(indexes, mode = columnNameMode) {
    if (!indexes.length || new Set(indexes).size !== indexes.length) {
        throw new Error('Select at least one query and select each query only once');
    }
    /** @type {string[]} */
    const errors = [];
    let hasPartialEntry = false;
    const documents = indexes.map(index => {
        const template = archive?.templates[index];
        if (!template || !archive) throw new Error('Unknown trace archive entry');
        const scope = 'query-' + (index + 1) + '/';
        try {
            const entry = parseOptimizerTraceLogBlocks(template.content, scope, mode);
            if (!entry) throw new Error('Empty trace archive entry');
            if (!entry.root.complete) hasPartialEntry = true;
            return entry;
        } catch (error) {
            errors.push('Unable to open ' + archive.titles[index] + ': ' + traceErrorMessage(error));
            // This entry contributes no trace and marks the combined document incomplete.
            return replayBlocks([], scope, mode);
        }
    });
    return combineArchiveEntries(documents, {
        indexes: Object.freeze([...indexes]), errors: Object.freeze(errors), hasPartialEntry
    });
}

/**
 * @param {PreparedTraceDocument[]} documents
 * @param {ArchiveView} view
 * @returns {PreparedTraceDocument}
 */
function combineArchiveEntries(documents, view) {
    let prepared = documents[0];
    if (documents.length > 1) {
        const traces = documents.flatMap(entry => entry.root.traces);
        Object.freeze(traces);
        const root = Object.freeze({ schemaVersion: TRACE_SCHEMA_VERSION,
            complete: documents.every(entry => entry.root.complete), traces });
        prepared = Object.freeze({ root, payloads: TracePayloads.combine(documents.map(entry => entry.payloads)) });
        preparedTraceDocuments.add(prepared);
    }
    const sources = documents.map(entry => columnSources.get(entry));
    if (sources.some(source => source !== undefined)) {
        columnSources.set(prepared, mode => combineArchiveEntries(
            sources.map((source, i) => source ? source(mode) : documents[i]), view
        ));
    }
    archiveViews.set(prepared, view);
    return prepared;
}

/** @returns {(ArchiveView & { titles: readonly string[]; traceIds: readonly string[] }) | null} */
function archiveSelection() {
    if (!archive || embeddedTraceDataOwner.state !== 'loaded') return null;
    const view = archiveViews.get(embeddedTraceDataOwner.document);
    return view ? { titles: archive.titles, traceIds: archive.traceIds, ...view } : null;
}

// A complete JSON object can reach disk before its checkpoint (or before
// the archive trailer for a completion). Match the writer's recovery boundary.

/**
 * @param {HTMLTemplateElement} template
 * @returns {boolean}
 */
function trimUncommittedSuffix(template) {
    const root = template.content;
    let first = root.firstChild;
    while (first?.nodeType === 3 && !first.textContent?.trim()) first = first.nextSibling;
    if (first?.nodeType !== 8) return false;
    const marker = /^ ([a-z0-9-]+)-records-(v[34567]) $/.exec(first.textContent ?? '');
    if (!marker) return false;
    let trailer = template.nextSibling;
    while (trailer?.nodeType === 3 && !trailer.textContent?.trim()) trailer = trailer.nextSibling;
    if (trailer?.nodeType === 8 && trailer.textContent === ' ' + marker[1] + '-archive-end-' + marker[2] + ' ') return true;
    let tail = root.lastChild;
    while (tail && !(tail.nodeType === 8 && tail.textContent === first.textContent)) {
        const previous = tail.previousSibling;
        tail.remove();
        tail = previous;
    }
    return true;
}

/** @returns {PreparedTraceDocument | null} */
function readArchive() {
    // A kill between the opening template and its very first checkpoint
    // leaves no marker in that template. The file header still tells us to
    // skip it, so previous query numbers and the picker stay unchanged.
    const header = document.doctype?.nextSibling;
    const checkpointed = header?.nodeType === 8 && /^ [a-z0-9-]+-archive-v[34567] $/.test(header.textContent ?? '');
    /** @type {HTMLTemplateElement[]} */
    const templates = [];
    /** @type {string[]} */
    const titles = [];
    /** @type {string[]} */
    const traceIds = [];
    for (const template of /** @type {NodeListOf<HTMLTemplateElement>} */ (document.querySelectorAll('template.rbo-query'))) {
        const native = trimUncommittedSuffix(template);
        const first = /** @type {HTMLScriptElement | null} */ (template.content.querySelector('script.ot-l'));
        // A live writer can stop before its first commit. A static empty
        // entry, on the other hand, owns a position and a stable query URL.
        if (!first && (native || checkpointed)) continue;
        templates.push(template);
        let title = 'Query ' + templates.length;
        let traceId = '';
        // A live writer can leave the last header incomplete.
        if (first && first.text.length <= TRACE_LIMITS.blockSourceChars) {
            try {
                const header = /** @type {WireTraceBlock} */ (JSON.parse(first.text));
                if (header.record.type === 'trace' && typeof header.record.trace.name === 'string') {
                    title = header.record.trace.name;
                    traceId = header.record.trace.id;
                }
            } catch { /* The selected document is validated on open. */ }
        }
        // A review can present several distinct source traces in one named entry.
        titles.push(template.title || title);
        traceIds.push('query-' + templates.length + '/' + traceId);
    }
    if (!templates.length) return null;
    archive = { templates, titles, traceIds, initialViews: readInitialViews(templates.length) };
    const indexes = archiveHashSelection();
    const hint = indexes.length === 1 ? initialView(indexes[0]) : null;
    if (hint && typeof hint === 'object' && 'names' in hint &&
        (hint.names === 'explain' || hint.names === 'debug' || hint.names === 'ids')) {
        columnNameMode = hint.names;
    }
    return prepareArchive(indexes);
}

/** @returns {PreparedTraceDocument} */
function readPrepared() {
    if (embeddedTraceDataOwner.state === 'loaded') return embeddedTraceDataOwner.document;
    if (embeddedTraceDataOwner.state === 'failed') throw embeddedTraceDataOwner.error;
    /** @type {PreparedTraceDocument} */
    let prepared;
    try {
        prepared = readArchive() ?? parseOptimizerTraceLogBlocks(document) ??
            parseTraceBlockData({ blocks: [] }, false);
    } catch (error) {
        embeddedTraceDataOwner = Object.freeze({ state: 'failed', error });
        throw error;
    }
    embeddedTraceDataOwner = Object.freeze({ state: 'loaded', document: prepared });
    return prepared;
}

/** @returns {TraceDocumentCheckpoint} */
function checkpoint() {
    try { readPrepared(); } catch { /* Recorded as the failed embedded owner state. */ }
    return /** @type {TraceDocumentCheckpoint} */ (embeddedTraceDataOwner);
}

/** @param {TraceDocumentCheckpoint} previous */
function restore(previous) {
    if (previous.state === 'loaded') commit(previous.document);
    else embeddedTraceDataOwner = previous;
}

// A signed capture may end at a tile checkpoint. Keep the validation of
// every record identical, relaxing only the requirement for a completion.

/**
 * @param {unknown} data
 * @returns {PreparedTraceDocument}
 */
function prepareCapture(data) {
    return parseTraceBlockData(data, false);
}

/**
 * @param {unknown} data
 * @returns {PreparedTraceDocument}
 */
function prepare(data) {
    return parseTraceBlockData(data, true);
}

/**
 * @param {PreparedTraceDocument} prepared
 * @returns {TraceDocument}
 */
function commit(prepared) {
    if (!preparedTraceDocuments.has(prepared)) {
        throw new Error('Trace document was not prepared by TraceDocuments');
    }
    embeddedTraceDataOwner = Object.freeze({ state: 'loaded', document: prepared });
    return prepared.root;
}

/**
 * @param {unknown} data
 * @returns {TraceDocument}
 */
function replace(data) { return commit(prepare(data)); }

/** @returns {PreparedTraceDocument} */
function current() { return readPrepared(); }

/** @returns {TraceDocument} */
function read() { return readPrepared().root; }

/** @returns {TracePayloadRepository} */
function payloads() { return readPrepared().payloads; }

/** @returns {ColumnNameMode} */
function columnMode() { return columnNameMode; }

/** @param {ColumnNameMode} mode */
function setColumnMode(mode) { columnNameMode = mode; }

/**
 * @param {TraceRule} [rule]
 * @returns {boolean}
 */
function hasColumnNames(rule) {
    return rule ? namedRules.has(rule) : columnSources.has(current());
}

/**
 * @param {ColumnNameMode} mode
 * @returns {PreparedTraceDocument}
 */
function withColumnNames(mode) {
    const source = columnSources.get(current());
    return source ? source(mode) : current();
}

return Object.freeze({ columnMode, setColumnMode, hasColumnNames, withColumnNames, archiveHashSelection, archiveSelection, initialView, checkpoint, commit, current, payloads, prepare, prepareCapture, prepareArchive, read, replace, restore });
})();

/** @returns {TraceDocument} */
function traceDataRoot() {
    return TraceDocuments.read();
}

/** @returns {TraceData[]} */
function traceDataTraces() {
    return traceDataRoot().traces;
}

export { TraceDocuments, traceDataRoot, traceDataTraces };
