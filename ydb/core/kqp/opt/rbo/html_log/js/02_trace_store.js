import { TraceModel } from './01_trace_data.js';
import { TracePayloads } from './01_trace_decode_repository.js';

/** @import { PlanNode, ProjectedTilePayload, RuleHandle, RuleLocation, RuleRef, StageId } from './types/model' */
/** @import { TraceFieldDefinition, TraceFieldKey, TraceFieldPreset, TraceFieldRow, TraceGroup } from './types/model' */
/** @import { TracePayloadRepository, TraceRule, TraceStage, TraceStoreSource } from './types/model' */
/** @import { DecodedTraceRule, TracePayloadBucket, TracePayloadViewState, TraceStoreData } from './types/runtime' */

const RuleRefs = (function() {
    /**
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @returns {RuleRef}
     */
    function make(si, gi, ri) {
        return { si, gi, ri };
    }

    /**
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @returns {string}
     */
    function key(si, gi, ri) {
        return si + '-' + gi + '-' + ri;
    }

    /**
     * @param {RuleRef | null | undefined} ref
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @returns {boolean}
     */
    function same(ref, si, gi, ri) {
        return ref !== null && ref !== undefined &&
            ref.si === si && ref.gi === gi && ref.ri === ri;
    }

    /**
     * @param {TraceStoreData} store
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @returns {boolean}
     */
    function isValid(store, si, gi, ri) {
        if (si < 0 || si >= store.stages.length) return false;
        const groups = store.stages[si].groups;
        if (gi < 0 || gi >= groups.length) return false;
        return ri >= 0 && ri < groups[gi].rules.length;
    }

    return { isValid, key, make, same };
})();

const TraceStore = (function() {
    const PAYLOAD_STATES = /** @type {const} */ ({
        UNAVAILABLE: 'unavailable',
        UNREQUESTED: 'unrequested',
        PENDING: 'pending',
        RENDERED: 'rendered',
        EMPTY: 'empty',
        FAILED: 'failed'
    });

    /**
     * @param {TraceFieldDefinition[]} fields
     * @returns {Map<TraceFieldKey, TraceFieldDefinition>}
     */
    function buildFieldMap(fields) {
        /** @type {Map<TraceFieldKey, TraceFieldDefinition>} */
        const result = new Map();
        for (const field of fields) result.set(field.key, field);
        return result;
    }

    /**
     * @param {TraceStoreSource} trace
     * @param {TracePayloadRepository} payloads
     * @param {number} traceGeneration
     * @returns {TraceStoreData}
     */
    function create(trace, payloads, traceGeneration) {
        /** @type {RuleLocation[]} */
        const ruleLocations = [];
        /** @type {Map<RuleHandle, RuleLocation>} */
        const ruleIndex = new Map();
        /** @type {Map<StageId, number>} */
        const stageIndex = new Map();
        trace.stages.forEach(function(stageValue, si) {
            stageIndex.set(stageValue.id, si);
            stageValue.groups.forEach(function(groupValue, gi) {
                groupValue.rules.forEach(function(ruleValue, ri) {
                    /** @type {RuleLocation} */
                    const location = {
                        rule: ruleValue,
                        ref: { si, gi, ri },
                        navigationIndex: ruleLocations.length
                    };
                    ruleLocations.push(location);
                    ruleIndex.set(ruleValue.handle, location);
                });
            });
        });
        return {
            traceGeneration,
            ruleLocations,
            ruleIndex,
            stageIndex,
            payloads,
            stages: trace.stages,
            nodeFields: trace.nodeFields,
            nodeFieldMap: buildFieldMap(trace.nodeFields),
            pinnedFields: trace.pinnedFields,
            ...(trace.comparisonFields && { comparisonFields: trace.comparisonFields }),
            pinnedFieldPresets: trace.pinnedFieldPresets
        };
    }

    /**
     * @param {TraceStoreData} store
     * @param {number} si
     * @returns {TraceStage}
     */
    function stage(store, si) {
        return store.stages[si];
    }

    /**
     * @param {TraceStoreData} store
     * @returns {number}
     */
    function stageCount(store) { return store.stages.length; }

    /**
     * @param {TraceStoreData} store
     * @param {number} si
     * @returns {TraceGroup[]}
     */
    function stageGroups(store, si) {
        return stage(store, si).groups;
    }

    /**
     * @param {TraceStoreData} store
     * @param {number} si
     * @param {number} gi
     * @returns {TraceGroup}
     */
    function group(store, si, gi) {
        return stageGroups(store, si)[gi];
    }

    /**
     * @param {TraceStoreData} store
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @returns {TraceRule}
     */
    function rule(store, si, gi, ri) {
        return group(store, si, gi).rules[ri];
    }

    /**
     * @param {TraceStoreData} store
     * @param {RuleRef} ref
     * @returns {TraceRule}
     */
    function ruleForRef(store, ref) {
        return rule(store, ref.si, ref.gi, ref.ri);
    }
    // A declared series can span several optimizer stages. Older captures
    // have only the stage as their representation boundary.

    /**
     * @param {TraceStoreData} store
     * @param {RuleRef} ref
     * @returns {string}
     */
    function planSeries(store, ref) {
        const rule = ruleForRef(store, ref);
        return rule.type === 'plan' && rule.series !== undefined
            ? JSON.stringify([store.stages[ref.si].sourceTraceId, rule.series]) : String(ref.si);
    }

    /**
     * @param {TraceStoreData} store
     * @param {RuleRef} ref
     * @returns {RuleLocation}
     */
    function location(store, ref) {
        const found = store.ruleIndex.get(ruleForRef(store, ref).handle);
        if (!found) throw new Error('Trace rule is missing from its navigation index');
        return found;
    }

    /**
     * @param {TraceStoreData} store
     * @param {RuleHandle} handle
     * @returns {RuleLocation}
     */
    function requiredLocationByHandle(store, handle) {
        const found = store.ruleIndex.get(handle);
        if (!found) throw new Error('Unknown trace rule handle: ' + handle);
        return found;
    }

    /**
     * @param {TraceStoreData} store
     * @param {StageId} id
     * @returns {number}
     */
    function requiredStageIndex(store, id) {
        const found = store.stageIndex.get(id);
        if (found === undefined) throw new Error('Unknown trace stage identity: ' + id);
        return found;
    }

    /**
     * @param {TraceStoreData} store
     * @param {number} si
     * @returns {string}
     */
    function stageName(store, si) {
        return stage(store, si).name;
    }

    /**
     * @param {TraceStoreData} store
     * @param {number} si
     * @returns {StageId}
     */
    function stageId(store, si) {
        return stage(store, si).id;
    }

    /**
     * @param {TraceStoreData} store
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @returns {RuleHandle}
     */
    function ruleHandle(store, si, gi, ri) {
        return rule(store, si, gi, ri).handle;
    }

    /**
     * @param {TraceRule} ruleValue
     * @param {TracePayloadBucket} bucket
     * @returns {boolean}
     */
    function bucketAvailable(ruleValue, bucket) {
        switch (bucket) {
            case 'text':
                return ruleValue.type === 'text';
            case 'trees':
            case 'diff':
                return ruleValue.type === 'plan';
            case 'info':
                return ruleValue.features.info;
        }
    }

    /**
     * @param {ProjectedTilePayload} payload
     * @param {TracePayloadBucket} bucket
     * @returns {boolean}
     */
    function decodedPayloadHasContent(payload, bucket) {
        switch (bucket) {
            case 'text':
                return payload.type === 'text' && payload.text.length > 0;
            case 'info':
                return payload.info.length > 0;
            case 'trees':
            case 'diff':
                return payload.type === 'plan';
        }
    }

    /**
     * @param {TraceStoreData} store
     * @param {TracePayloadBucket} bucket
     * @param {RuleHandle} handle
     * @returns {TracePayloadViewState}
     */
    function payloadState(store, bucket, handle) {
        const ruleValue = requiredLocationByHandle(store, handle).rule;
        if (!bucketAvailable(ruleValue, bucket)) {
            return { state: PAYLOAD_STATES.UNAVAILABLE };
        }
        const load = TracePayloads.load(store.payloads, ruleValue.payload);
        switch (load.state) {
            case 'unloaded':
                return { state: PAYLOAD_STATES.UNREQUESTED };
            case 'loading':
                return { state: PAYLOAD_STATES.PENDING };
            case 'failed':
                return { state: PAYLOAD_STATES.FAILED, error: load.error };
            case 'decoded':
                return {
                    state: decodedPayloadHasContent(load.value, bucket)
                        ? PAYLOAD_STATES.RENDERED
                        : PAYLOAD_STATES.EMPTY
                };
        }
    }

    /**
     * @param {TraceStoreData} store
     * @param {RuleHandle} handle
     * @returns {DecodedTraceRule}
     */
    function decodedRule(store, handle) {
        const ruleValue = requiredLocationByHandle(store, handle).rule;
        if (ruleValue.type === 'plan') {
            const load = TracePayloads.load(store.payloads, ruleValue.payload);
            if (load.state !== 'decoded') {
                throw new Error('Plan rule payload is not decoded: ' + handle);
            }
            return { type: 'plan', rule: ruleValue, payload: load.value };
        }
        const load = TracePayloads.load(store.payloads, ruleValue.payload);
        if (load.state !== 'decoded') {
            throw new Error('Text rule payload is not decoded: ' + handle);
        }
        return { type: 'text', rule: ruleValue, payload: load.value };
    }

    /**
     * @param {TraceStoreData} store
     * @param {number} si
     * @returns {boolean}
     */
    function hasStageRules(store, si) {
        return stageGroups(store, si).length > 0;
    }

    /**
     * @param {TraceStoreData} store
     * @param {number} si
     * @returns {number}
     */
    function stageRuleCount(store, si) {
        let count = 0;
        for (const groupValue of stageGroups(store, si)) {
            count += groupValue.rules.length;
        }
        return count;
    }

    /**
     * @param {TraceStoreData} store
     * @param {number} si
     * @returns {number}
     */
    function groupCount(store, si) {
        return stageGroups(store, si).length;
    }

    /**
     * @param {TraceStoreData} store
     * @param {number} si
     * @param {number} gi
     * @returns {number}
     */
    function groupRuleCount(store, si, gi) {
        return group(store, si, gi).rules.length;
    }

    /**
     * @param {TraceStoreData} store
     * @param {RuleRef} ref
     * @returns {RuleRef | null}
     */
    function nextRuleRef(store, ref) {
        return store.ruleLocations[location(store, ref).navigationIndex + 1]?.ref ?? null;
    }

    /**
     * @param {TraceStoreData} store
     * @param {RuleRef} ref
     * @returns {RuleRef | null}
     */
    function previousRuleRef(store, ref) {
        return store.ruleLocations[location(store, ref).navigationIndex - 1]?.ref ?? null;
    }

    /**
     * @param {TraceStoreData} store
     * @returns {TraceFieldDefinition[]}
     */
    function nodeFields(store) { return store.nodeFields; }

    /**
     * @param {TraceStoreData} store
     * @returns {TraceFieldKey[]}
     */
    function pinnedFields(store) { return store.pinnedFields; }

    /**
     * @param {TraceStoreData} store
     * @returns {TraceFieldPreset[]}
     */
    function pinnedFieldPresets(store) {
        return store.pinnedFieldPresets;
    }

    /**
     * @param {TraceStoreData} store
     * @param {TraceFieldKey} key
     * @returns {string}
     */
    function nodeFieldLabel(store, key) {
        return store.nodeFieldMap.get(key)?.label ?? key;
    }

    /**
     * @param {PlanNode} node
     * @param {string} key
     * @returns {string}
     */
    function pinnedFieldValue(node, key) {
        for (const field of node.a) {
            if (TraceModel.fieldRowKey(field) === key) return TraceModel.fieldRowValue(field);
        }
        return '';
    }

    /**
     * @param {TraceStoreData} store
     * @param {PlanNode} node
     * @returns {TraceFieldRow[]}
     */
    function nodeFieldRows(store, node) {
        /** @type {TraceFieldRow[]} */
        const result = [];
        for (const field of node.a) {
            const key = field.key;
            /** @type {TraceFieldRow} */
            const row = {
                key: nodeFieldLabel(store, key),
                value: TraceModel.fieldRowValue(field),
                fieldKey: key
            };
            const details = TraceModel.fieldRowDetails(field);
            if (details.length) row.details = details;
            result.push(row);
        }
        return result;
    }

    /**
     * @param {TraceStoreData} store
     * @param {(decoded: DecodedTraceRule) => void} callback
     */
    function forEachDecodedRule(store, callback) {
        store.stages.forEach(function(stageValue) {
            stageValue.groups.forEach(function(groupValue) {
                groupValue.rules.forEach(function(ruleValue) {
                    if (ruleValue.type === 'plan') {
                        const load = TracePayloads.load(store.payloads, ruleValue.payload);
                        if (load.state === 'decoded') {
                            callback({ type: 'plan', rule: ruleValue, payload: load.value });
                        }
                    } else {
                        const load = TracePayloads.load(store.payloads, ruleValue.payload);
                        if (load.state === 'decoded') {
                            callback({ type: 'text', rule: ruleValue, payload: load.value });
                        }
                    }
                });
            });
        });
    }

    return {
        create,
        decodedRule,
        groupCount,
        groupRuleCount,
        hasStageRules,
        fieldRowDetails: TraceModel.fieldRowDetails,
        fieldRowFieldKey: TraceModel.fieldRowFieldKey,
        fieldRowHasDetails: TraceModel.fieldRowHasDetails,
        fieldRowKey: TraceModel.fieldRowKey,
        fieldRowValue: TraceModel.fieldRowValue,
        forEachDecodedRule,
        pinnedFieldPresets,
        pinnedFieldValue,
        pinnedFields,
        nodeFieldLabel,
        nodeFields,
        nodeFieldRows,
        nextRuleRef,
        PAYLOAD_STATES,
        payloadState,
        previousRuleRef,
        requiredLocationByHandle,
        requiredStageIndex,
        rule,
        ruleForRef,
        planSeries,
        ruleHandle,
        stageCount,
        stageId,
        stageName,
        stageRuleCount
    };
})();

export { RuleRefs, TraceStore };
