import { TRACE_LIMITS } from './01_trace_data.js';

/** @import { InfoGraphEdge, InfoGraphLayout, InfoGraphNodeId, InfoGraphTarget } from './types/model' */
/** @import { InfoGraphTargetOwner, InfoHyperedge, InfoSymbolSection, PayloadFacts } from './types/model' */
/** @import { PayloadObject, PendingNode, PendingTarget, PlanNodeId, PlanReference, PlanSymbol } from './types/model' */
/** @import { SymbolUse, TraceFieldKey, TracePayloadExpectation, TraceStableId } from './types/model' */
/** @import { WireInfoGraphNode, WireInfoGraphWidget, WireInfoHypergraphWidget } from './types/model' */
/** @import { WireInfoListWidget, WireInfoPanel, WireInfoSwitcherOption } from './types/model' */
/** @import { WireInfoSwitcherWidget, WireInfoTab, WireInfoTableWidget, WireInfoTextWidget } from './types/model' */
/** @import { WireInfoWarningWidget, WireInfoWidget, WirePlanField, WirePlanNode } from './types/model' */
/** @import { WirePlanPayload, WireTextPayload, WireTilePayload } from './types/model' */

/* Runtime validation for decoded schema-v3 tile payloads. */

/**
 * @param {unknown} value
 * @param {TracePayloadExpectation} expected
 * @returns {WireTilePayload}
 */
function validateTracePayload(
    value,
    expected,
    fromParsedJson = false
) {
    // Stringified into the search worker, whose prelude declares TRACE_LIMITS.
    const MAX_STRING_CHARS = TRACE_LIMITS.stringChars;
    const MAX_TREE_DEPTH = TRACE_LIMITS.treeDepth;
    const MAX_PATH_DEPTH = TRACE_LIMITS.pathDepth;
    const MAX_TREE_ROWS = TRACE_LIMITS.treeRows;
    const MAX_WIDGETS = TRACE_LIMITS.widgets;
    const MAX_WIDGET_DEPTH = TRACE_LIMITS.widgetDepth;
    const MAX_INFO_TABS = TRACE_LIMITS.infoTabs;
    const MAX_COLLECTION_ITEMS = TRACE_LIMITS.collectionItems;
    const MAX_GRAPH_NODES = TRACE_LIMITS.graphNodes;
    const MAX_GRAPH_EDGES = TRACE_LIMITS.graphEdges;
    const MAX_TARGETS = TRACE_LIMITS.targets;

    /** @type {PayloadFacts} */
    const facts = {
        nodes: 0,
        fields: 0,
        widgets: 0,
        collectionItems: 0,
        targets: 0,
        hasFields: false,
        hasPinnedValues: false,
        hasInfo: false
    };
    /** @type {Set<PlanNodeId>} */
    const planNodeIds = new Set();
    /** @type {PendingTarget[]} */
    const pendingTargets = [];
    /** @type {Set<string>} */
    const pinnedFieldKeys = new Set(expected.pinnedFieldKeys);

    /**
     * @param {string} label
     * @param {string} expectation
     * @returns {never}
     */
    function invalid(label, expectation) {
        throw new Error('Invalid decoded trace payload ' + label + ': expected ' + expectation);
    }

    /**
     * @param {unknown} input
     * @param {string} label
     * @returns {PayloadObject}
     */
    function object(input, label) {
        if (typeof input !== 'object' || input === null || Array.isArray(input)) {
            return invalid(label, 'an object');
        }
        // JSON.parse produces data properties only. A null prototype keeps
        // missing schema fields independent of names on Object.prototype.
        if (fromParsedJson) return Object.assign(/** @type {PayloadObject} */ (Object.create(null)), input);
        const descriptors = /** @type {Record<PropertyKey, PropertyDescriptor>} */ (/** @type {unknown} */ (Object.getOwnPropertyDescriptors(input)));
        const copy = /** @type {PayloadObject} */ (Object.create(null));
        for (const key of Reflect.ownKeys(descriptors)) {
            const descriptor = descriptors[key];
            if (typeof key !== 'string' || !descriptor.enumerable ||
                    !Object.prototype.hasOwnProperty.call(descriptor, 'value') ||
                    descriptor.value === undefined) {
                return invalid(label, 'a plain JSON data object');
            }
            copy[key] = descriptor.value;
        }
        return copy;
    }

    /**
     * @param {PayloadObject} input
     * @param {string} label
     * @param {readonly string[]} allowed
     */
    function exact(input, label, allowed) {
        for (const key of Object.keys(input)) {
            if (!allowed.includes(key)) {
                throw new Error(
                    'Invalid decoded trace payload ' + label +
                    ': unknown property ' + key
                );
            }
        }
    }

    /**
     * @param {unknown} input
     * @param {string} label
     * @param {number} maximum
     * @returns {readonly unknown[]}
     */
    function array(input, label, maximum) {
        if (!Array.isArray(input)) return invalid(label, 'an array');
        if (fromParsedJson) {
            if (input.length > maximum) throw new Error('Invalid decoded trace payload ' + label + ': limit exceeded');
            return input;
        }
        const descriptors = /** @type {Record<PropertyKey, PropertyDescriptor>} */ (/** @type {unknown} */ (Object.getOwnPropertyDescriptors(input)));
        const lengthDescriptor = descriptors.length;
        if (!Object.prototype.hasOwnProperty.call(lengthDescriptor, 'value') ||
                !Number.isSafeInteger(lengthDescriptor.value) || lengthDescriptor.value < 0) {
            return invalid(label, 'a plain JSON data array');
        }
        const length = /** @type {number} */ (lengthDescriptor.value);
        if (length > maximum) {
            throw new Error('Invalid decoded trace payload ' + label + ': limit exceeded');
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
                return invalid(label, 'a plain JSON data array');
            }
            copy[index] = descriptor.value;
            itemCount++;
        }
        if (itemCount !== length) return invalid(label, 'a dense JSON data array');
        return copy;
    }

    /** @type {readonly string[] | undefined} */
    let names;
    /** @type {string[]} */
    const descriptions = [];
    /** @type {[string, string][]} */
    const spellings = [];
    /** @type {Map<string, PlanSymbol>} */
    const symbols = new Map();
    // Links are an enhancement, not an unbounded allocation per occurrence.
    // The full index remains navigable if a generated expression is enormous.
    /** @type {number} */
    let remainingLinks = MAX_TARGETS;

    /**
     * @param {SymbolUse[] | undefined} uses
     * @param {number} index
     * @param {number} end
     * @param {number} size
     */
    function rememberUse(uses, index, end, size) {
        if (!uses || size === 0 || !remainingLinks || uses.length >= 256) return;
        const symbol = symbols.get(spellings[index][0]);
        if (symbol) {
            uses.push({ start: end - size, end, symbol });
            remainingLinks--;
        }
    }
    let remainingText = expected.projectedBytes ?? 0;

    /**
     * @param {unknown} input
     * @param {string} label
     * @param {number} limit
     * @param {SymbolUse[]} [uses]
     * @returns {string}
     */
    function displayText(input, label, limit, uses) {
        if (typeof input === 'string') {
            if (input.length > limit) return invalid(label, limit === TRACE_LIMITS.decodedBlockBytes
                ? 'a string within the decoded payload limit' : 'text within the string limit');
            if (names && (remainingText -= input.length) < 0) return invalid(label, 'text within the projection budget');
            return input;
        }
        if (!names) return invalid(label, 'a string');
        const parts = array(input, label, MAX_COLLECTION_ITEMS);
        /** @type {string[]} */
        const result = [];
        let length = 0;
        for (const part of parts) {
            const text = typeof part === 'string' ? part :
                typeof part === 'number' && Number.isSafeInteger(part) && part >= 0 ? names[part] : undefined;
            if (text === undefined) return invalid(label, 'a literal or a valid text binding');
            length += text.length;
            if (length > limit || length > remainingText) return invalid(label, 'text within the projection budget');
            if (typeof part === 'number') rememberUse(uses, part, length, text.length);
            result.push(text);
        }
        remainingText -= length;
        return result.join('');
    }

    // Resolve a dictionary-backed list to the same summary and table as
    // ordinary fields. Charge each occurrence before joining any strings.

    /**
     * @param {TraceFieldKey} key
     * @param {unknown} input
     * @param {string} label
     * @returns {WirePlanField}
     */
    function memberField(key, input, label) {
        if (!names) return invalid(label, 'text bindings for a member list');
        const members = array(input, label, MAX_COLLECTION_ITEMS);
        if (!members.length) return invalid(label, 'a nonempty member list');
        addCollectionItems(members.length, label);
        const uses = symbols.size ? /** @type {SymbolUse[]} */ ([]) : undefined;
        const summary = /** @type {string[]} */ ([]), rows = /** @type {[string, string][]} */ ([]);
        let length = 0;
        for (const index of members) {
            if (typeof index !== 'number' || !Number.isSafeInteger(index) || index < 0 || !names[index]) {
                return invalid(label, 'a nonempty text binding');
            }
            const name = names[index], description = descriptions[index];
            const cost = name.length + (summary.length ? 2 : 0);
            length += cost;
            remainingText -= cost + (description ? name.length + description.length : 0);
            if (length > MAX_STRING_CHARS || remainingText < 0) return invalid(label, 'text within the projection budget');
            rememberUse(uses, index, length, name.length);
            summary.push(name);
            if (description) rows.push([name, description]);
        }
        /** @type {WirePlanField} */
        const field = { key, value: summary.join(', '), ...(uses?.length && { uses }) };
        if (pinnedFieldKeys.has(key)) facts.hasPinnedValues = true;
        if (rows.length) {
            if (++facts.widgets > MAX_WIDGETS) return invalid(label, 'a table within the widget limit');
            field.details = [{ type: 'table', title: '', rows, monospace: { key: true, value: true } }];
        }
        return field;
    }

    /**
     * @param {unknown} input
     * @param {string} label
     * @returns {string}
     */
    function string(input, label) {
        return displayText(input, label, MAX_STRING_CHARS);
    }

    /**
     * @template {string} Name
     * @param {unknown} input
     * @param {string} label
     * @returns {TraceStableId<Name>}
     */
    function id(input, label) {
        if (typeof input !== 'string') return invalid(label, 'a plain identity string');
        const result = string(input, label);
        if (result.length === 0) return invalid(label, 'a non-empty stable identity');
        return /** @type {TraceStableId<Name>} */ (result);
    }

    /**
     * @template T
     * @param {unknown} input
     * @param {T} expectedValue
     * @param {string} label
     * @returns {T}
     */
    function literal(input, expectedValue, label) {
        if (input !== expectedValue) return invalid(label, JSON.stringify(expectedValue));
        return expectedValue;
    }

    /**
     * @param {number} count
     * @param {string} label
     */
    function addCollectionItems(count, label) {
        if (count > MAX_COLLECTION_ITEMS - facts.collectionItems) {
            throw new Error(
                'Invalid decoded trace payload ' + label + ': aggregate collection limit exceeded'
            );
        }
        facts.collectionItems += count;
    }

    /**
     * @param {InfoGraphTarget} target
     * @param {string} label
     * @returns {InfoGraphTarget}
     */
    function addTarget(target, label) {
        if (facts.targets >= MAX_TARGETS) {
            throw new Error('Invalid decoded trace payload targets: limit exceeded');
        }
        facts.targets++;
        pendingTargets.push({ target, label });
        return target;
    }

    /**
     * @param {unknown} input
     * @param {string} label
     * @returns {InfoGraphTarget}
     */
    function copyTarget(input, label) {
        const source = object(input, label);
        exact(source, label, ['type', 'nodeId']);
        const type = source.type;
        if (type !== 'node' && type !== 'subtree') {
            return invalid(label + '.type', '"node" or "subtree"');
        }
        return addTarget({
            type,
            nodeId: /** @type {TraceStableId<'plan-node'>} */ (id(source.nodeId, label + '.nodeId'))
        }, label);
    }

    /**
     * @template {InfoGraphTargetOwner} T
     * @param {PayloadObject} source
     * @param {T} target
     * @param {string} label
     * @returns {T}
     */
    function copyTargetOwner(source, target, label) {
        if (source.targets !== undefined) {
            const targets = array(source.targets, label + '.targets', MAX_TARGETS);
            target.targets = targets.map(function(item, index) {
                return copyTarget(item, label + '.targets[' + index + ']');
            });
        }
        if (source.primaryTarget !== undefined) {
            target.primaryTarget = copyTarget(
                source.primaryTarget,
                label + '.primaryTarget'
            );
        }
        return target;
    }

    /**
     * @param {PayloadObject} source
     * @param {string} label
     * @param {readonly string[]} ownKeys
     */
    function exactTargetOwner(source, label, ownKeys) {
        exact(source, label, [...ownKeys, 'targets', 'primaryTarget']);
    }

    /**
     * @param {unknown} input
     * @param {string} label
     * @param {readonly string[]} keys
     * @returns {Record<string, true>}
     */
    function copyTrueFlags(input, label, keys) {
        const source = object(input, label);
        exact(source, label, keys);
        /** @type {Record<string, true>} */
        const result = {};
        for (const key of keys) {
            if (source[key] === undefined) continue;
            literal(source[key], true, label + '.' + key);
            result[key] = true;
        }
        return result;
    }

    /**
     * @param {PayloadObject} source
     * @param {string} label
     */
    function copyGraphNodes(source, label) {
        const rawNodes = array(source.nodes, label + '.nodes', MAX_GRAPH_NODES);
        /** @type {Set<InfoGraphNodeId>} */
        const graphNodeIds = new Set();
        const nodes = rawNodes.map(/** @returns {WireInfoGraphNode} */ function(item, index) {
            const nodeLabel = label + '.nodes[' + index + ']';
            const rawNode = object(item, nodeLabel);
            exactTargetOwner(rawNode, nodeLabel, ['id', 'title', 'text']);
            const nodeId = /** @type {TraceStableId<'info-graph-node'>} */ (id(rawNode.id, nodeLabel + '.id'));
            if (graphNodeIds.has(nodeId)) {
                throw new Error('Invalid decoded trace payload: duplicate graph node identity');
            }
            graphNodeIds.add(nodeId);
            /** @type {WireInfoGraphNode} */
            const node = {
                id: nodeId,
                title: string(rawNode.title, nodeLabel + '.title')
            };
            if (rawNode.text !== undefined) {
                node.text = string(rawNode.text, nodeLabel + '.text');
            }
            return copyTargetOwner(rawNode, node, nodeLabel);
        });
        return { nodes, graphNodeIds };
    }

    /**
     * @param {PayloadObject} source
     * @param {string} title
     * @param {string} label
     * @returns {WireInfoHypergraphWidget}
     */
    function copyHypergraph(source, title, label) {
        exactTargetOwner(source, label, ['type', 'title', 'nodes', 'edges']);
        const { nodes, graphNodeIds } = copyGraphNodes(source, label);
        /** @type {Set<string>} */
        const edgeIds = new Set();
        const edges = array(source.edges, label + '.edges', MAX_GRAPH_EDGES).map(/** @returns {InfoHyperedge} */ function(item, index) {
            const path = label + '.edges[' + index + ']';
            const raw = object(item, path);
            exactTargetOwner(raw, path, ['id', 'left', 'right', 'label', 'text']);
            const edgeId = /** @type {TraceStableId<'info-graph-edge'>} */ (id(raw.id, path + '.id'));
            if (edgeIds.has(edgeId)) return invalid(path, 'unique edge identity');
            edgeIds.add(edgeId);
            /** @type {Set<InfoGraphNodeId>} */
            const seen = new Set();

            /**
             * @param {'left' | 'right'} key
             * @returns {InfoGraphNodeId[]}
             */
            function side(key) {
                const values = array(raw[key], path + '.' + key, MAX_GRAPH_NODES);
                if (!values.length) return invalid(path, 'a nonempty endpoint');
                return values.map(function(value) {
                    const member = /** @type {TraceStableId<'info-graph-node'>} */ (id(value, path + '.' + key));
                    if (seen.has(member) || !graphNodeIds.has(member)) {
                        return invalid(path, 'disjoint endpoints of declared nodes');
                    }
                    seen.add(member);
                    return member;
                });
            }
            /** @type {InfoHyperedge} */
            const edge = { id: edgeId, left: side('left'), right: side('right') };
            if (raw.label !== undefined) edge.label = string(raw.label, path + '.label');
            if (raw.text !== undefined) edge.text = string(raw.text, path + '.text');
            return copyTargetOwner(raw, edge, path);
        });
        /** @type {WireInfoHypergraphWidget} */
        const widget = { type: 'hypergraph', title, nodes, edges };
        return copyTargetOwner(source, widget, label);
    }

    /** @type {Set<string>} */
    const graphKeys = new Set();

    /**
     * @param {unknown} input
     * @param {string} label
     * @returns {WireInfoGraphWidget['graph']}
     */
    function copyGraph(input, label) {
        const source = object(input, label);
        exact(source, label, ['layout', 'nodes', 'edges', 'directed', 'comparisonKey']);
        const rawLayout = object(source.layout, label + '.layout');
        exact(rawLayout, label + '.layout', ['rankdir', 'ranksep', 'nodesep']);
        const rankdir = rawLayout.rankdir;
        if (rankdir !== 'TB' && rankdir !== 'BT' && rankdir !== 'LR' && rankdir !== 'RL') {
            return invalid(label + '.layout.rankdir', 'a supported rank direction');
        }
        /** @type {InfoGraphLayout} */
        const layout = { rankdir };
        const spacing = /** @param {unknown} inputValue @param {string} spacingLabel @param {number} maximum @returns {number} */ function(
            inputValue,
            spacingLabel,
            maximum
        ) {
            if (typeof inputValue !== 'number' || !Number.isFinite(inputValue) ||
                    inputValue < 0 || inputValue > maximum) {
                return invalid(spacingLabel, 'a finite number in range');
            }
            return inputValue;
        };
        if (rawLayout.ranksep !== undefined) {
            layout.ranksep = spacing(rawLayout.ranksep, label + '.layout.ranksep', 400);
        }
        if (rawLayout.nodesep !== undefined) {
            layout.nodesep = spacing(rawLayout.nodesep, label + '.layout.nodesep', 200);
        }

        const { nodes, graphNodeIds } = copyGraphNodes(source, label);
        const rawEdges = array(source.edges, label + '.edges', MAX_GRAPH_EDGES);
        /** @type {Set<string>} */
        const edgeIds = new Set();
        const edges = rawEdges.map(/** @returns {InfoGraphEdge} */ function(item, index) {
            const edgeLabel = label + '.edges[' + index + ']';
            const rawEdge = object(item, edgeLabel);
            exactTargetOwner(rawEdge, edgeLabel, [
                'id', 'from', 'to', 'label', 'text'
            ]);
            const edgeId = /** @type {TraceStableId<'info-graph-edge'>} */ (id(rawEdge.id, edgeLabel + '.id'));
            if (edgeIds.has(edgeId)) {
                throw new Error('Invalid decoded trace payload: duplicate graph edge identity');
            }
            edgeIds.add(edgeId);
            const from = /** @type {TraceStableId<'info-graph-node'>} */ (id(rawEdge.from, edgeLabel + '.from'));
            const to = /** @type {TraceStableId<'info-graph-node'>} */ (id(rawEdge.to, edgeLabel + '.to'));
            if (!graphNodeIds.has(from) || !graphNodeIds.has(to)) {
                throw new Error(
                    'Invalid decoded trace payload ' + edgeLabel +
                    ': edge references an unknown graph node'
                );
            }
            /** @type {InfoGraphEdge} */
            const edge = { id: edgeId, from, to };
            if (rawEdge.label !== undefined) {
                edge.label = string(rawEdge.label, edgeLabel + '.label');
            }
            if (rawEdge.text !== undefined) {
                edge.text = string(rawEdge.text, edgeLabel + '.text');
            }
            return copyTargetOwner(rawEdge, edge, edgeLabel);
        });
        /** @type {WireInfoGraphWidget['graph']} */
        const graph = { layout, nodes, edges };
        if (source.comparisonKey !== undefined) {
            const key = /** @type {TraceStableId<'graph-comparison'>} */ (id(source.comparisonKey, label + '.comparisonKey'));
            if (graphKeys.has(key) || !hasTree) {
                return invalid(label, 'a unique comparison key on a plan info graph');
            }
            graphKeys.add(key);
            graph.comparisonKey = key;
        }
        if (source.directed !== undefined) {
            graph.directed = literal(source.directed, false, label + '.directed');
        }
        return graph;
    }

    /**
     * @param {unknown} input
     * @param {string} label
     * @param {number} depth
     * @returns {WireInfoWidget[]}
     */
    function copyWidgets(input, label, depth) {
        const source = array(input, label, MAX_WIDGETS);
        // Empty switcher options do not introduce another widget level. Count
        // actual widgets, matching the producer's depth validation.
        if (source.length > 0 && depth > MAX_WIDGET_DEPTH) {
            throw new Error('Invalid decoded trace payload widgets: depth limit exceeded');
        }
        return source.map(/** @returns {WireInfoWidget} */ function(item, index) {
            if (facts.widgets >= MAX_WIDGETS) {
                throw new Error('Invalid decoded trace payload widgets: limit exceeded');
            }
            facts.widgets++;
            const widgetLabel = label + '[' + index + ']';
            const raw = object(item, widgetLabel);
            const title = string(raw.title, widgetLabel + '.title');
            switch (raw.type) {
                case 'text': {
                    exactTargetOwner(raw, widgetLabel, [
                        'type', 'title', 'text', 'wrap', 'lineNumbers'
                    ]);
                    /** @type {WireInfoTextWidget} */
                    const widget = {
                        type: 'text',
                        title,
                        text: string(raw.text, widgetLabel + '.text')
                    };
                    if (raw.wrap !== undefined) {
                        widget.wrap = literal(raw.wrap, false, widgetLabel + '.wrap');
                    }
                    if (raw.lineNumbers !== undefined) {
                        widget.lineNumbers = literal(
                            raw.lineNumbers,
                            true,
                            widgetLabel + '.lineNumbers'
                        );
                    }
                    return copyTargetOwner(raw, widget, widgetLabel);
                }
                case 'table': {
                    exactTargetOwner(raw, widgetLabel, [
                        'type', 'title', 'rows', 'monospace'
                    ]);
                    const rawRows = array(raw.rows, widgetLabel + '.rows', MAX_COLLECTION_ITEMS);
                    addCollectionItems(rawRows.length, widgetLabel + '.rows');
                    const rows = rawRows.map(/** @returns {[string, string]} */ function(row, rowIndex) {
                        const rowLabel = widgetLabel + '.rows[' + rowIndex + ']';
                        const pair = array(row, rowLabel, 2);
                        if (pair.length !== 2) return invalid(rowLabel, 'a key/value pair');
                        return [
                            string(pair[0], rowLabel + '[0]'),
                            string(pair[1], rowLabel + '[1]')
                        ];
                    });
                    /** @type {WireInfoTableWidget} */
                    const widget = { type: 'table', title, rows };
                    if (raw.monospace !== undefined) {
                        widget.monospace = copyTrueFlags(
                            raw.monospace,
                            widgetLabel + '.monospace',
                            ['key', 'value']
                        );
                    }
                    return copyTargetOwner(raw, widget, widgetLabel);
                }
                case 'list': {
                    exactTargetOwner(raw, widgetLabel, [
                        'type', 'title', 'items', 'ordered', 'monospace'
                    ]);
                    const rawItems = array(raw.items, widgetLabel + '.items', MAX_COLLECTION_ITEMS);
                    addCollectionItems(rawItems.length, widgetLabel + '.items');
                    const items = rawItems.map(function(listItem, itemIndex) {
                        const itemLabel = widgetLabel + '.items[' + itemIndex + ']';
                        const rawItem = object(listItem, itemLabel);
                        exact(rawItem, itemLabel, ['text', 'detail']);
                        /** @type {{ text: string; detail?: string }} */
                        const result = {
                            text: string(rawItem.text, itemLabel + '.text')
                        };
                        if (rawItem.detail !== undefined) {
                            result.detail = string(rawItem.detail, itemLabel + '.detail');
                        }
                        return result;
                    });
                    /** @type {WireInfoListWidget} */
                    const widget = { type: 'list', title, items };
                    if (raw.ordered !== undefined) {
                        widget.ordered = literal(raw.ordered, true, widgetLabel + '.ordered');
                    }
                    if (raw.monospace !== undefined) {
                        widget.monospace = copyTrueFlags(
                            raw.monospace,
                            widgetLabel + '.monospace',
                            ['text', 'detail']
                        );
                    }
                    return copyTargetOwner(raw, widget, widgetLabel);
                }
                case 'warning': {
                    exactTargetOwner(raw, widgetLabel, [
                        'type', 'title', 'severity', 'message', 'details'
                    ]);
                    const severity = raw.severity;
                    if (severity !== 'warning' && severity !== 'error' && severity !== 'info') {
                        return invalid(widgetLabel + '.severity', 'a supported severity');
                    }
                    /** @type {WireInfoWarningWidget} */
                    const widget = {
                        type: 'warning',
                        title,
                        severity,
                        message: string(raw.message, widgetLabel + '.message'),
                        details: string(raw.details, widgetLabel + '.details')
                    };
                    return copyTargetOwner(raw, widget, widgetLabel);
                }
                case 'hypergraph': return copyHypergraph(raw, title, widgetLabel);
                case 'graph': {
                    exactTargetOwner(raw, widgetLabel, [
                        'type', 'title', 'graph', 'monospace'
                    ]);
                    /** @type {WireInfoGraphWidget} */
                    const widget = {
                        type: 'graph',
                        title,
                        graph: copyGraph(raw.graph, widgetLabel + '.graph')
                    };
                    if (raw.monospace !== undefined) {
                        widget.monospace = copyTrueFlags(
                            raw.monospace,
                            widgetLabel + '.monospace',
                            ['node', 'edge']
                        );
                    }
                    return copyTargetOwner(raw, widget, widgetLabel);
                }
                case 'switcher': {
                    exactTargetOwner(raw, widgetLabel, [
                        'type', 'title', 'options'
                    ]);
                    const rawOptions = array(
                        raw.options,
                        widgetLabel + '.options',
                        MAX_COLLECTION_ITEMS
                    );
                    if (rawOptions.length === 0) {
                        return invalid(widgetLabel + '.options', 'a non-empty array');
                    }
                    addCollectionItems(rawOptions.length, widgetLabel + '.options');
                    const options = /** @type {[WireInfoSwitcherOption, ...WireInfoSwitcherOption[]]} */ (rawOptions.map(function(option, optionIndex) {
                        const optionLabel = widgetLabel + '.options[' + optionIndex + ']';
                        const rawOption = object(option, optionLabel);
                        exact(rawOption, optionLabel, ['title', 'widgets']);
                        return {
                            title: string(rawOption.title, optionLabel + '.title'),
                            widgets: copyWidgets(
                                rawOption.widgets,
                                optionLabel + '.widgets',
                                depth + 1
                            )
                        };
                    }));
                    /** @type {WireInfoSwitcherWidget} */
                    const widget = {
                        type: 'switcher', title, options
                    };
                    return copyTargetOwner(raw, widget, widgetLabel);
                }
                default:
                    return invalid(widgetLabel + '.type', 'a supported widget type');
            }
        });
    }

    /**
     * @param {unknown} input
     * @returns {WirePlanNode}
     */
    function copyPlanTree(input) {
        /** @type {Map<PlanNodeId, WirePlanNode>} */
        const nodesById = new Map();
        /** @type {WirePlanNode[]} */
        const anonymous = [];
        let references = 0;

        /**
         * @param {PayloadObject} raw
         * @param {string} label
         * @param {number} depth
         * @returns {WirePlanNode}
         */
        function copyNode(raw, label, depth) {
            exact(raw, label, ['id', 'op', 'color', 'overviewLabel', 'label', 'fields', 'children', 'inputLabels']);
            if (depth > MAX_TREE_DEPTH) {
                throw new Error('Invalid decoded trace payload tree: depth limit exceeded');
            }
            if (facts.nodes + facts.fields + references >= MAX_TREE_ROWS) {
                throw new Error('Invalid decoded trace payload tree: row limit exceeded');
            }
            facts.nodes++;
            const nodeId = raw.id === undefined ? /** @type {PlanNodeId} */ ('') : /** @type {TraceStableId<'plan-node'>} */ (id(raw.id, label + '.id'));
            if (nodeId && planNodeIds.has(nodeId)) {
                throw new Error('Invalid decoded trace payload: duplicate plan node identity');
            }
            if (nodeId) planNodeIds.add(nodeId);
            const rawFields = array(raw.fields, label + '.fields', MAX_TREE_ROWS);
            if (rawFields.length > MAX_TREE_ROWS - facts.nodes - facts.fields - references) {
                throw new Error('Invalid decoded trace payload tree: row limit exceeded');
            }
            facts.fields += rawFields.length;
            facts.hasFields = facts.hasFields || rawFields.length > 0;
            /** @type {Set<TraceFieldKey>} */
            const fieldKeys = new Set();
            const fields = rawFields.map(/** @returns {WirePlanField} */ function(item, index) {
                const fieldLabel = label + '.fields[' + index + ']';
                const rawField = object(item, fieldLabel);
                const list = Object.prototype.hasOwnProperty.call(rawField, 'members');
                exact(rawField, fieldLabel, list ? ['key', 'members'] : ['key', 'value', 'details', 'note']);
                const key = /** @type {TraceFieldKey} */ (/** @type {TraceStableId<'field'>} */ (id(rawField.key, fieldLabel + '.key')));
                if (fieldKeys.has(key)) {
                    throw new Error(
                        'Invalid decoded trace payload ' + label +
                        ': duplicate field key ' + key
                    );
                }
                fieldKeys.add(key);
                if (list) return memberField(key, rawField.members, fieldLabel + '.members');
                const uses = symbols.size ? /** @type {SymbolUse[]} */ ([]) : undefined;
                const fieldValue = displayText(rawField.value, fieldLabel + '.value', MAX_STRING_CHARS, uses);
                if (fieldValue.length > 0 && pinnedFieldKeys.has(key)) {
                    facts.hasPinnedValues = true;
                }
                /** @type {WirePlanField} */
                const field = { key, value: fieldValue, ...(uses?.length && { uses }) };
                if (rawField.note !== undefined) {
                    if (rawField.details !== undefined) return invalid(fieldLabel, 'a note or detail widgets');
                    field.note = displayText(rawField.note, fieldLabel + '.note', MAX_STRING_CHARS);
                }
                if (rawField.details !== undefined) {
                    field.details = copyWidgets(
                        rawField.details,
                        fieldLabel + '.details',
                        1
                    );
                }
                return field;
            });
            const uses = symbols.size ? /** @type {SymbolUse[]} */ ([]) : undefined;
            /** @type {WirePlanNode} */
            const node = {
                id: nodeId,
                op: string(raw.op, label + '.op'),
                label: displayText(raw.label, label + '.label', MAX_STRING_CHARS, uses),
                ...(uses && { uses }),
                fields,
                children: []
            };
            if (raw.overviewLabel !== undefined) {
                node.overviewLabel = string(raw.overviewLabel, label + '.overviewLabel');
            }
            if (raw.color !== undefined) {
                const color = raw.color;
                if (color !== 'blue' && color !== 'teal' && color !== 'violet' && color !== 'amber' && color !== 'rose') {
                    return invalid(label + '.color', 'a supported operator color');
                }
                node.color = color;
            }
            if (nodeId) nodesById.set(nodeId, node);
            else {
                node.generatedId = true;
                anonymous.push(node);
            }
            return node;
        }

        const rawRoot = object(input, 'tree');
        const root = copyNode(rawRoot, 'tree', 1);
        /** @type {PendingNode[]} */
        const stack = [{ raw: rawRoot, node: root, depth: 1, label: 'tree' }];
        while (stack.length) {
            const frame = /** @type {PendingNode} */ (stack.pop());
            const rawChildren = array(
                frame.raw.children,
                frame.label + '.children',
                MAX_TREE_ROWS
            );
            if (frame.depth >= MAX_TREE_DEPTH && rawChildren.length) {
                throw new Error('Invalid decoded trace payload tree: depth limit exceeded');
            }
            if (frame.raw.inputLabels !== undefined) {
                const label = frame.label + '.inputLabels';
                const labels = array(frame.raw.inputLabels, label, MAX_TREE_ROWS);
                if (labels.length !== rawChildren.length) {
                    return invalid(label, 'one label per child input');
                }
                frame.node.inputLabels = labels.map(function(value, index) {
                    const itemLabel = label + '[' + index + ']';
                    const text = string(value, itemLabel);
                    if (!text.length) return invalid(itemLabel, 'a non-empty input label');
                    return text;
                });
            }
            /** @type {PendingNode[]} */
            const pendingChildren = [];
            for (let index = 0; index < rawChildren.length; index++) {
                const childLabel = frame.label + '.children[' + index + ']';
                const rawChild = object(rawChildren[index], childLabel);
                if ('ref' in rawChild) {
                    exact(rawChild, childLabel, ['ref']);
                    if (facts.nodes + facts.fields + ++references > MAX_TREE_ROWS) {
                        throw new Error('Invalid decoded trace payload tree: row limit exceeded');
                    }
                    frame.node.children.push({ ref: /** @type {TraceStableId<'plan-node'>} */ (id(rawChild.ref, childLabel + '.ref')) });
                    continue;
                }
                const child = copyNode(rawChild, childLabel, frame.depth + 1);
                frame.node.children.push(child);
                pendingChildren.push({
                    raw: rawChild,
                    node: child,
                    depth: frame.depth + 1,
                    label: childLabel
                });
            }
            for (let index = pendingChildren.length - 1; index >= 0; index--) {
                stack.push(pendingChildren[index]);
            }
        }
        // Allocate only after every explicit ID is known. Generated addresses
        // cannot collide with producer IDs and are never cross-snapshot anchors.
        let nextAnonymousId = 0;
        for (const node of anonymous) {
            do { node.id = /** @type {PlanNodeId} */ (('local:' + nextAnonymousId++)); }
            while (planNodeIds.has(node.id));
        }

        /**
         * @param {WirePlanNode | PlanReference} child
         * @returns {WirePlanNode}
         */
        function resolve(child) {
            if (!('ref' in child)) return child;
            const node = nodesById.get(child.ref);
            if (node === undefined) throw new Error('Invalid decoded trace payload: unknown plan reference');
            return node;
        }

        // Validate graph depth, not just serialization depth. A reference can
        // otherwise hide a cycle or a much longer path than the nested input.
        /** @type {Map<PlanNodeId, number>} */
        const heights = new Map();
        /** @type {Set<PlanNodeId>} */
        const visiting = new Set([root.id]);
        const pending = [{ node: root, next: 0, height: 1 }];
        while (pending.length) {
            const frame = pending[pending.length - 1];
            if (frame.next < frame.node.children.length) {
                const child = resolve(frame.node.children[frame.next]);
                const height = heights.get(child.id);
                if (height === undefined) {
                    if (visiting.has(child.id)) throw new Error('Invalid decoded trace payload: cyclic plan reference');
                    if (pending.length >= MAX_PATH_DEPTH) {
                        throw new Error('Invalid decoded trace payload tree: path depth limit exceeded');
                    }
                    visiting.add(child.id);
                    pending.push({ node: child, next: 0, height: 1 });
                    continue;
                }
                frame.height = Math.max(frame.height, height + 1);
                if (frame.height > MAX_PATH_DEPTH) {
                    throw new Error('Invalid decoded trace payload tree: path depth limit exceeded');
                }
                frame.next++;
            } else {
                heights.set(frame.node.id, frame.height);
                visiting.delete(frame.node.id);
                pending.pop();
            }
        }

        // One definition at the first logical occurrence, references thereafter.
        // This compact spanning-tree form never unfolds all paths through a DAG.
        /** @type {WirePlanNode} */
        const canonical = { ...root, children: [] };
        /** @type {Set<PlanNodeId>} */
        const seen = new Set([root.id]);
        const projection = [{ source: root, target: canonical, next: 0 }];
        while (projection.length) {
            const frame = projection[projection.length - 1];
            if (frame.next === frame.source.children.length) {
                projection.pop();
                continue;
            }
            const child = resolve(frame.source.children[frame.next++]);
            if (seen.has(child.id)) {
                frame.target.children.push({ ref: child.id });
            } else {
                seen.add(child.id);
                /** @type {WirePlanNode} */
                const target = { ...child, children: [] };
                frame.target.children.push(target);
                projection.push({ source: child, target, next: 0 });
            }
        }
        return canonical;
    }

    /**
     * @param {unknown} input
     * @returns {WireInfoPanel}
     */
    function copyInfoPanel(input) {
        const source = object(input, 'infoPanel');
        exact(source, 'infoPanel', ['tabs']);
        const rawTabs = array(source.tabs, 'infoPanel.tabs', MAX_INFO_TABS);
        facts.hasInfo = rawTabs.length > 0;
        return {
            tabs: rawTabs.map(/** @returns {WireInfoTab} */ function(item, index) {
                const tabLabel = 'infoPanel.tabs[' + index + ']';
                const rawTab = object(item, tabLabel);
                exactTargetOwner(rawTab, tabLabel, ['title', 'widgets']);
                /** @type {WireInfoTab} */
                const tab = {
                    title: string(rawTab.title, tabLabel + '.title'),
                    widgets: copyWidgets(rawTab.widgets, tabLabel + '.widgets', 1)
                };
                return copyTargetOwner(rawTab, tab, tabLabel);
            })
        };
    }

    /**
     * @param {unknown} value
     * @returns {InfoSymbolSection}
     */
    function copySymbols(value) {
        const table = object(value, 'symbols');
        exact(table, 'symbols', ['title', 'headers', 'rows']);

        /**
         * @param {unknown} value
         * @param {string} label
         * @returns {string}
         */
        function plain(value, label) {
            if (typeof value !== 'string') return invalid(label, 'literal text');
            return string(value, label);
        }
        const title = plain(table.title, 'symbols.title');
        const headers = array(table.headers, 'symbols.headers', 3).map(item => plain(item, 'symbols.header'));
        const entries = array(table.rows, 'symbols.rows', MAX_TARGETS);
        if (!title || headers.length !== 3 || !entries.length) return invalid('symbols', 'a title, three headers and rows');
        addCollectionItems(entries.length, 'symbols.rows');
        /** @type {PlanSymbol[]} */
        const rows = [];
        for (const raw of entries) {
            const row = array(raw, 'symbol', 3);
            const slot = row[0];
            if (row.length !== 3 || typeof slot !== 'number' || !Number.isSafeInteger(slot) || slot < 0 ||
                slot >= spellings.length) return invalid('symbol', 'a binding, definition and detail');
            const [key, name] = spellings[slot];
            if (!key || symbols.has(key)) return invalid('symbol', 'a unique, nonempty ID');
            /** @type {PlanSymbol} */
            const item = { id: plain(key, 'symbol.id'), name: plain(name, 'symbol.name'),
                detail: plain(row[2], 'symbol.detail') };
            if (row[1] !== '') {
                item.definition = /** @type {TraceStableId<'plan-node'>} */ (id(row[1], 'symbol.definition'));
                addTarget({ type: 'node', nodeId: item.definition }, 'symbol.definition');
            } else if (++facts.targets > MAX_TARGETS) return invalid('symbols', 'fewer symbols');
            symbols.set(key, item);
            rows.push(item);
        }
        return { type: 'symbols', title, headers, rows };
    }

    const source = object(value, 'root');
    if (expected.bindingMode !== undefined) {
        const mode = expected.bindingMode;
        names = array(source.bindings, 'bindings', MAX_COLLECTION_ITEMS).map(item => {
            const row = array(item, 'binding', 4);
            if (row.length < 3 || !row.every(x => typeof x === 'string' && x.length <= MAX_STRING_CHARS)) {
                return invalid('binding', 'three text spellings and an optional description');
            }
            if (source.symbols !== undefined) spellings.push([/** @type {string} */ (row[1]), /** @type {string} */ (row[2])]);
            descriptions.push(row.length === 4 ? /** @type {string} */ (row[3]) : '');
            return /** @type {string} */ (row[mode]);
        });
    }
    const hasTree = Object.prototype.hasOwnProperty.call(source, 'tree');
    const hasText = Object.prototype.hasOwnProperty.call(source, 'text');
    if (!hasTree && !hasText) {
        return invalid('root', 'tree or text');
    }
    if (hasText !== (expected.kind === 'text' || expected.text === true)) {
        throw new Error('Decoded trace payload text representation does not match its tile record');
    }

    // Full source documents are bounded by the decoded payload limit. The
    // smaller per-string limit still applies to labels, fields and widgets.

    /**
     * @param {unknown} input
     * @returns {string}
     */
    function bodyText(input) {
        return displayText(input, 'text', TRACE_LIMITS.decodedBlockBytes);
    }

    /** @type {WireTilePayload} */
    let result;
    if (hasTree) {
        exact(source, 'root', names ? ['tree', 'text', 'infoPanel', 'bindings', 'symbols'] : ['tree', 'text', 'infoPanel']);
        if (expected.kind !== 'plan') return invalid('root', 'a text payload');
        const index = source.symbols === undefined ? undefined : copySymbols(source.symbols);
        /** @type {WirePlanPayload} */
        const plan = { tree: copyPlanTree(source.tree) };
        if (graphKeys.size) return invalid('fields', 'comparison keys only on plan info graphs');
        if (hasText) plan.text = bodyText(source.text);
        if (source.infoPanel !== undefined) plan.infoPanel = copyInfoPanel(source.infoPanel);
        if (index) {
            if ((plan.infoPanel?.tabs.length ?? 0) >= MAX_INFO_TABS) return invalid('symbols', 'space for index tab');
            facts.hasInfo = true;
            plan.symbols = index;
        }
        result = plan;
    } else {
        exact(source, 'root', ['text', 'infoPanel', 'language']);
        if (expected.kind !== 'text') return invalid('root', 'a plan payload');
        /** @type {WireTextPayload} */
        const textPayload = { text: bodyText(source.text) };
        if (source.language !== undefined) {
            if (source.language !== 'sql') return invalid('language', 'sql');
            textPayload.language = 'sql';
        }
        if (source.infoPanel !== undefined) {
            textPayload.infoPanel = copyInfoPanel(source.infoPanel);
        }
        result = textPayload;
    }

    for (const pending of pendingTargets) {
        if (!planNodeIds.has(pending.target.nodeId)) {
            throw new Error(
                'Invalid decoded trace payload ' + pending.label +
                ': target references an unknown plan node'
            );
        }
    }
    if (expected.nodeCount !== (expected.kind === 'plan' ? facts.nodes : null)) {
        throw new Error('Decoded trace payload node count does not match its tile record');
    }
    if (expected.fields !== facts.hasFields ||
            expected.pinned !== facts.hasPinnedValues ||
            expected.info !== facts.hasInfo) {
        throw new Error('Decoded trace payload features do not match its tile record');
    }
    return result;
}

export { validateTracePayload };
