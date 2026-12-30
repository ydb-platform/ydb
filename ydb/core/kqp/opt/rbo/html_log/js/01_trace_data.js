/** @import { InfoSection, InfoSwitcherOption, InfoTab, PlanFieldRow, PlanNode } from './types/model' */
/** @import { ProjectedTilePayload, TraceBrotliDecoder, TraceFieldRow, TracePayloadEnvelope } from './types/model' */
/** @import { WireInfoPanel, WireInfoSwitcherOption, WireInfoWidget, WirePlanNode } from './types/model' */
/** @import { WireTilePayload } from './types/model' */

/* Optimizer trace schema-v3 boundary and decoded-body store. */

const TRACE_SCHEMA_VERSION = 3;
// The single JS source of protocol limits. The C++ writer enforces the same
// values (tests/unit/build_contract.test.js); worker sources receive this
// object through their prelude.
const TRACE_LIMITS = Object.freeze({
    blockSourceChars: 64 * 1024 * 1024,
    compressedBytes: 48 * 1024 * 1024,
    decodedBlockBytes: 48 * 1024 * 1024,
    documentRawPayloadBytes: 128 * 1024 * 1024,
    records: 2_000_000,
    stages: 100_000,
    groups: 500_000,
    stringChars: 1024 * 1024,
    collectionItems: 1_000_000,
    treeNodes: 100_000,
    treeRows: 100_000,
    treeDepth: 256,
    pathDepth: 2048,
    widgets: 100_000,
    widgetDepth: 64,
    infoTabs: 256,
    graphNodes: 150,
    graphEdges: 300,
    targets: 100_000
});

/** @returns {typeof globalThis} */
function traceDataGlobal() {
    return globalThis;
}

const optimizerTraceBrotliDecoder = (
    /** @type {typeof globalThis & { OptimizerTraceBrotliDecoder: TraceBrotliDecoder }} */ (globalThis)
).OptimizerTraceBrotliDecoder;

/**
 * @param {TracePayloadEnvelope} payload
 * @param {number} maximumDecodedBytes
 * @param {number} maximumCompressedBytes
 * @returns {{ value: WireTilePayload; rawBytes: number }}
 */
function decodeTracePayloadEnvelope(payload, maximumDecodedBytes, maximumCompressedBytes) {
    const input = payload.body;
    const outputLength = Math.floor(input.length * 6 / 8);
    if (outputLength > maximumCompressedBytes) {
        throw new Error('Compressed trace payload exceeds the byte limit');
    }
    const alphabet = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_';
    const output = new Uint8Array(outputLength);
    let buffer = 0;
    let bits = 0;
    let offset = 0;
    for (let i = 0; i < input.length; i++) {
        buffer = (buffer << 6) | alphabet.indexOf(input.charAt(i));
        bits += 6;
        if (bits >= 8) {
            bits -= 8;
            output[offset++] = (buffer >> bits) & 255;
        }
    }
    const declaredBytes = payload.rawBytes;
    if (declaredBytes > maximumDecodedBytes) {
        throw new Error('Decoded trace payload exceeds the byte limit');
    }
    const bytes = optimizerTraceBrotliDecoder.decodeWithLimit(output, declaredBytes);
    if (bytes.byteLength > maximumDecodedBytes) {
        throw new Error('Decoded trace payload exceeds the byte limit');
    }
    if (bytes.byteLength !== declaredBytes) {
        throw new Error('Decoded trace payload size does not match rawBytes');
    }
    const value = /** @type {WireTilePayload} */ (JSON.parse(
        new TextDecoder('utf-8', { fatal: true }).decode(bytes)
    ));
    return { value: value, rawBytes: bytes.byteLength };
}

/** @type {typeof decodeTracePayloadEnvelope} */
function decodePreviewPayloadEnvelope(...args) {
    optimizerTraceBrotliDecoder.usePortableDecoder(instantiatePortableBrotli);
    return decodeTracePayloadEnvelope(...args);
}

const TraceModel = (function() {
    /**
     * @template T
     * @param {T} root
     * @returns {T}
     */
    function freezeOwnedGraph(root) {
        if (typeof root !== 'object' || root === null) return root;
        /** @type {object[]} */
        const pending = [root];
        /** @type {WeakSet<object>} */
        const visited = new WeakSet();
        while (pending.length) {
            const value = /** @type {object} */ (pending.pop());
            if (visited.has(value)) continue;
            visited.add(value);
            for (const child of Object.values(value)) {
                if (typeof child === 'object' && child !== null) pending.push(child);
            }
            Object.freeze(value);
        }
        return root;
    }

    /**
     * @param {WireInfoWidget[]} widgets
     * @returns {InfoSection[]}
     */
    function projectWidgets(widgets) {
        return widgets.map(projectWidget);
    }

    /**
     * @param {WireInfoSwitcherOption} option
     * @returns {InfoSwitcherOption}
     */
    function projectSwitcherOption(option) {
        return {
            title: option.title,
            widgets: projectWidgets(option.widgets)
        };
    }

    /**
     * @param {[WireInfoSwitcherOption, ...WireInfoSwitcherOption[]]} options
     * @returns {[InfoSwitcherOption, ...InfoSwitcherOption[]]}
     */
    function projectSwitcherOptions(options) {
        return [
            projectSwitcherOption(options[0]),
            ...options.slice(1).map(projectSwitcherOption)
        ];
    }

    /**
     * @param {WireInfoWidget} widget
     * @returns {InfoSection}
     */
    function projectWidget(widget) {
        switch (widget.type) {
            case 'text': {
                const { text, wrap, lineNumbers, ...section } = widget;
                const projectedWrap = wrap !== false;
                return {
                    ...section,
                    content: text,
                    wrap: projectedWrap,
                    lineNumbers: !projectedWrap && lineNumbers === true
                };
            }
            case 'table':
                return widget;
            case 'list': {
                const { ordered, items, ...section } = widget;
                return {
                    ...section,
                    ordered: ordered === true,
                    items: items.map(function(item) {
                        return { text: item.text, detail: item.detail ?? '' };
                    })
                };
            }
            case 'warning':
            case 'hypergraph':
                return widget;
            case 'graph': {
                const { graph, ...section } = widget;
                return {
                    ...section,
                    type: 'graphModel',
                    ...graph,
                    nodes: graph.nodes.map(function(node) {
                        const { title, ...projected } = node;
                        return { ...projected, label: title };
                    })
                };
            }
            case 'switcher': {
                const { options, ...section } = widget;
                return {
                    ...section,
                    options: projectSwitcherOptions(options)
                };
            }
        }
    }

    /**
     * @param {WireInfoPanel | undefined} panel
     * @returns {InfoTab[]}
     */
    function projectInfoPanel(panel) {
        if (!panel) return [];
        return panel.tabs.map(function(tab) {
            const { widgets, ...projected } = tab;
            return {
                ...projected,
                type: 'tab',
                hoverMode: 'preview',
                sections: projectWidgets(widgets)
            };
        });
    }

    /**
     * @param {WirePlanNode} root
     * @returns {PlanNode}
     */
    function projectPlanTree(root) {
        /**
         * @param {WirePlanNode} node
         * @returns {PlanNode}
         */
        function projectNode(node) {
            return {
                id: node.id,
                ...(node.generatedId ? { generatedId: /** @type {const} */ (true) } : {}),
                ...(node.inputLabels ? { inputLabels: node.inputLabels.slice() } : {}),
                op: node.op,
                ...(node.color ? { color: node.color } : {}),
                ...(node.overviewLabel ? { overviewLabel: node.overviewLabel } : {}),
                l: node.label,
                ...(node.uses && { uses: node.uses }),
                a: node.fields.map(function(field) {
                    /** @type {PlanFieldRow} */
                    const row = { key: field.key, value: field.value };
                    if (field.uses) row.uses = field.uses;
                    if (field.note) row.note = field.note;
                    if (field.details) row.details = projectWidgets(field.details);
                    return row;
                }),
                c: []
            };
        }

        const projectedRoot = projectNode(root);
        /** @type {Array<{ wire: WirePlanNode; projected: PlanNode }>} */
        const stack = [{
            wire: root,
            projected: projectedRoot
        }];
        while (stack.length) {
            const frame = stack[stack.length - 1];
            stack.length--;
            for (let index = 0; index < frame.wire.children.length; index++) {
                const wireChild = frame.wire.children[index];
                if ('ref' in wireChild) {
                    frame.projected.c.push({ ref: wireChild.ref });
                    continue;
                }
                const projectedChild = projectNode(wireChild);
                frame.projected.c.push(projectedChild);
                stack.push({ wire: wireChild, projected: projectedChild });
            }
        }
        return projectedRoot;
    }

    /**
     * @param {WireTilePayload} raw
     * @returns {ProjectedTilePayload}
     */
    function projectDecodedPayload(raw) {
        const info = projectInfoPanel(raw.infoPanel);
        if (raw.tree !== undefined) {
            if (raw.symbols) info.push({
                title: raw.symbols.title, type: 'tab', hoverMode: 'preview', sections: [raw.symbols]
            });
            return freezeOwnedGraph({ type: 'plan', tree: projectPlanTree(raw.tree), info,
                ...(raw.text === undefined ? {} : { text: raw.text }) });
        }
        return freezeOwnedGraph({ type: 'text', text: raw.text, info, ...(raw.language ? { language: raw.language } : {}) });
    }

    /**
     * @param {TraceFieldRow} row
     * @returns {string}
     */
    function fieldRowKey(row) { return row.key; }

    /**
     * @param {TraceFieldRow} row
     * @returns {string}
     */
    function fieldRowValue(row) { return row.value; }

    /**
     * @param {TraceFieldRow} row
     * @returns {InfoSection[]}
     */
    function fieldRowDetails(row) {
        return row.details ?? [];
    }

    /**
     * @param {TraceFieldRow} row
     * @returns {string}
     */
    function fieldRowFieldKey(row) {
        return row.fieldKey ?? '';
    }

    /**
     * @param {TraceFieldRow} row
     * @returns {boolean}
     */
    function fieldRowHasDetails(row) {
        return fieldRowDetails(row).length > 0;
    }

    // A selected diagram can live inside one or more switchers. Resolve
    // from the item ID on both sides of the CLI/viewer boundary. Saved
    // links never get to supply unchecked switcher indexes.

    /**
     * @param {InfoSection} section
     * @param {'graphNode' | 'graphEdge'} kind
     * @param {string} id
     * @returns {Array<Array<{ option: number; section: number }>>}
     */
    function infoGraphPaths(
        section, kind, id
    ) {
        if (section.type === 'switcher') {
            return section.options.flatMap((choice, option) =>
                choice.widgets.flatMap((item, index) =>
                    infoGraphPaths(item, kind, id).map(rest => [{ option, section: index }, ...rest])));
        }
        if (section.type !== 'graphModel' && section.type !== 'hypergraph') return [];
        const node = kind === 'graphNode';
        const found = (node ? section.nodes : section.edges).find(link => link.id === id);
        return found && (found.primaryTarget || node && found.targets?.length === 1 && found.targets[0].type === 'node') ? [[]] : [];
    }

    /**
     * @param {InfoSection | InfoTab} section
     * @returns {boolean}
     */
    function infoSectionHasContent(section) {
        switch (section.type) {
            case 'tab':
                return infoSectionsHaveContent(section.sections);
            case 'switcher':
                return section.options.some(function(option) {
                    return infoSectionsHaveContent(option.widgets);
                });
            case 'text':
                return section.content.length > 0;
            case 'symbols':
            case 'table':
                return section.rows.length > 0;
            case 'list':
                return section.items.some(function(item) {
                    return Boolean(item.text || item.detail);
                });
            case 'warning':
                return Boolean(section.message || section.details);
            case 'hypergraph':
            case 'graphModel':
                return Boolean(section.nodes.length || section.edges.length);
        }
    }

    /**
     * @param {ReadonlyArray<InfoSection | InfoTab>} sections
     * @returns {boolean}
     */
    function infoSectionsHaveContent(sections) {
        return sections.some(infoSectionHasContent);
    }

    return {
        fieldRowDetails,
        fieldRowFieldKey,
        fieldRowHasDetails,
        fieldRowKey,
        fieldRowValue,
        infoGraphPaths,
        infoSectionsHaveContent,
        projectDecodedPayload
    };
})();

export {
    TRACE_LIMITS,
    TRACE_SCHEMA_VERSION,
    TraceModel,
    decodePreviewPayloadEnvelope,
    decodeTracePayloadEnvelope,
    optimizerTraceBrotliDecoder,
    traceDataGlobal
};
