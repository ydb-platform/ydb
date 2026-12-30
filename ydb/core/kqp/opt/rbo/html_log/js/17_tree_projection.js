import { planGraphIndex, planNodeDecorationKey, planEdgeDecorationKey, resolvePlanChild } from './01_plan_graph.js';
import { RuleRefs, TraceStore } from './02_trace_store.js';
import { htmlEscape } from './04_core_services.js';
import { traceIconSvg } from './06_icons.js';
import { currentTraceStore, traceNodeFields, tracePlanTree } from './12_trace_access.js';
import {
    activePinnedFieldKeys,
    effectiveRuleFeature,
    pinnedFieldCount,
    pinnedFieldWidthForKey,
    traceNodeFieldRows,
    tracePinnedFieldKey,
    tracePinnedFieldName,
    tracePinnedFieldValue
} from './12_trace_field_preferences.js';
import { planLabelSyntax, symbolSyntax } from './06_syntax.js';
import { TraceSearchMarkup, symbolSourceAttrs } from './16_search_markup.js';
import { planViewMode } from './17_plan_view_state.js';
import { commonDiffPrefixLength, commonDiffSuffixLength } from './17_plan_diff_projection.js';
import {
    TREE_CONNECTOR_CELL_PX,
    TREE_CONNECTOR_LINE_X,
    TREE_CONNECTOR_PX,
    TREE_LABEL_CHAR_PX,
    treeEstimateTextWidth,
    TREE_MAX_WIDTH_PX,
    TREE_MAX_PROJECTED_ROWS,
    TREE_META_KEY_ALIGN_CAP_CH,
    TREE_META_ROW_HEIGHT,
    TREE_NODE_ROW_HEIGHT,
    TreeExpansionLimitError,
    treeRowModelFieldRowsVisible,
    treeRowModelNodeCollapsed,
    treeOccurrenceId,
    treeSessionForRule
} from './17_tree_model.js';

/** @import { PlanDiffFieldChange, PlanDiffFieldChanges, PlanDiffSide } from './types/comparison' */
/** @import { PlanNode, PlanNodeId, RuleRef, TraceFieldRow } from './types/model' */
/** @import { PlanDiffRowDecoration, PlanGraphMetadataSource } from './types/plans' */
/** @import { RuleFeature } from './types/runtime' */
/** @import { IndexedTraceFieldRow, RuleFeatureButtonState, TreeActionName, TreeAncestorSegment } from './types/tree' */
/** @import { TreeBuildFrame, TreeBuildOptions, TreeConnectorSegment, TreeFieldRow, TreeNodeRow } from './types/tree' */
/** @import { TreeProjection, TreeRenderState, TreeRow, TreeRowIndexes, TreeRowKey } from './types/tree' */
/** @import { TreeRowModel, TreeRowRange, TreeSearchContext, TreeSession, TreeViewportRange } from './types/tree' */

/* Plan-tree row modelling, bounded projection, and shared HTML rendering. */

/**
 * @param {TreeActionName} action
 * @returns {string}
 */
function treeActionAttr(action) {
    return ' data-trace-action="' + htmlEscape(action) + '"';
}

/**
 * @param {string} ruleKeyValue
 * @param {boolean} showPinned
 * @param {number} minWidth
 * @returns {string}
 */
function treePinnedHeaderHtml(
    ruleKeyValue,
    showPinned,
    minWidth,
    peerPinned = false
) {
    if ((!showPinned && !peerPinned) || pinnedFieldCount() === 0) return '';
    let html = '<div class="tree-pinned-header visible" id="pinhdr-' +
        htmlEscape(ruleKeyValue) + '" style="min-width:' +
        Math.max(1, minWidth) + 'px">';
    for (let col = 0; showPinned && col < pinnedFieldCount(); col++) {
        const label = tracePinnedFieldName(col);
        html += pinnedFieldHeaderCellHtml(
            col,
            htmlEscape(label),
            label,
            'Unpin field'
        );
    }
    return html +
        '<span style="width:16px;flex-shrink:0;display:inline-block"></span>' +
        '<span class="tree-plan-label">Plan</span></div>';
}

/**
 * @param {number} col
 * @returns {string}
 */
function pinnedFieldCellAttrs(col) {
    /** @type {readonly string[]} */
    const keys = activePinnedFieldKeys();
    const key = keys[col];
    return ' data-pinned-field-index="' + col + '"' +
        ' data-pinned-field-key="' + htmlEscape(key) + '"' +
        ' style="--pinned-field-width:' + pinnedFieldWidthForKey(key) + 'px"';
}

/**
 * @param {number} col
 * @param {string} labelHtml
 * @param {string} labelTitle
 * @param {string} unpinTitle
 * @returns {string}
 */
function pinnedFieldHeaderCellHtml(col, labelHtml, labelTitle, unpinTitle) {
    /** @type {readonly string[]} */
    const keys = activePinnedFieldKeys();
    const key = keys[col];
    const fixed = currentTraceStore().comparisonFields !== undefined;
    const html = '<span class="pinned-header-cell' + (fixed ? '' : ' has-unpin') + '"' +
        pinnedFieldCellAttrs(col) +
        '>' +
        '<span class="pinned-header-label" title="' + htmlEscape(labelTitle) +
        '">' + labelHtml + '</span>' +
        (fixed ? '' : '<button type="button" class="pinned-header-unpin" ' +
        'data-trace-action="unpin-field" data-pinned-field-key="' +
        htmlEscape(key) + '" title="' + htmlEscape(unpinTitle) +
        '" aria-label="' + htmlEscape(unpinTitle) + '">' +
        traceIconSvg('drawing-pin') + '</button>');
    return html +
        '<span class="pinned-header-resize" role="separator" ' +
        'aria-orientation="vertical" data-pinned-field-index="' + col + '" ' +
        'data-pinned-field-key="' + htmlEscape(key) + '" ' +
        'title="Drag to resize field" aria-label="Resize field"></span></span>';
}

/**
 * @param {RuleRef} ref
 * @param {PlanNodeId | null} nodeId
 * @returns {TreeSearchContext}
 */
function treeSearchContext(ref, nodeId) {
    /** @type {TreeSearchContext} */
    const context = {
        type: 'rule',
        si: ref.si,
        gi: ref.gi,
        ri: ref.ri
    };
    if (nodeId !== null) context.nodeId = nodeId;
    return context;
}

/**
 * @param {string} text
 * @param {string} query
 * @param {TreeSearchContext} context
 * @returns {string}
 */
function treeHighlight(text, query, context) {
    return TraceSearchMarkup.highlight(
        text,
        query,
        'label',
        TraceSearchMarkup.contextTargetId('label', context)
    );
}

/**
 * @param {PlanNode} node
 * @param {boolean} showPinned
 * @returns {IndexedTraceFieldRow[]}
 */
function treeFieldRows(node, showPinned) {
    return traceNodeFieldRows(node, showPinned);
}

/**
 * @param {TraceFieldRow} row
 * @returns {string}
 */
function treeFieldRowKey(row) {
    return TraceStore.fieldRowKey(row);
}

/**
 * @param {TraceFieldRow} row
 * @returns {string}
 */
function treeFieldRowValue(row) {
    return TraceStore.fieldRowValue(row);
}

/**
 * @param {TraceFieldRow} row
 * @returns {string}
 */
function treeFieldRowFieldKey(row) {
    return TraceStore.fieldRowFieldKey(row);
}

/**
 * @param {readonly TreeConnectorSegment[]} prefixes
 * @param {number} rowHeight
 * @returns {string}
 */
function treeConnectorPath(prefixes, rowHeight) {
    /** @type {string[]} */
    const path = [];
    const mid = rowHeight / 2;
    for (let i = 0; i < prefixes.length; i++) {
        const x = i * TREE_CONNECTOR_CELL_PX + TREE_CONNECTOR_LINE_X;
        const right = (i + 1) * TREE_CONNECTOR_CELL_PX;
        if (prefixes[i] === 'pipe') {
            path.push('M' + x + ' 0V' + rowHeight);
        } else if (prefixes[i] === 'branch') {
            path.push('M' + x + ' 0V' + rowHeight + 'M' + x + ' ' + mid + 'H' + right);
        } else if (prefixes[i] === 'elbow') {
            path.push('M' + x + ' 0V' + mid + 'M' + x + ' ' + mid + 'H' + right);
        }
    }
    return path.join('');
}

/**
 * @param {readonly TreeConnectorSegment[]} prefixes
 * @param {number} rowHeight
 * @param {string} extraClass
 * @returns {string}
 */
function renderTreeConnectorSvg(prefixes, rowHeight, extraClass) {
    if (!prefixes.length) return '';
    const width = prefixes.length * TREE_CONNECTOR_CELL_PX;
    const path = treeConnectorPath(prefixes, rowHeight);
    if (!path) {
        return '<span class="tree-connector-spacer" style="width:' + width + 'px"></span>';
    }
    return '<svg class="tree-connector-run' + (extraClass ? ' ' + extraClass : '') +
        '" width="' + width + '" height="' + rowHeight +
        '" viewBox="0 0 ' + width + ' ' + rowHeight +
        '" aria-hidden="true" focusable="false">' +
        '<path class="tree-connector-path" d="' + path + '"></path></svg>';
}

/**
 * @param {readonly TreeAncestorSegment[]} parentPrefix
 * @param {'branch' | 'elbow'} branchType
 * @returns {string}
 */
function renderTreeNodeConnectors(parentPrefix, branchType) {
    /** @type {TreeConnectorSegment[]} */
    const prefixes = parentPrefix.slice();
    prefixes.push(branchType);
    return renderTreeConnectorSvg(
        prefixes,
        TREE_NODE_ROW_HEIGHT,
        'tree-node-connectors'
    );
}

/**
 * @param {readonly TreeAncestorSegment[]} prefixes
 * @param {boolean} hasChildren
 * @param {boolean} collapsed
 * @returns {string}
 */
function renderTreeMetaConnectors(prefixes, hasChildren, collapsed) {
    /** @type {TreeConnectorSegment[]} */
    const draw = prefixes.slice();
    if (hasChildren && !collapsed) draw.push('pipe');
    if (!draw.length) return '';
    const layoutWidth = prefixes.length * TREE_CONNECTOR_CELL_PX;
    const drawWidth = Math.max(draw.length * TREE_CONNECTOR_CELL_PX, TREE_CONNECTOR_CELL_PX);
    return '<span class="tree-connector-meta-run" style="width:' + layoutWidth + 'px">' +
        '<svg class="tree-connector-run tree-meta-connectors" width="' + drawWidth +
        '" height="' + TREE_META_ROW_HEIGHT + '" viewBox="0 0 ' + drawWidth + ' ' +
        TREE_META_ROW_HEIGHT + '" aria-hidden="true" focusable="false">' +
        '<path class="tree-connector-path" d="' +
        treeConnectorPath(draw, TREE_META_ROW_HEIGHT) + '"></path></svg></span>';
}

/**
 * @param {TreeRow} row
 * @param {TreeRowModel} model
 * @returns {TreeNodeRow}
 */
function treeNodeRowFor(row, model) {
    return row.kind === 'node'
        ? row
        : /** @type {TreeNodeRow} */ (model.rows[row.nodeRowIndex]);
}

/**
 * @param {TreeRow} row
 * @param {TreeRowModel} model
 * @returns {TreeAncestorSegment[]}
 */
function projectTreeConnectorPrefix(row, model) {
    /** @type {TreeAncestorSegment[]} */
    const connectorPrefix = [];
    let nodeRow = treeNodeRowFor(row, model);
    while (!nodeRow.isRoot) {
        connectorPrefix.push(nodeRow.isLast ? 'space' : 'pipe');
        nodeRow = /** @type {TreeNodeRow} */ (model.rows[nodeRow.parentNodeRowIndex]);
    }
    connectorPrefix.reverse();
    return connectorPrefix;
}

/**
 * @param {TreeNodeRow} row
 * @param {TreeBuildOptions} options
 * @returns {number}
 */
function treeRowModelEstimateNodeWidth(row, options) {
    const connectors = row.isRoot
        ? 16
        : row.depth * TREE_CONNECTOR_PX + 16;
    const changes = unpinnedChanges(options.rowDecorations?.get(row.decorationKey)?.fieldChanges, options.showPinned);
    return Math.ceil(options.pinnedWidth + connectors + 24 + treeEstimateTextWidth(row.node.l) +
        (row.sharedIndex === null ? 0 : 36) +
        (changes ? 18 + treeEstimateTextWidth(diffFieldChangeSummary(changes).text) * DIFF_FIELD_CHIP_SCALE : 0));
}

// Show decision deltas even when unrelated statistics are pinned.

/**
 * @param {PlanDiffFieldChanges | null | undefined} changes
 * @param {boolean} showPinned
 * @returns {PlanDiffFieldChanges | null}
 */
function unpinnedChanges(
    changes, showPinned
) {
    if (!changes || !showPinned) return changes ?? null;
    const remaining = new Map(changes);
    for (const key of activePinnedFieldKeys()) remaining.delete(key);
    return remaining.size ? remaining : null;
}

const DIFF_FIELD_CHIP_SCALE = 11 / 12;
const DIFF_FIELD_CHIP_VALUE_CHARS = 24;
const DIFF_FIELD_CHIP_TITLE_CHARS = 2000;

/**
 * @param {PlanDiffFieldChanges} changes
 * @returns {{ readonly text: string; readonly title: string; readonly key: string }}
 */
function diffFieldChangeSummary(changes) {
    const definitions = new Map(traceNodeFields().map(field => [String(field.key), field]));
    const value = /** @param {boolean} present @param {string} text @param {number} limit @returns {string} */ (present, text, limit) =>
        !present ? '\u2205' : text.length > limit ? text.slice(0, limit - 1) + '\u2026' : text;
    const entries = Array.from(changes, ([key, change]) => {
        const definition = definitions.get(key);
        return { key, label: definition?.label ?? key, inline: !!definition?.inlineDiff, change };
    }).sort((a, b) => Number(b.inline) - Number(a.inline));
    const short = entries.map(({ label, change }) => label + ' ' +
        value(change.presentA, change.a, DIFF_FIELD_CHIP_VALUE_CHARS) + '\u2192' +
        value(change.presentB, change.b, DIFF_FIELD_CHIP_VALUE_CHARS));
    const title = entries.map(({ label, change }) => label + ': ' +
        value(change.presentA, change.a, DIFF_FIELD_CHIP_TITLE_CHARS) + ' \u2192 ' +
        value(change.presentB, change.b, DIFF_FIELD_CHIP_TITLE_CHARS)).join('\n');
    const key = entries[0].key;
    if (entries[0].inline) {
        const { change, label } = entries[0];
        const from = change.presentA ? value(true, change.a, DIFF_FIELD_CHIP_VALUE_CHARS) : '';
        const to = value(change.presentB, change.b, DIFF_FIELD_CHIP_VALUE_CHARS);
        // A shared type prefix already identifies the field. Keep side qualifiers.
        const namesField = /** @param {string} v */ (v) => v.startsWith(label) && /^[A-Z0-9]/.test(v.slice(label.length));
        const prefix = namesField(from) && namesField(to) ? '' : label + ' ';
        const summary = prefix + (from ? from + ' ' : '') + '\u2192 ' + to;
        return { text: summary + (entries.length > 1 ? ' +' + (entries.length - 1) : ''), title, key };
    }
    // Keep decision names scannable even for long, nested expressions.
    // The title retains both complete values, including absent counterparts.
    if (currentTraceStore().comparisonFields && (short.length > 1 || short[0].length > 24 ||
        !entries[0].change.presentA || !entries[0].change.presentB)) {
        return { text: entries[0].label + (entries.length > 1 ? ' +' + (entries.length - 1) : ''), title, key };
    }
    return { text: short.slice(0, 2).join(' \u00b7 ') + (short.length > 2 ? ' +' + (short.length - 2) : ''), title, key };
}

/**
 * @param {PlanNode} node
 * @param {PlanDiffFieldChanges | null} changes
 * @returns {string}
 */
function diffFieldChipHtml(node, changes) {
    if (!changes?.size) return '';
    const { key, text, title } = diffFieldChangeSummary(changes);
    const index = node.a.findIndex(field => field.key === key);
    const label = ' class="tree-diff-fields" title="' + htmlEscape(title) + '">' + htmlEscape(text);
    // An added or removed field has details on one side only.
    if (index < 0) return '<span' + label + '</span>';
    return '<button type="button" data-meta-index="' + index + '"' + treeActionAttr('open-metadata-details') +
        label + '</button>';
}

/**
 * @param {TreeFieldRow} row
 * @param {TreeNodeRow} nodeRow
 * @param {TreeBuildOptions} options
 * @returns {number}
 */
function treeRowModelEstimateFieldRowWidth(row, nodeRow, options) {
    const connectorDepth = nodeRow.isRoot ? 0 : nodeRow.depth;
    return Math.ceil(
        options.pinnedWidth +
        connectorDepth * TREE_CONNECTOR_PX +
        TREE_CONNECTOR_PX +
        18 +
        fieldRowKeyWidthCh(treeFieldRowKey(row.meta), row.keyAlignCh) * TREE_LABEL_CHAR_PX +
        treeEstimateTextWidth(treeFieldRowValue(row.meta)) +
        48
    );
}

/**
 * @param {readonly TreeRow[]} rows
 * @returns {TreeRowIndexes}
 */
function indexTreeRows(rows) {
    /** @type {Map<PlanNodeId, number>} */
    const nodeIndexById = new Map();
    /** @type {Map<PlanNodeId, TreeRowRange>} */
    const repeatedRows = new Map();
    /** @type {Map<TreeRowKey, number>} */
    const rowIndexByKey = new Map();
    /** @type {TreeNodeRow[]} */
    const ancestors = [];

    for (let i = 0; i < rows.length; i++) {
        const row = rows[i];
        rowIndexByKey.set(treeRowKey(row), i);
        if (row.kind !== 'node') continue;
        while (ancestors.length &&
                ancestors[ancestors.length - 1].depth >= row.depth) {
            const completed = ancestors[ancestors.length - 1];
            ancestors.length--;
            completed.subtreeEnd = i;
        }
        if (row.primary) nodeIndexById.set(row.node.id, i);
        else {
            const span = repeatedRows.get(row.node.id);
            if (span) span.end = i + 1;
            else repeatedRows.set(row.node.id, { start: i, end: i + 1 });
        }
        ancestors.push(row);
    }
    while (ancestors.length) {
        const finalNode = ancestors[ancestors.length - 1];
        ancestors.length--;
        finalNode.subtreeEnd = rows.length;
    }
    return { nodeIndexById, repeatedRows, rowIndexByKey };
}

/* Every visible node and field line is represented once in this model. */

/**
 * @param {PlanNode} tree
 * @param {TreeSession} session
 * @param {TreeBuildOptions} options
 * @returns {TreeRowModel}
 */
function buildTreeRows(tree, session, options) {
    /** @type {TreeRow[]} */
    const rows = [];
    let top = 0;
    let maxWidth = 1;
    const graph = planGraphIndex(tree);
    // Expanded shared occurrences repeat logical nodes; derive field rows once.
    /** @type {Map<PlanNode, IndexedTraceFieldRow[]>} */
    const fieldRowsByNode = new Map();
    /** @type {TreeBuildFrame[]} */
    const stack = [{
        node: tree,
        context: [],
        childIndex: 0,
        duplicateIndex: 0,
        parentNodeRowIndex: -1,
        depth: 0,
        isRoot: true,
        isLast: true
    }];

    while (stack.length) {
        const item = stack[stack.length - 1];
        stack.length--;
        const reference = 'ref' in item.node;
        const node = resolvePlanChild(graph, item.node);
        const parent = item.parentNodeRowIndex < 0 ? null : /** @type {TreeNodeRow} */ (rows[item.parentNodeRowIndex]);
        const context = reference && parent !== null
            ? [...item.context, parent.node.id, node.id, item.duplicateIndex] : item.context;
        const occurrenceId = treeOccurrenceId(node.id, context);

        const children = node.c;
        let fields = fieldRowsByNode.get(node);
        if (!fields) fieldRowsByNode.set(node, fields = treeFieldRows(node, options.showPinned));
        const collapsed = treeRowModelNodeCollapsed(session, occurrenceId, reference);
        const showFieldRows = treeRowModelFieldRowsVisible(session, occurrenceId, options.showFields && !reference);
        if (rows.length + 1 + (showFieldRows ? fields.length : 0) > TREE_MAX_PROJECTED_ROWS) {
            throw new TreeExpansionLimitError();
        }
        const nodeRowIndex = rows.length;
        /** @type {TreeNodeRow} */
        const nodeRow = {
            kind: 'node',
            node: node,
            occurrenceId,
            decorationKey: reference && parent !== null
                ? planEdgeDecorationKey(parent.node.id, item.childIndex) : planNodeDecorationKey(node.id),
            reference,
            primary: context.length === 0,
            sharedIndex: graph.shared.get(node.id) ?? null,
            uses: graph.uses.get(node.id) ?? 1,
            childIndex: item.childIndex,
            parentNodeRowIndex: item.parentNodeRowIndex,
            depth: item.depth,
            subtreeEnd: 0,
            isRoot: item.isRoot,
            isLast: item.isLast,
            hasChildren: children.length > 0,
            hasMeta: fields.length > 0,
            collapsed: collapsed,
            top: top,
            height: TREE_NODE_ROW_HEIGHT
        };
        rows.push(nodeRow);
        top += TREE_NODE_ROW_HEIGHT;
        maxWidth = Math.max(maxWidth, treeRowModelEstimateNodeWidth(nodeRow, options));

        if (fields.length && showFieldRows) {
            const keyAlignCh = fieldRowsBlockKeyAlignCh(fields);
            for (let mi = 0; mi < fields.length; mi++) {
                /** @type {TreeFieldRow} */
                const fieldRow = {
                    kind: 'fields',
                    node: node,
                    occurrenceId,
                    decorationKey: nodeRow.decorationKey,
                    meta: fields[mi],
                    nodeRowIndex: nodeRowIndex,
                    keyAlignCh: keyAlignCh,
                    hasChildren: children.length > 0,
                    collapsed: collapsed,
                    top: top,
                    height: TREE_META_ROW_HEIGHT
                };
                rows.push(fieldRow);
                top += TREE_META_ROW_HEIGHT;
                maxWidth = Math.max(
                    maxWidth,
                    treeRowModelEstimateFieldRowWidth(fieldRow, nodeRow, options)
                );
            }
        }

        if (collapsed || !children.length) continue;
        /** @type {Map<PlanNodeId, number>} */
        const duplicateCounts = new Map();
        const duplicateIndexes = children.map(child => {
            const id = 'ref' in child ? child.ref : child.id;
            const index = duplicateCounts.get(id) ?? 0;
            duplicateCounts.set(id, index + 1);
            return index;
        });
        for (let ci = children.length - 1; ci >= 0; ci--) {
            const isLast = ci === children.length - 1;
            stack.push({
                node: children[ci],
                context,
                childIndex: ci,
                duplicateIndex: duplicateIndexes[ci],
                parentNodeRowIndex: nodeRowIndex,
                depth: item.depth + 1,
                isRoot: false,
                isLast: isLast
            });
        }
    }

    return {
        sessionVersion: session.version,
        rows: rows,
        ...indexTreeRows(rows),
        totalHeight: Math.max(1, top),
        minWidth: Math.min(TREE_MAX_WIDTH_PX, Math.max(1, maxWidth))
    };
}

/* Whether a tree shows field rows on every node that has them (true), on
 * none (false), or on some (per-node overrides); null when no node has rows. */

/**
 * @param {PlanNode} tree
 * @param {TreeSession} session
 * @param {boolean} showFields
 * @param {boolean} showPinned
 * @returns {boolean | 'mixed' | null}
 */
function treeFieldRowsExpansion(tree, session, showFields, showPinned) {
    // Rule headers query this on every mount; test keys, not built field rows.
    /** @type {Set<string>} */
    const pinned = new Set(showPinned ? activePinnedFieldKeys() : []);
    let shown = false, hidden = false;
    for (const node of planGraphIndex(tree).nodes.values()) {
        if (!node.a.some(field => !pinned.has(field.key))) continue;
        if (treeRowModelFieldRowsVisible(session, treeOccurrenceId(node.id), showFields)) shown = true;
        else hidden = true;
        if (shown && hidden) return 'mixed';
    }
    return shown || hidden ? shown : null;
}

/* One meaning in every view: does this rule show its fields? Graph cards
 * follow the rule's Fields flag; a tree can show them on only some nodes. */

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @param {boolean} graph
 * @returns {RuleFeatureButtonState}
 */
function ruleFieldsButtonState(si, gi, ri, graph) {
    const showFields = effectiveRuleFeature(si, gi, ri, 'fields');
    const ref = RuleRefs.make(si, gi, ri);
    if (graph || planViewMode(ref) !== 'tree') return showFields;
    const store = currentTraceStore();
    const handle = TraceStore.rule(store, si, gi, ri).handle;
    if (TraceStore.payloadState(store, 'trees', handle).state !== TraceStore.PAYLOAD_STATES.RENDERED) return showFields;
    const showPinned = effectiveRuleFeature(si, gi, ri, 'pinned') && pinnedFieldCount() > 0;
    return treeFieldRowsExpansion(tracePlanTree(si, gi, ri), treeSessionForRule(ref), showFields, showPinned) ?? showFields;
}

/* `graph` selects the graph meaning for controls of a combined comparison,
 * which is always a graph whatever the rule's own view is. */

/**
 * @param {RuleFeature} feature
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {RuleFeatureButtonState}
 */
function ruleFeatureButtonState(
    feature,
    si,
    gi,
    ri,
    graph = false
) {
    if (feature === 'fields') return ruleFieldsButtonState(si, gi, ri, graph);
    if (feature === 'pinned' && pinnedFieldCount() === 0) return false;
    return effectiveRuleFeature(si, gi, ri, feature);
}

/**
 * @param {RuleFeature} feature
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {boolean}
 */
function ruleFeatureButtonActive(
    feature,
    si,
    gi,
    ri,
    graph = false
) {
    return ruleFeatureButtonState(feature, si, gi, ri, graph) === true;
}

/* Class and aria-pressed of a feature toggle for a state. */

/**
 * @param {RuleFeatureButtonState} state
 * @returns {{ readonly className: string; readonly pressed: string }}
 */
function ruleFeatureButtonStateAttrs(state) {
    return state === 'mixed'
        ? { className: ' mixed', pressed: 'mixed' }
        : { className: state ? ' active' : '', pressed: String(state) };
}

/**
 * @param {PlanDiffFieldChanges | null} fieldChanges
 * @param {string} key
 * @returns {PlanDiffFieldChange | null}
 */
function diffFieldChangeForKey(fieldChanges, key) {
    return fieldChanges?.get(key) ?? null;
}

/**
 * @param {PlanDiffFieldChange} change
 * @param {PlanDiffSide} side
 * @returns {boolean}
 */
function diffFieldSidePresent(change, side) {
    return side === 'a' ? change.presentA : change.presentB;
}

/**
 * @param {PlanDiffFieldChange} change
 * @param {PlanDiffSide} side
 * @returns {string}
 */
function diffFieldOtherValue(change, side) {
    return side === 'a' ? change.b : change.a;
}

/**
 * @param {string} value
 * @param {PlanDiffFieldChange | null} change
 * @param {PlanDiffSide | null} side
 * @param {PlanGraphMetadataSource | null} [source]
 * @returns {string}
 */
function diffFieldValueHtml(value, change, side, source) {
    let decoration = null;
    if (change && side) {
        if (!diffFieldSidePresent(change, side)) return '';
        const className = side === 'a' ? 'diff-label-del' : 'diff-label-add';
        if (!value) return '<span class="' + className + '">(empty)</span>';
        const other = diffFieldOtherValue(change, side);
        const start = commonDiffPrefixLength(value, other);
        const end = value.length - commonDiffSuffixLength(value, other, start);
        decoration = start < end ? { start, end, className } : { start: 0, end: value.length, className };
    }
    const uses = source?.node.a[source.metaIndex]?.uses;
    if (!decoration && !uses?.length) return htmlEscape(value);
    const syntax = uses ? symbolSyntax(uses, source.node.id) : undefined;
    const html = TraceSearchMarkup.highlight(value, '', 'value', '', decoration, undefined, 0, syntax);
    return syntax?.length && source
        ? '<span' + symbolSourceAttrs(source.ref, source.idScope) + '>' + html + '</span>' : html;
}

/**
 * @param {PlanNode} node
 * @param {boolean} showPinned
 * @param {PlanDiffFieldChanges | null} fieldChanges
 * @param {PlanDiffSide | null} diffSide
 * @returns {string}
 */
function renderPinnedCells(node, showPinned, fieldChanges, diffSide) {
    if (!showPinned || pinnedFieldCount() === 0) return '';
    let html = '';
    for (let col = 0; col < pinnedFieldCount(); col++) {
        /** @type {string} */
        const key = tracePinnedFieldKey(col);
        /** @type {string} */
        const rawValue = tracePinnedFieldValue(node, col);
        const change = diffFieldChangeForKey(fieldChanges, key);
        const valueHtml = rawValue || change
            ? diffFieldValueHtml(rawValue, change, diffSide)
            : '';
        html += '<span class="pinned-val-cell"' + pinnedFieldCellAttrs(col) +
            (rawValue ? ' title="' + htmlEscape(rawValue) + '"' : '') +
            '>' + valueHtml + '</span>';
    }
    return html;
}

const TREE_LABEL_TITLE_LIMIT = 4000;

/**
 * @param {PlanNode} node
 * @param {boolean | null} metaExpanded
 * @param {string} query
 * @param {TreeSearchContext} searchContext
 * @param {PlanDiffRowDecoration | null} decoration
 * @param {TreeSearchContext} [aliasContext]
 * @returns {string}
 */
function renderLabelSpan(
    node,
    metaExpanded,
    query,
    searchContext,
    decoration,
    aliasContext,
    fullTitle = false,
    idScope = ''
) {
    // Tree rows clip long labels at the pane edge; the tooltip has the rest.
    const title = fullTitle && node.l.length > 40
        ? ' title="' + htmlEscape(node.l.length > TREE_LABEL_TITLE_LIMIT
            ? node.l.slice(0, TREE_LABEL_TITLE_LIMIT) + '\u2026' : node.l) + '"'
        : '';
    const source = node.uses?.length ? symbolSourceAttrs(searchContext, idScope) : '';
    const label = TraceSearchMarkup.highlight(
        node.l, query, 'label', query ? TraceSearchMarkup.contextTargetId('label', searchContext) : '',
        decoration?.labelChange ? {
            ...decoration.labelChange,
            className: decoration.diffSide === 'a' ? 'diff-label-del' : 'diff-label-add'
        } : null,
        !query || aliasContext === undefined ? undefined : TraceSearchMarkup.contextTargetId('label', aliasContext),
        0, planLabelSyntax(node)
    );
    return metaExpanded !== null
        ? '<span class="tree-label clickable" role="button" tabindex="0" aria-expanded="' + metaExpanded + '"' +
            treeActionAttr('tree-meta-toggle') + source + title + '>' + label + '</span>'
        : '<span class="tree-label"' + source + title + '>' + label + '</span>';
}

/**
 * @param {string} value
 * @returns {number}
 */
function metaKeyCh(value) {
    return value.length + 2;
}

/**
 * @param {readonly IndexedTraceFieldRow[]} rows
 * @returns {number}
 */
function fieldRowsBlockKeyAlignCh(rows) {
    let maxCh = 0;
    for (let i = 0; i < rows.length; i++) {
        maxCh = Math.max(maxCh, metaKeyCh(treeFieldRowKey(rows[i])));
    }
    return Math.min(maxCh, TREE_META_KEY_ALIGN_CAP_CH);
}

/**
 * @param {string} value
 * @param {number} alignCh
 * @returns {number}
 */
function fieldRowKeyWidthCh(value, alignCh) {
    return Math.max(metaKeyCh(value), alignCh);
}

/**
 * @param {string} fieldKey
 * @param {ReadonlySet<string>} availableFields
 * @returns {string}
 */
function treeMetaPinButtonHtml(fieldKey, availableFields) {
    if (currentTraceStore().comparisonFields || !availableFields.has(fieldKey)) return '';
    return '<button type="button" class="tree-meta-pin" ' +
        'data-trace-action="pin-field" data-pinned-field-key="' +
        htmlEscape(fieldKey) + '" title="Pin field" aria-label="Pin field">' +
        traceIconSvg('drawing-pin-filled') + '</button>';
}

/**
 * @param {string} fieldKey
 * @param {ReadonlySet<string>} availableFields
 * @returns {string}
 */
function treeFieldRowPadHtml(fieldKey, availableFields) {
    return '<span class="tree-meta-pad">' +
        treeMetaPinButtonHtml(fieldKey, availableFields) + '</span>';
}

/**
 * @param {TreeRow} row
 * @param {TreeRenderState} state
 * @returns {string}
 */
function renderTreeRow(row, state) {
    const connectorPrefix = projectTreeConnectorPrefix(row, state.rowModel);
    const decoration = state.rowDecorations?.get(row.decorationKey) ?? null;
    const fieldChanges = decoration ? decoration.fieldChanges : null;
    const diffSide = decoration ? decoration.diffSide : null;
    if (row.kind === 'fields') {
        const key = treeFieldRowKey(row.meta);
        const value = treeFieldRowValue(row.meta);
        const fieldKey = treeFieldRowFieldKey(row.meta);
        let html = '<div class="tree-meta-block tree-meta-virtual-block' +
            (row.collapsed ? ' children-collapsed' : '') +
            '" style="--tree-meta-key-align:' + row.keyAlignCh + 'ch">' +
            '<div class="tree-meta-row">';
        if (pinnedFieldCount() > 0) {
            for (let col = 0; col < pinnedFieldCount(); col++) {
                html += '<span class="pinned-val-cell"' +
                    pinnedFieldCellAttrs(col) + '></span>';
            }
        }
        html += renderTreeMetaConnectors(
            connectorPrefix,
            row.hasChildren,
            row.collapsed
        ) +
            treeFieldRowPadHtml(fieldKey, state.availableFields) +
            '<button type="button" class="tree-meta-key tree-meta-key-action" ' +
            'style="--tree-meta-key-width:' +
            fieldRowKeyWidthCh(key, row.keyAlignCh) + 'ch" title="' +
            htmlEscape(key) + '" aria-label="Open field details for ' +
            htmlEscape(key) + '"' +
            treeActionAttr('open-metadata-details') + '>' +
            htmlEscape(key) + ':&nbsp;</button>' +
            '<span class="tree-meta-val" title="' + htmlEscape(value) + '">' +
            diffFieldValueHtml(
                value,
                diffFieldChangeForKey(fieldChanges, fieldKey),
                diffSide, { ref: state.ref, node: row.node, metaIndex: row.meta.metaIndex, idScope: state.idScope }
            ) +
            '</span></div></div>';
        return html;
    }

    const searchContext = treeSearchContext(state.ref, row.node.id);
    const wrapperClass = decoration && decoration.className
        ? 'tree-node ' + decoration.className
        : 'tree-node';
    let result = '<div class="' + htmlEscape(wrapperClass) + '" data-tree-primary="' + row.primary + '"' +
        (decoration && row.primary ? decoration.attrs : '') + '>' +
        '<div class="tree-node-row" data-node-id="' + htmlEscape(row.node.id) + '">' +
        renderPinnedCells(
            row.node,
            state.showPinned,
            fieldChanges,
            diffSide
        );
    if (!row.isRoot) {
        result += renderTreeNodeConnectors(
            connectorPrefix.slice(0, -1),
            row.isLast ? 'elbow' : 'branch'
        );
    }
    result += '<span class="tree-node-main">';
    if (row.hasChildren) {
        result += '<button type="button" class="tree-toggle" aria-label="' +
            (row.collapsed ? 'Expand ' : 'Collapse ') + htmlEscape(row.node.l) +
            '" aria-expanded="' +
            (row.collapsed ? 'false' : 'true') + '"' +
            treeActionAttr('tree-toggle') + '>' +
            (row.collapsed ? '\u25B6' : '\u25BC') + '</button>';
    } else {
        result += '<span class="tree-toggle leaf">\u2022</span>';
    }
    if (row.sharedIndex !== null) {
        const shared = String(row.sharedIndex);
        result += '<button type="button" class="tree-reference-badge ' + sharedHueClass(row.sharedIndex) + '"' +
            ' data-shared-node="' + htmlEscape(row.node.id) + '"' +
            ' title="Shared subplan ' + shared + ' (' + row.uses + ' uses): show every use"' +
            ' aria-haspopup="menu" aria-expanded="false"' +
            ' aria-label="Shared subplan ' + shared + ', ' + row.uses + ' uses of ' + htmlEscape(row.node.l) + '"' +
            treeActionAttr('tree-reference-menu') + '>↪' + shared + '</button>';
    }
    result += renderLabelSpan(
        row.node,
        row.hasMeta ? treeRowModelFieldRowsVisible(state.session, row.occurrenceId, state.showFields && !row.reference) : null,
        state.query,
        searchContext,
        decoration,
        undefined,
        true,
        state.idScope
    );
    return result + diffFieldChipHtml(row.node, unpinnedChanges(fieldChanges, state.showPinned)) + '</span></div></div>';
}

// Eight hues cycle by shared index; CSS derives theme-appropriate colors.

/**
 * @param {number} sharedIndex
 * @returns {string}
 */
function sharedHueClass(sharedIndex) {
    return 'shared-hue-' + ((sharedIndex - 1) % 8);
}

/**
 * @param {string} message
 * @returns {string}
 */
function treeRenderErrorHtml(message) {
    return '<div class="tree-loading tree-render-error" role="alert">' +
        htmlEscape(message) + '</div>';
}

/**
 * @param {TreeRow} row
 * @returns {TreeRowKey}
 */
function treeRowKey(row) {
    return row.kind === 'fields'
        ? `field:${row.occurrenceId}:${row.meta.metaIndex}`
        : `node:${row.occurrenceId}`;
}

/**
 * @param {readonly TreeRow[]} rows
 * @param {number} offset
 * @returns {number}
 */
function treeRowIndexAtOffset(rows, offset) {
    let low = 0;
    let high = rows.length;
    while (low < high) {
        const mid = (low + high) >> 1;
        if (rows[mid].top + rows[mid].height <= offset) low = mid + 1;
        else high = mid;
    }
    return low;
}

/**
 * @param {readonly TreeRow[]} rows
 * @param {number} offset
 * @returns {number}
 */
function treeRowEndAtOffset(rows, offset) {
    let low = 0;
    let high = rows.length;
    while (low < high) {
        const mid = (low + high) >> 1;
        if (rows[mid].top < offset) low = mid + 1;
        else high = mid;
    }
    return low;
}

/**
 * @param {TreeRowModel} model
 * @param {TreeViewportRange} viewport
 * @param {number} overscanPx
 * @param {number} mountedLimit
 * @returns {TreeProjection}
 */
function buildTreeProjection(model, viewport, overscanPx, mountedLimit) {
    const rows = model.rows;
    const totalHeight = model.totalHeight;
    let top = Math.max(0, viewport.top);
    let bottom = viewport.bottom;
    top = Math.min(top, totalHeight);
    bottom = Math.max(top, Math.min(totalHeight, bottom));
    const visibleStart = treeRowIndexAtOffset(rows, top);
    let visibleEnd = treeRowEndAtOffset(rows, bottom);
    if (bottom > top && visibleEnd === visibleStart && visibleStart < rows.length) visibleEnd++;
    mountedLimit = Math.max(1, Math.floor(mountedLimit));
    if (visibleEnd - visibleStart > mountedLimit) {
        return {
            start: 0,
            end: 0,
            topSpacerHeight: 0,
            bottomSpacerHeight: 0,
            error: 'The viewport requires more than ' + mountedLimit +
                ' mounted tree rows.'
        };
    }

    const overscan = Math.max(0, overscanPx);
    let start = treeRowIndexAtOffset(rows, Math.max(0, top - overscan));
    let end = treeRowEndAtOffset(rows, Math.min(totalHeight, bottom + overscan));
    if (end - start > mountedLimit) {
        const before = Math.floor((mountedLimit - (visibleEnd - visibleStart)) / 2);
        start = Math.max(0, visibleStart - before);
        end = Math.min(rows.length, start + mountedLimit);
        start = Math.max(0, end - mountedLimit);
    }

    const mountedTop = start < end ? rows[start].top : totalHeight;
    const mountedBottom = start < end
        ? rows[end - 1].top + rows[end - 1].height
        : mountedTop;
    return {
        start: start,
        end: end,
        topSpacerHeight: mountedTop,
        bottomSpacerHeight: Math.max(0, totalHeight - mountedBottom),
        error: null
    };
}

/**
 * @param {TreeRenderState} state
 * @param {TreeProjection} projection
 * @returns {string}
 */
function treeProjectionHtml(state, projection) {
    if (projection.error) return treeRenderErrorHtml(projection.error);
    let html = '<div class="tree-virtual-spacer tree-virtual-spacer-top" ' +
        'aria-hidden="true" style="height:' + projection.topSpacerHeight + 'px"></div>';
    html += treeProjectionRowsHtml(state, projection.start, projection.end);
    return html +
        '<div class="tree-virtual-spacer tree-virtual-spacer-bottom" ' +
        'aria-hidden="true" style="height:' +
        projection.bottomSpacerHeight + 'px"></div>';
}

/**
 * @param {TreeRenderState} state
 * @param {number} start
 * @param {number} end
 * @returns {string}
 */
function treeProjectionRowsHtml(state, start, end) {
    let html = '';
    for (let i = start; i < end; i++) {
        const row = state.rowModel.rows[i];
        html += '<div class="tree-virtual-row" data-tree-row="' + i +
            '" style="height:' + row.height + 'px">' +
            renderTreeRow(row, state) + '</div>';
    }
    return html;
}

export {
    diffFieldValueHtml,
    renderLabelSpan,
    buildTreeProjection,
    buildTreeRows,
    projectTreeConnectorPrefix,
    ruleFeatureButtonActive,
    ruleFeatureButtonState,
    ruleFeatureButtonStateAttrs,
    sharedHueClass,
    treeFieldRowKey,
    treeFieldRowValue,
    treeHighlight,
    treePinnedHeaderHtml,
    treeProjectionHtml,
    treeProjectionRowsHtml,
    treeRowIndexAtOffset,
    treeRowKey,
    treeSearchContext
};
