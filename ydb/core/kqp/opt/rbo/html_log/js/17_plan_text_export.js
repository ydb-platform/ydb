import { planGraphIndex, planInputLabel, resolvePlanChild } from './01_plan_graph.js';
import { planViewMode } from './17_plan_view_state.js';
import { selectedTreeRow } from './17_tree_dom.js';
import { ruleIsTextTile, tracePlanTree, traceRuleText } from './12_trace_access.js';
import {
    activePinnedFieldWidthTotal,
    effectiveRuleFeature,
    pinnedFieldCount,
    tracePinnedFieldName,
    tracePinnedFieldValue,
    traceNodeFieldRows
} from './12_trace_field_preferences.js';
import { treeSessionForRule } from './17_tree_model.js';
import { treeMaterializerForContainer } from './17_tree_runtime.js';
import { buildTreeRows, projectTreeConnectorPrefix, treeFieldRowKey, treeFieldRowValue } from './17_tree_projection.js';

/** @import { RuleRef } from './types/model' */
/** @import { TreeAncestorSegment, TreeRow, TreeRowModel } from './types/tree' */

/* Tree export follows expanded occurrences; graph export lists logical nodes and inputs. */

/**
 * @param {string} value
 * @returns {string}
 */
function copyTreeInlineText(value) {
    return value
        .replace(/\r\n|\r|\n/g, '\\n')
        .replace(/\t/g, '    ');
}

/**
 * @param {readonly TreeAncestorSegment[]} prefix
 * @returns {string}
 */
function copyAsciiPrefix(prefix) {
    let text = '';
    for (let i = 0; i < prefix.length; i++) {
        text += prefix[i] === 'pipe' ? '|  ' : '   ';
    }
    return text;
}

/**
 * @param {string} value
 * @param {number} width
 * @returns {string}
 */
function copyAsciiPadRight(value, width) {
    let text = copyTreeInlineText(value);
    while (text.length < width) text += ' ';
    return text;
}

/**
 * @param {TreeRow} row
 * @param {TreeRowModel} model
 * @returns {string}
 */
function copyAsciiRowPlanText(row, model) {
    const connectorPrefix = projectTreeConnectorPrefix(row, model);
    if (row.kind === 'fields') {
        const key = copyTreeInlineText(treeFieldRowKey(row.meta));
        const value = copyTreeInlineText(treeFieldRowValue(row.meta));
        return copyAsciiPrefix(connectorPrefix) + '   @ ' + key + ':' +
            (value ? ' ' + value : '');
    }
    let label = copyTreeInlineText(row.node.l);
    if (row.sharedIndex !== null) label += row.primary
        ? ' [S' + row.sharedIndex + ', ' + row.uses + ' uses]'
        : ' [ref S' + row.sharedIndex + ']';
    if (row.collapsed && row.hasChildren) label += ' [collapsed]';
    if (row.isRoot) return label;
    return copyAsciiPrefix(connectorPrefix.slice(0, -1)) +
        (row.isLast ? '`- ' : '|- ') + label;
}

/**
 * @param {RuleRef} ref
 * @returns {string}
 */
function copyRulePlanText(ref) {
    if (ruleIsTextTile(ref) || planViewMode(ref) === 'text') {
        return traceRuleText(ref.si, ref.gi, ref.ri);
    }
    const tree = tracePlanTree(ref.si, ref.gi, ref.ri);
    const showFields = effectiveRuleFeature(ref.si, ref.gi, ref.ri, 'fields');
    const showPinned = effectiveRuleFeature(ref.si, ref.gi, ref.ri, 'pinned') &&
        pinnedFieldCount() > 0;
    if (planViewMode(ref) === 'graph') {
        const graph = planGraphIndex(tree);
        /** @type {string[]} */
        const lines = [];
        for (const node of graph.nodes.values()) {
            lines.push(copyTreeInlineText(node.l) + ' [' + JSON.stringify(node.id) + ']');
            if (showPinned) for (let col = 0; col < pinnedFieldCount(); col++) {
                lines.push('  ' + copyTreeInlineText(tracePinnedFieldName(col)) + ': ' + copyTreeInlineText(tracePinnedFieldValue(node, col)));
            }
            if (showFields) for (const field of traceNodeFieldRows(node, showPinned)) {
                lines.push('  ' + copyTreeInlineText(treeFieldRowKey(field)) + ': ' + copyTreeInlineText(treeFieldRowValue(field)));
            }
            node.c.forEach((child, i) => lines.push('  input ' + copyTreeInlineText(planInputLabel(node, i)) +
                ' -> [' + JSON.stringify(resolvePlanChild(graph, child).id) + ']'));
        }
        return lines.join('\n');
    }
    const model = buildTreeRows(
        tree,
        treeSessionForRule(ref),
        {
            showFields: showFields,
            showPinned: showPinned,
            pinnedWidth: showPinned ? activePinnedFieldWidthTotal() : 0,
            rowDecorations: null
        }
    );
    return copyTreeRows(model, showPinned);
}

/**
 * @param {TreeRowModel} model
 * @param {boolean} showPinned
 * @returns {string}
 */
function copyTreeRows(model, showPinned, start = 0, end = model.rows.length) {
    const rows = model.rows.slice(start, end);
    if (!showPinned) return rows.map(row => copyAsciiRowPlanText(row, model)).join('\n');
    /** @type {string[]} */
    const headers = [];
    /** @type {number[]} */
    const widths = [];
    for (let col = 0; col < pinnedFieldCount(); col++) {
        headers.push(copyTreeInlineText(tracePinnedFieldName(col)));
        widths.push(headers[col].length);
    }
    /** @type {string[][]} */
    const valuesByRow = [];
    for (const row of rows) {
        /** @type {string[]} */
        const values = [];
        for (let valueIndex = 0; valueIndex < headers.length; valueIndex++) {
            const value = row.kind === 'node'
                ? copyTreeInlineText(tracePinnedFieldValue(row.node, valueIndex))
                : '';
            values.push(value);
            widths[valueIndex] = Math.max(widths[valueIndex], value.length);
        }
        valuesByRow.push(values);
    }

    /**
     * @param {readonly string[]} values
     * @returns {string}
     */
    function pinnedPrefix(values) {
        /** @type {string[]} */
        const cells = [];
        for (let i = 0; i < values.length; i++) {
            cells.push(copyAsciiPadRight(values[i], widths[i]));
        }
        return cells.join(' | ') + ' | ';
    }
    /** @type {string[]} */
    const lines = [pinnedPrefix(headers) + 'Plan'];
    for (let line = 0; line < rows.length; line++) {
        lines.push(
            pinnedPrefix(valuesByRow[line]) +
            copyAsciiRowPlanText(rows[line], model)
        );
    }
    return lines.join('\n');
}

/**
 * @param {Node | null} node
 * @returns {Element | null}
 */
function elementOf(node) {
    return node instanceof window.Element ? node : node?.parentElement ?? null;
}

// Keep Ctrl/Cmd+A local to the current plan. Selecting the persistent root
// also preserves the selection when scrolling recycles its virtual rows.
/** @param {KeyboardEvent} event */
function selectAllTreeRows(event) {
    if (event.defaultPrevented || !(event.ctrlKey || event.metaKey) || event.altKey || event.shiftKey ||
            event.key.toLowerCase() !== 'a') return;
    const selection = window.getSelection();
    if (!selection) return;
    // Clicking plain operator text places the caret there, but focus can
    // stay on the fullscreen dialog. A focused control takes precedence.
    const host = event.target;
    if (!(host instanceof window.Element)) return;
    const caret = elementOf(selection.anchorNode);
    const target = caret && host.contains(caret) && (host === document.body || host.matches('.fullscreen-rule'))
        ? caret : host;
    const tree = treeMaterializerForContainer(target.closest('.large-tree-container'));
    if (!tree || tree.state.container.closest('[inert]')) return;
    selection.selectAllChildren(tree.state.rootEl);
    event.preventDefault();
}

// A single line keeps native substring copy. Across rows, copy the selected
// branches with the same indentation, shared uses and pinned cells as Copy.
/** @param {ClipboardEvent} event */
function copyTreeSelection(event) {
    if (event.defaultPrevented || !event.clipboardData ||
        event.target instanceof window.Element && event.target.closest('input, textarea, [contenteditable]')) return;
    const selection = window.getSelection();
    if (!selection || selection.isCollapsed || selection.rangeCount !== 1) return;
    const range = selection.getRangeAt(0);
    const container = elementOf(range.commonAncestorContainer)?.closest('.large-tree-container');
    const tree = treeMaterializerForContainer(container ?? null);
    if (!tree || tree.state.container.closest('[inert]')) return;
    const { rowModel, showPinned, rootEl, rowsEl } = tree.state;
    const first = selectedTreeRow(range.startContainer);
    const last = selectedTreeRow(range.endContainer);
    let start = 0, end = rowModel.rows.length;
    if (first !== undefined && last !== undefined) {
        if (first === last) return;
        start = first;
        end = last + 1;
    } else if (range.startContainer !== range.endContainer ||
            ![rootEl, rowsEl, tree.state.container].some(el => el === range.startContainer &&
                range.startOffset === 0 && range.endOffset === el.childNodes.length)) {
        return;
    }
    event.clipboardData.setData('text/plain', copyTreeRows(rowModel, showPinned, start, end));
    event.preventDefault();
}

export { copyRulePlanText, copyTreeSelection, selectAllTreeRows };
