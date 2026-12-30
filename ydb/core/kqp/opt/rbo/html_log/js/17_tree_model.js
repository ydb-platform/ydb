import { RuleRefs } from './02_trace_store.js';
import { ViewSessionStore } from './12_view_sessions.js';

/** @import { PlanNodeId, RuleRef } from './types/model' */
/** @import { ViewSessionScopePolicy } from './types/runtime' */
/** @import { TreeAnchor, TreeSession } from './types/tree' */

/* Plan-tree contracts, row state, constants, and stable session ownership. */

/**
 * @param {TreeAnchor | null} anchor
 * @returns {TreeAnchor | null}
 */
function cloneTreeAnchor(anchor) {
    return anchor === null ? null : {
        ...anchor,
        ...(anchor.ancestorRowKeys === undefined ? {} : { ancestorRowKeys: [...anchor.ancestorRowKeys] })
    };
}

/**
 * @param {TreeSession} session
 * @returns {TreeSession}
 */
function cloneTreeSession(session) {
    return {
        collapsed: new Set(session.collapsed),
        expandedReferences: new Set(session.expandedReferences),
        openFieldRows: new Set(session.openFieldRows),
        closedFieldRows: new Set(session.closedFieldRows),
        plainAnchor: cloneTreeAnchor(session.plainAnchor),
        diffAnchors: session.diffAnchors === null ? null : {
            key: session.diffAnchors.key,
            a: cloneTreeAnchor(session.diffAnchors.a),
            b: cloneTreeAnchor(session.diffAnchors.b)
        },
        version: session.version
    };
}

const TreeSessions = ViewSessionStore.createRuleScope(
    'plan-tree',
    /** @type {ViewSessionScopePolicy<TreeSession>} */ ({ clone: cloneTreeSession })
);

const TREE_META_KEY_ALIGN_CAP_CH = 18;
const TREE_NODE_ROW_HEIGHT = 22;
const TREE_META_ROW_HEIGHT = 17;
const TREE_VIRTUAL_OVERSCAN_PX = 720;
const TREE_LABEL_CHAR_PX = 7.4;

// Wide CJK and fallback math symbols take up to two cells. Astral characters
// (mostly emoji) are two UTF-16 units that render wider than two cells. The
// tree root clips paint, so an underestimate makes label text unreachable.
const TREE_WIDE_TEXT = /[\u1100-\u115f\u2190-\u22ff\u27c0-\u27ff\u2900-\u2aff\u2e80-\ua4cf\uac00-\ud7a3\ud800-\udbff\uf900-\ufaff\ufe30-\ufe4f\uff00-\uff60\uffe0-\uffe6]/g;

/**
 * @param {string} text
 * @returns {number}
 */
function treeEstimateTextWidth(text) {
    return (text.length + (text.match(TREE_WIDE_TEXT)?.length ?? 0)) * TREE_LABEL_CHAR_PX;
}
const TREE_CONNECTOR_PX = 20;
const TREE_CONNECTOR_CELL_PX = 20;
const TREE_CONNECTOR_LINE_X = 8;
const TREE_MAX_MOUNTED_ROWS = 1200;
const TREE_MAX_PROJECTED_ROWS = 200000;
const TREE_MAX_WIDTH_PX = 2000000;

class TreeExpansionLimitError extends Error {
    constructor() {
        super('Too many expanded shared rows. Collapse another shared occurrence first.');
    }
}

/** @returns {TreeSession} */
function emptyTreeSession() {
    return {
        collapsed: new Set(),
        expandedReferences: new Set(),
        openFieldRows: new Set(),
        closedFieldRows: new Set(),
        plainAnchor: null,
        diffAnchors: null,
        version: 0
    };
}

/**
 * @param {RuleRef} ref
 * @returns {TreeSession}
 */
function treeSessionForRule(ref) {
    return TreeSessions.getOrCreate(ref, emptyTreeSession);
}

/**
 * @param {TreeSession} session
 * @returns {boolean}
 */
function clearTreeSessionFieldRowOverrides(session) {
    if (!session.openFieldRows.size && !session.closedFieldRows.size) return false;
    session.openFieldRows.clear();
    session.closedFieldRows.clear();
    session.version++;
    return true;
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 * @returns {boolean}
 */
function clearRuleFieldRowSessionOverrides(si, gi, ri) {
    const session = TreeSessions.get(RuleRefs.make(si, gi, ri));
    return session ? clearTreeSessionFieldRowOverrides(session) : false;
}

/**
 * @param {PlanNodeId} nodeId
 * @param {readonly (string | number)[]} [context]
 * @returns {string}
 */
function treeOccurrenceId(nodeId, context = []) {
    return JSON.stringify([...context, nodeId]);
}

/**
 * @param {TreeSession} session
 * @param {string} occurrenceId
 * @returns {boolean}
 */
function treeRowModelNodeCollapsed(session, occurrenceId, reference = false) {
    return reference ? !session.expandedReferences.has(occurrenceId) : session.collapsed.has(occurrenceId);
}

/**
 * @param {TreeSession} session
 * @param {string} occurrenceId
 * @param {boolean} collapsed
 */
function setTreeSessionNodeCollapsed(
    session,
    occurrenceId,
    collapsed,
    reference = false
) {
    const values = reference ? session.expandedReferences : session.collapsed;
    const present = reference ? !collapsed : collapsed;
    if (values.has(occurrenceId) === present) return;
    if (present) values.add(occurrenceId);
    else values.delete(occurrenceId);
    session.version++;
}

/**
 * @param {TreeSession} session
 * @param {string} nodeId
 * @param {boolean} showFields
 * @returns {boolean}
 */
function treeRowModelFieldRowsVisible(session, nodeId, showFields) {
    return showFields
        ? !session.closedFieldRows.has(nodeId)
        : session.openFieldRows.has(nodeId);
}

/**
 * @param {TreeSession} session
 * @param {string} nodeId
 * @param {boolean} showFields
 * @param {boolean} collapsed
 */
function setTreeSessionFieldRowsCollapsed(session, nodeId, showFields, collapsed) {
    const overrides = showFields ? session.closedFieldRows : session.openFieldRows;
    const override = collapsed === showFields;
    if (overrides.has(nodeId) === override) return;
    if (override) overrides.add(nodeId);
    else overrides.delete(nodeId);
    session.version++;
}

export {
    TREE_CONNECTOR_CELL_PX,
    TREE_CONNECTOR_LINE_X,
    TREE_CONNECTOR_PX,
    TREE_LABEL_CHAR_PX,
    treeEstimateTextWidth,
    TREE_MAX_MOUNTED_ROWS,
    TREE_MAX_PROJECTED_ROWS,
    TREE_MAX_WIDTH_PX,
    TREE_META_KEY_ALIGN_CAP_CH,
    TREE_META_ROW_HEIGHT,
    TREE_NODE_ROW_HEIGHT,
    TREE_VIRTUAL_OVERSCAN_PX,
    TreeExpansionLimitError,
    clearRuleFieldRowSessionOverrides,
    setTreeSessionFieldRowsCollapsed,
    setTreeSessionNodeCollapsed,
    treeRowModelFieldRowsVisible,
    treeRowModelNodeCollapsed,
    treeOccurrenceId,
    treeSessionForRule
};
