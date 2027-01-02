import { ruleKey, ruleRef, validRuleRef } from './12_trace_access.js';
import { ViewSessionStore } from './12_view_sessions.js';
import { ownedRuleRef, virtualRuntime } from './14_projection_state.js';
import { capturePlanViewPaneScroll, planViewOwnsPaneScroll } from './17_plan_view.js';
import { capturePanePosition, effectiveInfoScrollPane, restorePanePosition } from './18_rule_panel_projection.js';

/** @import { RulePaneScrollSession } from './types/layout' */
/** @import { RuleRef } from './types/model' */
/** @import { ViewSessionScopePolicy } from './types/runtime' */

/* Mounted rule-pane scroll capture and restoration. */

const RulePaneScrollSessions =
    ViewSessionStore.createRuleScope(
        'rule-pane-scroll',
        /** @type {ViewSessionScopePolicy<RulePaneScrollSession>} */ ({
            clone: positions => new Map(positions),
            reconcileDocument(positions, columnsOnly) {
                // Link order is stable within a payload, including a column rename.
                if (!columnsOnly) {
                    for (const [key, pos] of positions) {
                        if (pos.selection) positions.set(key, { left: pos.left, top: pos.top });
                    }
                }
                return positions;
            }
        })
    );

/**
 * @param {HTMLElement} el
 * @param {string} key
 * @returns {HTMLElement}
 */
function ruleElementTreeWrap(el, key) {
    const tree = /** @type {HTMLElement | null} */ (el.querySelector('#tree-' + key));
    if (tree === null) throw new Error('Mounted rule cell is missing its tree pane');
    return tree;
}

/**
 * @param {Element} tree
 * @returns {boolean}
 */
function treeWrapHasPendingOnly(tree) {
    return !!(
        tree.querySelector('.tree-loading[data-render-state="queued"]') ||
        tree.querySelector('.tree-loading[data-payload-state="pending"]')
    );
}

/**
 * @param {Element | null} tree
 * @returns {boolean}
 */
function treeWrapHasDomContent(tree) {
    return tree !== null && tree.firstChild !== null;
}

/**
 * @param {Element} tree
 * @returns {boolean}
 */
function ruleTreeWrapHasReusableContent(tree) {
    return treeWrapHasDomContent(tree) && !treeWrapHasPendingOnly(tree);
}

/**
 * @param {RuleRef} ref
 * @returns {RulePaneScrollSession | undefined}
 */
function rulePaneScrollSession(ref) {
    return RulePaneScrollSessions.get(ref) ?? undefined;
}

/**
 * @param {RuleRef} ref
 * @param {string} name
 * @param {HTMLElement | null} el
 */
function captureScrollablePane(ref, name, el) {
    if (el === null || el.getClientRects().length === 0 || el.clientWidth === 0 || el.clientHeight === 0 ||
            el.closest('[inert]') !== null) return;
    const position = capturePanePosition(el, name !== 'tree');
    const session = RulePaneScrollSessions.get(ref);
    if (position === null) {
        if (session === null) return;
        session.delete(name);
        if (!session.size) RulePaneScrollSessions.remove(ref);
        return;
    }
    const writable = session ?? new Map();
    writable.set(name, position);
    if (session === null) RulePaneScrollSessions.set(ref, writable);
}

/**
 * @param {HTMLElement | null} el
 * @param {RuleRef} ref
 */
function captureRulePaneScrollFromElement(el, ref) {
    if (el === null || el.classList.contains('collapsed')) return;
    const key = ruleKey(ref.si, ref.gi, ref.ri);
    const tree = ruleElementTreeWrap(el, key);
    if (ruleTreeWrapHasReusableContent(tree)) {
        if (!capturePlanViewPaneScroll(tree) &&
                !planViewOwnsPaneScroll(tree)) {
            captureScrollablePane(ref, 'tree', tree);
        }
    }
    captureRuleInfoPaneScrollFromElement(el, ref);
}

/**
 * @param {HTMLElement | null} el
 * @param {RuleRef} ref
 */
function captureRuleInfoPaneScrollFromElement(el, ref) {
    if (el === null) return;
    const key = ruleKey(ref.si, ref.gi, ref.ri);
    captureRuleInfoPaneScroll(ref, /** @type {HTMLElement | null} */ (el.querySelector('#info-' + key + '.rule-info-panel')));
}

/**
 * @param {RuleRef} ref
 * @param {HTMLElement | null} panel
 */
function captureRuleInfoPaneScroll(ref, panel) {
    const pane = effectiveInfoScrollPane(panel);
    const key = pane?.getAttribute('aria-labelledby');
    if (key) captureScrollablePane(ref, key, pane);
}

/**
 * @param {number} si
 * @param {number} gi
 * @param {number} ri
 */
function captureMountedRulePaneScroll(si, gi, ri) {
    if (!validRuleRef(si, gi, ri)) return;
    const ref = ruleRef(si, gi, ri);
    captureRulePaneScrollFromElement(
        document.getElementById('rule-' + ruleKey(si, gi, ri)),
        ref
    );
}

function captureMountedRulePanes() {
    for (const key of virtualRuntime().mountedRuleKeys) {
        const ref = ownedRuleRef(key);
        captureMountedRulePaneScroll(ref.si, ref.gi, ref.ri);
    }
}

/**
 * @param {RulePaneScrollSession | undefined} session
 * @param {string} name
 * @param {HTMLElement | null} el
 */
function restoreScrollablePane(session, name, el) {
    const saved = session?.get(name);
    if (el) restorePanePosition(el, saved);
}

/**
 * @param {RuleRef} ref
 * @param {HTMLElement} container
 */
function restoreRuleTreePaneScroll(ref, container) {
    if (planViewOwnsPaneScroll(container)) return;
    const session = rulePaneScrollSession(ref);
    restoreScrollablePane(session, 'tree', container);
}

/**
 * @param {RuleRef} ref
 * @param {HTMLElement | null} panel
 */
function restoreRuleInfoPaneScroll(ref, panel) {
    const pane = effectiveInfoScrollPane(panel);
    const key = pane?.getAttribute('aria-labelledby');
    if (key) restoreScrollablePane(rulePaneScrollSession(ref), key, pane);
}

export {
    captureMountedRulePanes,
    captureRuleInfoPaneScroll,
    captureMountedRulePaneScroll,
    restoreRuleInfoPaneScroll,
    restoreRuleTreePaneScroll,
    treeWrapHasDomContent
};
