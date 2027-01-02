/** @import { TraceActionCoordinate } from './types/actions' */
/** @import { RuleFeature } from './types/runtime' */

/* Typed boundary between generated action attributes and delegated DOM events. */

const traceActionContracts = /** @type {const} */ ({
    'activate-info-target': 'click',
    'apply-pinned-field-preset': 'click',
    'clear-search-input': 'click',
    'close-info-metadata-details': 'click',
    'close-mobile-search': 'click',
    'close-rule-fullscreen-to-rule': 'click',
    'close-rule-fullscreen-to-rule-from-title': 'click',
    'compare-previous-rule': 'click',
    'collapsed-rule-click': 'click',
    'copy-rule-tree': 'click',
    'cycle-global-state': 'click',
    'diff-change-step': 'click',
    'diff-pair-step': 'click',
    'diff-open-combined': 'click',
    'expansion-level': 'change',
    'graph-camera': 'click',
    'tree-column-jump': 'click',
    'diff-presentation': 'click',
    'on-diff-button-click': 'click',
    'open-metadata-details': 'click',
    'open-mobile-search': 'click',
    'pin-field': 'click',
    'pin-info-metadata-details': 'click',
    'pinned-fields-filter': 'input',
    'filter-symbols': 'input',
    'symbol-page': 'click',
    'reset-all': 'click',
    'reset-pinned-fields': 'click',
    'reset-view': 'click',
    'search-box': 'click',
    'search-nav': 'click',
    'set-active-trace-only': 'click',
    'set-all-pinned-fields': 'click',
    'set-all-plan-views': 'click',
    'set-all-rule-feature': 'click',
    'set-diff-a': 'click',
    'set-diff-b': 'click',
    'set-empty-stages-visible': 'click',
    'set-info-switcher': 'click',
    'toggle-info-graph-size': 'click',
    'set-info-tab': 'click',
    'set-plan-view': 'click',
    'set-plan-keep-positions': 'click',
    'recenter-graphs': 'click',
    'set-theme-dark-mode': 'click',
    'solo-pinned-field': 'click',
    'column-names': 'change',
    'theme-select': 'change',
    'toggle-pinned-field': 'change',
    'toggle-pinned-fields-menu': 'click',
    'toggle-rule': 'click',
    'toggle-rule-fields': 'click',
    'toggle-rule-fullscreen': 'click',
    'toggle-rule-info': 'click',
    'toggle-rule-pinned': 'click',
    'toggle-settings-popover': 'click',
    'toggle-stage': 'click',
    'toggle-stage-rules': 'click',
    'toggle-trace-picker-menu': 'click',
    'toggle-trace-selection': 'click',
    'tree-meta-toggle': 'click',
    'tree-toggle': 'click',
    'tree-reference-menu': 'click',
    'tree-reference-goto': 'click',
    'tree-reference-back': 'click',
    'unpin-field': 'click'
});

/** @typedef {keyof typeof traceActionContracts} TraceActionName */

const TraceActionBoundary = (function() {
    /**
     * @param {EventTarget | null} target
     * @returns {Element | null}
     */
    function eventElement(target) {
        return target instanceof window.Element ? target : null;
    }

    /**
     * @param {TraceActionName} action
     * @param {TraceActionCoordinate} [si]
     * @param {TraceActionCoordinate} [gi]
     * @param {TraceActionCoordinate} [ri]
     * @returns {string}
     */
    function actionAttr(action, si, gi, ri) {
        let html = ' data-trace-action="' + action + '"';
        if (si !== undefined) html += ' data-si="' + si + '"';
        if (gi !== undefined) html += ' data-gi="' + gi + '"';
        if (ri !== undefined) html += ' data-ri="' + ri + '"';
        return html;
    }

    const ruleFeatureActionNames = /** @type {const} */ (/** @satisfies {Record<RuleFeature, TraceActionName>} */ {
        fields: 'toggle-rule-fields',
        pinned: 'toggle-rule-pinned',
        info: 'toggle-rule-info'
    });

    /**
     * @param {RuleFeature} feature
     * @returns {TraceActionName}
     */
    function ruleFeatureActionName(feature) {
        return ruleFeatureActionNames[feature];
    }

    /**
     * @param {string} value
     * @returns {value is TraceActionName}
     */
    function isTraceActionName(value) {
        return Object.hasOwn(traceActionContracts, value);
    }

    /**
     * @param {HTMLElement} el
     * @returns {TraceActionName}
     */
    function requiredActionName(el) {
        const action = el.getAttribute('data-trace-action');
        if (action === null || !isTraceActionName(action)) {
            throw new Error('Delegated trace action has an unknown name');
        }
        return action;
    }

    /**
     * @param {HTMLElement} el
     * @param {string} name
     * @returns {string}
     */
    function requiredAttr(el, name) {
        const value = el.getAttribute(name);
        if (value === null) {
            throw new Error('Trace action ' + requiredActionName(el) + ' is missing ' + name);
        }
        return value;
    }

    /**
     * @param {HTMLElement} el
     * @param {string} name
     * @returns {number}
     */
    function intAttr(el, name) {
        const raw = requiredAttr(el, name);
        const value = Number(raw);
        if (!Number.isInteger(value)) {
            throw new Error('Trace action ' + requiredActionName(el) + ' has invalid ' + name);
        }
        return value;
    }

    /**
     * @param {Event} ev
     * @returns {HTMLElement | null}
     */
    function actionTarget(ev) {
        return /** @type {HTMLElement | null | undefined} */ (eventElement(ev.target)?.closest('[data-trace-action]')) ?? null;
    }

    return Object.freeze({
        actionAttr,
        actionTarget,
        eventElement,
        intAttr,
        requiredActionName,
        requiredAttr,
        ruleFeatureActionName
    });
})();

export { TraceActionBoundary };
