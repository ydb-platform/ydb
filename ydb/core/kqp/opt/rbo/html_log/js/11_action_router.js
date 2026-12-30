import { TraceActions } from './08_actions.js';
import { InfoTargetController } from './09_info_target_controller.js';
import { TraceActionBoundary } from './11_action_contracts.js';
import { TraceActionDrags } from './11_action_drags.js';
import { TraceActionHover } from './11_action_hover.js';
import { copyTreeSelection, selectAllTreeRows } from './17_plan_text_export.js';
import { planTargetView } from './17_plan_runtime.js';
import { clearTreePick, refreshTreeSelection } from './17_tree_outline.js';
import { updateSymbolIndex } from './18_rule_info_projection.js';
import { applyPinnedFieldsFilter } from './18_rule_ui_controls.js';

/** @import { EventBindingMethod } from './types/actions' */
/** @import { RuleFeature, ThemeFamilyId } from './types/runtime' */

/* Delegated event routing, listener ownership, and the public action-event facade. */

const TraceActionEvents = (function() {
    const actionTarget = TraceActionBoundary.actionTarget;
    const intAttr = TraceActionBoundary.intAttr;
    const requiredActionName = TraceActionBoundary.requiredActionName;
    const requiredAttr = TraceActionBoundary.requiredAttr;

    /**
     * @param {HTMLElement} el
     * @returns {-1 | 1}
     */
    function searchDirection(el) {
        const direction = intAttr(el, 'data-direction');
        if (direction !== -1 && direction !== 1) {
            throw new Error('Search navigation direction must be -1 or 1');
        }
        return direction;
    }

    /**
     * @param {HTMLElement} el
     * @param {string} name
     * @returns {boolean}
     */
    function boolAttr(el, name) {
        const value = requiredAttr(el, name);
        if (value === 'true') return true;
        if (value === 'false') return false;
        throw new Error('Trace action ' + requiredActionName(el) + ' has invalid ' + name);
    }

    /**
     * @param {HTMLElement} el
     * @returns {RuleFeature}
     */
    function ruleFeatureAttr(el) {
        const feature = requiredAttr(el, 'data-detail-feature');
        if (feature === 'fields' || feature === 'pinned' || feature === 'info') return feature;
        throw new Error('Bulk detail action has an invalid feature');
    }

    /**
     * @param {HTMLElement} el
     * @param {string} name
     * @returns {boolean}
     */
    function showActionAttr(el, name) {
        const action = requiredAttr(el, name);
        if (action === 'show') return true;
        if (action === 'hide') return false;
        throw new Error('Trace visibility action must be show or hide');
    }

    /**
     * @param {HTMLSelectElement} select
     * @returns {ThemeFamilyId}
     */
    function selectedThemeFamily(select) {
        const value = select.value;
        if (value === 'stone' || value === 'slate' || value === 'monokai' || value === 'modus') {
            return value;
        }
        throw new Error('Theme control has an unknown family');
    }

    /** @param {MouseEvent | KeyboardEvent} ev */
    function handleClick(ev) {
        TraceActionHover.cancelDelayedInfoTargetHover();
        const el = actionTarget(ev);
        const target = TraceActionBoundary.eventElement(ev.target);
        // Inspecting the same plan can change its geometry without changing
        // which diagram item the reader chose.
        const pane = target?.closest('.rule-exp-wrap');
        if (pane && !['activate-info-target', 'tree-toggle', 'tree-column-jump', 'toggle-rule-fields',
            'toggle-rule-pinned', 'set-plan-view', 'graph-camera', 'toggle-info-graph-size', 'toggle-rule-fullscreen',
            'close-rule-fullscreen-to-rule', 'close-rule-fullscreen-to-rule-from-title', 'copy-rule-tree'].includes(el?.dataset.traceAction ?? '')) {
            InfoTargetController.clearSelection(pane);
        }
        if (pane && target) clearTreePick(target);
        if (el === null) return;
        TraceActionHover.hideTimelineHints();

        const action = requiredActionName(el);

        switch (action) {
        case 'toggle-trace-picker-menu':
            TraceActions.trace.toggleTracePickerMenu(ev);
            break;
        case 'set-active-trace-only':
            TraceActions.trace.setActiveTraceOnly(intAttr(el, 'data-trace-index'), ev);
            break;
        case 'toggle-trace-selection':
            TraceActions.trace.toggleTraceSelection(intAttr(el, 'data-trace-index'), ev);
            break;
        case 'cycle-global-state':
            TraceActions.layout.cycleGlobalState();
            break;
        case 'toggle-stage':
            TraceActions.layout.toggleStage(intAttr(el, 'data-si'));
            break;
        case 'toggle-stage-rules':
            TraceActions.layout.toggleStageRules(intAttr(el, 'data-si'), ev);
            break;
        case 'toggle-rule':
            TraceActions.layout.toggleRule(
                intAttr(el, 'data-si'),
                intAttr(el, 'data-gi'),
                intAttr(el, 'data-ri'),
                ev
            );
            break;
        case 'toggle-rule-fullscreen':
            TraceActions.fullscreen.toggleRuleFullscreen(
                intAttr(el, 'data-si'),
                intAttr(el, 'data-gi'),
                intAttr(el, 'data-ri'),
                ev
            );
            break;
        case 'copy-rule-tree':
            TraceActions.detail.copyRuleTree(
                intAttr(el, 'data-si'),
                intAttr(el, 'data-gi'),
                intAttr(el, 'data-ri'),
                ev
            );
            break;
        case 'collapsed-rule-click':
            TraceActions.layout.onCollapsedRuleClick(
                intAttr(el, 'data-si'),
                intAttr(el, 'data-gi'),
                intAttr(el, 'data-ri'),
                ev
            );
            break;
        case 'toggle-rule-fields':
            TraceActions.detail.toggleRuleFields(
                intAttr(el, 'data-si'),
                intAttr(el, 'data-gi'),
                intAttr(el, 'data-ri'),
                ev
            );
            break;
        case 'toggle-rule-pinned':
            TraceActions.detail.toggleRulePinned(
                intAttr(el, 'data-si'),
                intAttr(el, 'data-gi'),
                intAttr(el, 'data-ri'),
                ev
            );
            break;
        case 'toggle-rule-info':
            TraceActions.detail.toggleRuleInfo(
                intAttr(el, 'data-si'),
                intAttr(el, 'data-gi'),
                intAttr(el, 'data-ri'),
                ev
            );
            break;
        case 'open-metadata-details':
            TraceActions.detail.openFieldDetails(el, ev);
            break;
        case 'pin-info-metadata-details':
        case 'close-info-metadata-details': {
            const infoId = el.closest('.rule-info-content')?.id ?? '';
            const planId = el.closest('.rule-content')?.querySelector('.rule-tree-wrap')?.id ?? '';
            const changeDetails = action === 'pin-info-metadata-details'
                ? TraceActions.detail.pinInfoFieldDetails : TraceActions.detail.closeInfoFieldDetails;
            if (!changeDetails(
                intAttr(el, 'data-si'),
                intAttr(el, 'data-gi'),
                intAttr(el, 'data-ri'),
                requiredAttr(el, 'data-tab-key'),
                ev
            )) break;
            const tab = /** @type {HTMLElement | null | undefined} */ (document.getElementById(infoId)?.closest('.rule-info-panel.visible')
                ?.querySelector('.info-tab[aria-selected="true"]'));
            const plan = document.getElementById(planId)?.closest('.rule-exp-wrap');
            const next = tab ?? /** @type {HTMLElement | null | undefined} */ (plan?.querySelector(
                '.plan-view-switch [aria-pressed="true"], .plan-graph-viewport:not([hidden])'));
            next?.focus({ preventScroll: true });
            break;
        }
        case 'set-info-tab':
            TraceActions.detail.setRuleInfoTab(
                intAttr(el, 'data-si'),
                intAttr(el, 'data-gi'),
                intAttr(el, 'data-ri'),
                requiredAttr(el, 'data-tab-key'),
                ev
            );
            document.getElementById(el.id)?.focus({ preventScroll: true });
            break;
        case 'toggle-info-graph-size':
            InfoTargetController.toggleGraphSize(el);
            break;
        case 'set-info-switcher':
            TraceActions.detail.setRuleInfoSwitcher(
                intAttr(el, 'data-si'),
                intAttr(el, 'data-gi'),
                intAttr(el, 'data-ri'),
                requiredAttr(el, 'data-switcher-key'),
                intAttr(el, 'data-switcher-index'),
                ev
            );
            document.getElementById(el.id)?.focus({ preventScroll: true });
            break;
        case 'filter-symbols':
            break;
        case 'symbol-page':
            updateSymbolIndex(el, intAttr(el, 'data-page'));
            break;
        case 'activate-info-target':
            InfoTargetController.handleInfoTargetClick(el, ev, ({ si, gi, ri }) =>
                TraceActions.plan.setView(si, gi, ri, 'tree', undefined));
            break;
        case 'set-all-plan-views': {
            const mode = requiredAttr(el, 'data-plan-mode');
            if (mode !== 'tree' && mode !== 'graph') throw new Error('Unknown plan view');
            TraceActions.plan.setAll(mode, ev);
            break;
        }
        case 'set-all-rule-feature':
            TraceActions.detail.setAllRuleFeature(
                ruleFeatureAttr(el),
                showActionAttr(el, 'data-detail-action'),
                ev
            );
            break;
        case 'set-empty-stages-visible':
            TraceActions.topBar.setEmptyStagesVisible(
                showActionAttr(el, 'data-empty-stages-action'),
                ev
            );
            break;
        case 'on-diff-button-click':
            TraceActions.diff.onDiffButtonClick();
            break;
        case 'diff-open-combined':
            TraceActions.diff.openCombined(ev);
            break;
        case 'diff-pair-step':
            TraceActions.diff.stepPair(searchDirection(el), ev);
            break;
        case 'diff-change-step':
            TraceActions.diff.stepDiffChange(searchDirection(el), ev);
            break;
        case 'set-diff-a':
            TraceActions.diff.setDiffA(
                intAttr(el, 'data-si'),
                intAttr(el, 'data-gi'),
                intAttr(el, 'data-ri'),
                ev
            );
            break;
        case 'set-diff-b':
            TraceActions.diff.setDiffB(
                intAttr(el, 'data-si'),
                intAttr(el, 'data-gi'),
                intAttr(el, 'data-ri'),
                ev
            );
            break;
        case 'compare-previous-rule':
            TraceActions.diff.compareWithPreviousRule(
                intAttr(el, 'data-si'),
                intAttr(el, 'data-gi'),
                intAttr(el, 'data-ri'),
                ev
            );
            break;
        case 'close-rule-fullscreen-to-rule':
            TraceActions.fullscreen.closeRuleFullscreenToRule(
                intAttr(el, 'data-si'),
                intAttr(el, 'data-gi'),
                intAttr(el, 'data-ri'),
                ev
            );
            break;
        case 'close-rule-fullscreen-to-rule-from-title':
            TraceActions.fullscreen.closeRuleFullscreenToRuleFromTitle(
                intAttr(el, 'data-si'),
                intAttr(el, 'data-gi'),
                intAttr(el, 'data-ri'),
                ev
            );
            break;
        case 'search-nav':
            TraceActions.search.handleSearchNavButtonClick(searchDirection(el), ev);
            break;
        case 'clear-search-input':
            TraceActions.search.clearSearchInput(ev);
            break;
        case 'search-box':
            TraceActions.topBar.closeSettingsPopover();
            break;
        case 'open-mobile-search':
            TraceActions.search.openMobileSearch(ev);
            break;
        case 'close-mobile-search':
            TraceActions.search.closeMobileSearch(ev);
            break;
        case 'toggle-settings-popover':
            TraceActions.topBar.toggleSettingsPopover(ev);
            break;
        case 'toggle-pinned-fields-menu':
            TraceActions.topBar.togglePinnedFieldsMenu(ev);
            break;
        case 'reset-view':
            TraceActions.trace.resetView(ev);
            break;
        case 'reset-all':
            TraceActions.trace.resetAll(ev);
            break;
        case 'reset-pinned-fields':
            TraceActions.detail.resetPinnedFields(ev);
            break;
        case 'solo-pinned-field':
            TraceActions.detail.soloPinnedField(requiredAttr(el, 'data-pinned-field-key'), ev);
            break;
        case 'set-all-pinned-fields':
            TraceActions.detail.setAllPinnedFields(boolAttr(el, 'data-visible'), ev);
            break;
        case 'apply-pinned-field-preset':
            TraceActions.detail.applyPinnedFieldPreset(
                intAttr(el, 'data-pinned-field-preset-index'),
                ev
            );
            break;
        case 'pin-field':
            TraceActions.detail.setPinnedFieldFromTree(
                el,
                requiredAttr(el, 'data-pinned-field-key'),
                true,
                ev
            );
            break;
        case 'unpin-field':
            TraceActions.detail.setPinnedFieldFromTree(
                el,
                requiredAttr(el, 'data-pinned-field-key'),
                false,
                ev
            );
            break;
        case 'set-theme-dark-mode':
            TraceActions.theme.setThemeDarkMode(boolAttr(el, 'data-dark-mode'), ev);
            break;
        case 'set-plan-view': {
            const mode = requiredAttr(el, 'data-plan-mode');
            if (mode !== 'tree' && mode !== 'graph' && mode !== 'text') throw new Error('Unknown plan view');
            TraceActions.plan.setView(intAttr(el, 'data-si'), intAttr(el, 'data-gi'), intAttr(el, 'data-ri'), mode, ev, el);
            break;
        }
        case 'tree-column-jump':
            TraceActions.plan.jumpColumns(el, ev);
            break;
        case 'graph-camera':
            TraceActions.plan.camera(el, requiredAttr(el, 'data-graph-camera'), ev);
            break;
        case 'diff-presentation': {
            const command = requiredAttr(el, 'data-diff-presentation');
            if (command !== 'split' && command !== 'combined') throw new Error('Unknown diff presentation');
            TraceActions.plan.diffPresentation(command, ev);
            break;
        }
        case 'tree-toggle':
            TraceActions.tree.toggle(el, ev);
            break;
        case 'tree-meta-toggle':
            TraceActions.tree.toggleMeta(el, ev);
            break;
        case 'tree-reference-menu':
            TraceActions.tree.reference(el, 'menu', ev);
            break;
        case 'tree-reference-goto':
            TraceActions.tree.reference(el, 'goto', ev);
            break;
        case 'tree-reference-back':
            TraceActions.tree.reference(el, 'back', ev);
            break;
        case 'recenter-graphs':
            TraceActions.plan.recenterGraphs(ev);
            break;
        case 'set-plan-keep-positions':
            TraceActions.plan.setKeepPositions(boolAttr(el, 'data-visible'), ev);
            break;
        case 'pinned-fields-filter':
        case 'column-names':
        case 'expansion-level':
        case 'theme-select':
        case 'toggle-pinned-field':
            break;
        }
    }

    function handlePointerDown() {
        TraceActionHover.cancelDelayedInfoTargetHover();
        TraceActionHover.hideTimelineHints();
    }

    /** @param {Event} ev */
    function handleChange(ev) {
        const el = actionTarget(ev);
        if (el === null) return;

        const action = requiredActionName(el);
        if (action === 'column-names') {
            if (!(el instanceof window.HTMLSelectElement) ||
                    (el.value !== 'ids' && el.value !== 'explain' && el.value !== 'debug')) {
                throw new Error('Invalid column names selection');
            }
            TraceActions.trace.setColumnNames(el.value);
        } else if (action === 'expansion-level') {
            if (!(el instanceof window.HTMLSelectElement)) throw new Error('Expansion requires a select');
            if (!el.value) return;
            const level = Number(el.value);
            if (level !== 0 && level !== 1 && level !== 2) {
                throw new Error('Invalid expansion level');
            }
            el.value = '';
            TraceActions.layout.cycleGlobalState(level);
        } else if (action === 'theme-select') {
            if (!(el instanceof window.HTMLSelectElement)) {
                throw new Error('Theme action is not attached to a select');
            }
            TraceActions.theme.setTheme(selectedThemeFamily(el), ev);
        } else if (action === 'toggle-pinned-field') {
            if (!(el instanceof window.HTMLInputElement)) {
                throw new Error('Pinned field action is not attached to an input');
            }
            TraceActions.detail.setPinnedFieldVisible(
                requiredAttr(el, 'data-pinned-field-key'),
                el.checked,
                ev
            );
        }
    }

    /** @param {Event} ev */
    function handleInput(ev) {
        const el = actionTarget(ev);
        if (el === null) return;
        if (el.getAttribute('data-trace-action') === 'search-box') {
            if (!(ev instanceof window.InputEvent)) {
                throw new Error('Search input action received a non-input event');
            }
            TraceActions.search.scheduleSearch(ev);
        } else if (el.getAttribute('data-trace-action') === 'filter-symbols') {
            updateSymbolIndex(el);
        } else if (el.getAttribute('data-trace-action') === 'pinned-fields-filter') {
            applyPinnedFieldsFilter();
        }
    }

    /** @param {CompositionEvent} ev */
    function handleComposition(ev) {
        if (actionTarget(ev)?.getAttribute('data-trace-action') === 'search-box') {
            TraceActions.search.handleSearchComposition(ev);
        }
    }

    /** @param {KeyboardEvent} ev */
    function handleKeyDown(ev) {
        if (ev.key === 'Escape' && !ev.defaultPrevented && !ev.isComposing) {
            // Search, menus and fullscreen controls handle their own Escape.
            // A missing pane must never mean "clear every visible selection".
            const pane = TraceActionBoundary.eventElement(ev.target)?.closest('.rule-exp-wrap');
            if (pane && (InfoTargetController.clearSelection(pane) ||
                    planTargetView(pane.querySelector('.large-tree-container, .plan-graph-wrap'))?.clearPick())) {
                TraceActionHover.cancelDelayedInfoTargetHover();
                ev.preventDefault();
                return;
            }
        }
        if (ev.target instanceof window.Element && ev.target.matches('.info-panel-resizer')) {
            TraceActionDrags.handleInfoResizerAction(ev);
            return;
        }
        selectAllTreeRows(ev);
        if (ev.defaultPrevented) return;
        const el = actionTarget(ev);
        if (el === null) return;
        const action = el.getAttribute('data-trace-action');
        if (action === 'search-box') {
            TraceActions.search.handleSearchBoxKeydown(ev);
            return;
        }
        if ((action === 'set-info-tab' || action === 'set-info-switcher') && !ev.altKey && !ev.ctrlKey && !ev.metaKey) {
            // Tablist roving focus: arrows/Home/End move and activate.
            const tabs = Array.from(/** @type {NodeListOf<HTMLElement> | undefined} */ (el.closest('[role="tablist"]')?.querySelectorAll('[role="tab"]')) ?? []);
            const i = tabs.indexOf(el);
            const next = { ArrowLeft: i - 1, ArrowRight: i + 1, Home: 0, End: tabs.length - 1 }[ev.key];
            if (next !== undefined && i >= 0) {
                ev.preventDefault();
                const target = tabs[(next + tabs.length) % tabs.length];
                target.click();
                return;
            }
        }
        // Native controls handle activation themselves. Leave Space available
        // for scrolling text and info panes inside a clickable rule.
        if (ev.key !== 'Enter' && ev.key !== ' ') return;
        if (!(ev.target instanceof window.Element) || !ev.target.matches('[role="button"]:not(button)')) return;
        ev.preventDefault();
        handleClick(ev);
        // Folding hides the original control. Keep the next keystroke on
        // its counterpart even when the virtual row was just rebuilt.
        if (action === 'toggle-stage') {
            const si = intAttr(el, 'data-si');
            const column = document.getElementById('stage-col-' + si);
            const header = /** @type {HTMLElement | null} */ (document.querySelector('#stage-exp-' + si + ' .stage-hdr'));
            (column?.offsetWidth ? column : header)?.focus({ preventScroll: true });
        } else if (action === 'toggle-rule' || action === 'collapsed-rule-click') {
            const key = ['si', 'gi', 'ri'].map(attr => intAttr(el, 'data-' + attr)).join('-');
            const cell = document.getElementById('rule-' + key);
            const target = cell?.classList.contains('expanded') ? '.rule-title' : '.rule-col-wrap';
            /** @type {HTMLElement | null | undefined} */ (cell?.querySelector(target))?.focus({ preventScroll: true });
        }
    }

    /** @param {FocusEvent} ev */
    function handleFocusIn(ev) {
        TraceActionHover.handleFocusIn(ev);

        const el = actionTarget(ev);
        if (el === null) return;
        if (el.getAttribute('data-trace-action') === 'search-box') {
            TraceActions.topBar.closeSettingsPopover();
        }
    }

    /** @param {FocusEvent} ev */
    function handleFocusOut(ev) {
        TraceActionHover.handleFocusOut(ev);
    }

    /** @param {PointerEvent} ev */
    function handlePinnedFieldResizePointerUp(ev) {
        const change = TraceActionDrags.handlePinnedFieldResizePointerUp(ev);
        if (change !== null) TraceActions.detail.setPinnedFieldWidth(change.key, change.width, ev);
    }

    /** @param {PointerEvent} ev */
    function handlePinnedFieldReorderPointerUp(ev) {
        const change = TraceActionDrags.handlePinnedFieldReorderPointerUp(ev);
        if (change !== null) TraceActions.detail.reorderPinnedField(change.key, change.index, ev);
    }

    function resetProjection() {
        TraceActionHover.resetProjection();
        TraceActionDrags.cancelOwnedDrags();
    }

    /**
     * @template {keyof DocumentEventMap} K
     * @param {Document} target
     * @param {EventBindingMethod} method
     * @param {K} type
     * @param {(event: DocumentEventMap[K]) => void} listener
     */
    function updateEventBinding(target, method, type, listener) {
        if (method === 'addEventListener') {
            target.addEventListener(type, listener);
        } else {
            target.removeEventListener(type, listener);
        }
    }

    /**
     * @param {Document} target
     * @param {EventBindingMethod} method
     */
    function updateEventBindings(target, method) {
        updateEventBinding(target, method, 'change', handleChange);
        updateEventBinding(target, method, 'click', handleClick);
        updateEventBinding(target, method, 'copy', copyTreeSelection);
        updateEventBinding(target, method, 'selectionchange', refreshTreeSelection);
        updateEventBinding(target, method, 'focusout', handleFocusOut);
        updateEventBinding(target, method, 'focusin', handleFocusIn);
        updateEventBinding(target, method, 'input', handleInput);
        updateEventBinding(target, method, 'compositionstart', handleComposition);
        updateEventBinding(target, method, 'compositionend', handleComposition);
        updateEventBinding(target, method, 'keydown', handleKeyDown);
        updateEventBinding(target, method, 'dblclick', TraceActionDrags.handleInfoResizerAction);
        updateEventBinding(target, method, 'mouseover', TraceActionHover.handleMouseOver);
        updateEventBinding(target, method, 'mouseout', TraceActionHover.handleMouseOut);
        updateEventBinding(target, method, 'pointermove', TraceActionHover.handlePointerMove);
        updateEventBinding(target, method, 'pointerdown', handlePointerDown);
        updateEventBinding(
            target,
            method,
            'pointerdown',
            TraceActionDrags.handleInfoResizerPointerDown
        );
        updateEventBinding(
            target,
            method,
            'pointermove',
            TraceActionDrags.handleInfoResizerPointerMove
        );
        updateEventBinding(
            target,
            method,
            'pointerup',
            TraceActionDrags.handleInfoResizerPointerUp
        );
        updateEventBinding(
            target,
            method,
            'pointercancel',
            TraceActionDrags.handleInfoResizerPointerCancel
        );
        updateEventBinding(
            target,
            method,
            'pointerdown',
            TraceActionDrags.handlePinnedFieldResizePointerDown
        );
        updateEventBinding(
            target,
            method,
            'pointermove',
            TraceActionDrags.handlePinnedFieldResizePointerMove
        );
        updateEventBinding(
            target,
            method,
            'pointerup',
            handlePinnedFieldResizePointerUp
        );
        updateEventBinding(
            target,
            method,
            'pointercancel',
            TraceActionDrags.handlePinnedFieldResizePointerCancel
        );
        updateEventBinding(
            target,
            method,
            'pointerdown',
            TraceActionDrags.handlePinnedFieldReorderPointerDown
        );
        updateEventBinding(
            target,
            method,
            'pointermove',
            TraceActionDrags.handlePinnedFieldReorderPointerMove
        );
        updateEventBinding(
            target,
            method,
            'pointerup',
            handlePinnedFieldReorderPointerUp
        );
        updateEventBinding(
            target,
            method,
            'pointercancel',
            TraceActionDrags.handlePinnedFieldReorderPointerCancel
        );
        updateEventBinding(
            target,
            method,
            'lostpointercapture',
            TraceActionDrags.handleOwnedLostPointerCapture
        );
    }

    /**
     * @param {Document} target
     * @returns {() => void}
     */
    function bind(target) {
        updateEventBindings(target, 'addEventListener');
        window.addEventListener('blur', TraceActionDrags.cancelOwnedDrags);
        return function disposeTraceActionEvents() {
            updateEventBindings(target, 'removeEventListener');
            window.removeEventListener('blur', TraceActionDrags.cancelOwnedDrags);
            resetProjection();
        };
    }

    return Object.freeze({
        bind
    });
})();

export { TraceActionEvents };
