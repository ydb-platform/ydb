import { TraceStore } from './02_trace_store.js';
import { TraceState } from './03_trace_state.js';
import { traceIconSvg } from './06_icons.js';
import { currentTraceGeneration } from './12_runtime.js';
import { scheduleRenderWork, scheduleRuntimeTimeout } from './12_runtime_jobs.js';
import { currentTraceStore, effectiveRuleOpen, forEachRule, ruleKey, ruleRef, ruleState } from './12_trace_access.js';
import {
    reorderPinnedField,
    resetPinnedFieldsToDefault,
    setAllPinnedFieldsVisible,
    setPinnedFieldPreset,
    setPinnedFieldVisible,
    setPinnedFieldWidth,
    soloPinnedField
} from './12_trace_field_preferences.js';
import { invalidateTraceLayout, openRulePath } from './13_layout_updates.js';
import { updateDiffSelectionButtonContent } from './14_rule_row_projection.js';
import { refreshVirtualRowsNow, scheduleVirtualRowsRefresh } from './14_virtual_update.js';
import { withLayoutViewportStability, withRuleLocalViewportStability } from './15_trace_viewport_anchor.js';
import { clearRuleFieldRowSessionOverrides } from './17_tree_model.js';
import { ruleFeatureButtonActive } from './17_tree_projection.js';
import { requestedPlanPositionStability } from './17_plan_view_state.js';
import { renderDiffInlineTrees } from './22_diff_view_projection.js';
import { copyRulePlanText } from './17_plan_text_export.js';
import { treeMaterializedActionContext, treeMaterializedRuleRef } from './17_tree_view.js';
import { planGraphViewForElement } from './17_plan_runtime.js';
import { ruleHasFeature, ruleHasInfo } from './18_rule_features.js';
import { clearInlineRuleInfoRenderSignature } from './18_rule_panel_projection.js';
import {
    closeRuleInfoFieldDetails,
    pinRuleInfoFieldDetails,
    setRuleInfoFieldDetails,
    setRuleInfoSwitcher,
    setRuleInfoTab
} from './18_rule_panel_state.js';
import { renderPendingDiffPlainTrees } from './18_rule_payload_render.js';
import { requestAsyncRulePayloadForRender } from './18_rule_payloads.js';
import { requestRuleTreeRenderIfVisible, requestVisibleRuleRenders } from './18_rule_render_scheduler.js';
import { updateBulkDetailControls, updateRuleFeatureButtons, updateRuleInfoDisplay } from './18_rule_ui_controls.js';
import { disableOtherFullscreenDiffFeature, rerenderRuleAfterFeatureChange } from './18_rule_ui_fullscreen.js';
import { renderRuleInfoPanel, scrollRuleInfoFieldDetailIntoView } from './18_rule_ui_info.js';
import {
    refreshFullscreenPlans,
    rerenderFullscreenInfoPanel,
    rerenderFullscreenRuleIfActive
} from './19_fullscreen_overlay.js';
import { refreshLayoutTransitionDisplays } from './20_display_navigation_controls.js';
import { currentSearchQuery } from './21_runtime_search.js';
import { refreshSearchStateForCurrentLayout } from './21_search_results.js';
import { diffRuntime } from './22_diff_runtime.js';
import {
    activeDiffPairKey,
    invalidateActiveDiffResult,
    isDiffActive,
    syncFullscreenModeWithDiff
} from './22_diff_state.js';
import { scheduleDiffMoveArrows } from './22_diff_view_arrows.js';
import { beginPendingDiffJob, cancelPendingDiffJob } from './22_diff_worker.js';

/** @import { TraceActionContext } from './08_action_00_context.js' */
/** @import { CopyRuleFeedbackState, PinnedFieldFeedbackFeature } from './types/actions' */
/** @import { RuleRef } from './types/model' */
/** @import { RuleFeature, RuleUiState } from './types/runtime' */
/** @import { TreeIdScope } from './types/tree' */

/** @param {TraceActionContext} context */
function createTraceDetailActions(context) {
    const { consumeEvent, eventTargetElement, stopEvent, uiState } = context;
    let lastCopyRequest = 0;

    /**
     * @param {RuleFeature} feature
     * @param {boolean} visible
     * @param {Event | undefined} ev
     */
    function setAllRuleFeatureAction(feature, visible, ev) {
        consumeEvent(ev);

        let changed = false;
        const query = currentSearchQuery();
        withRuleLocalViewportStability(function() {
            forEachRule(/** @param {number} si @param {number} gi @param {number} ri @param {RuleUiState} rule */ function(si, gi, ri, rule) {
                if (!ruleHasFeature(si, gi, ri, feature)) return;
                const sessionChanged = feature === 'fields'
                    ? clearRuleFieldRowSessionOverrides(si, gi, ri)
                    : false;
                if (rule[feature] === visible && !sessionChanged) return;

                if (rule[feature] !== visible) {
                    TraceState.setRuleFeature(uiState(), si, gi, ri, feature, visible);
                }
                changed = true;

                if (feature === 'info') {
                    updateRuleInfoDisplay(si, gi, ri);
                } else {
                    updateRuleFeatureButtons(si, gi, ri);
                    requestRuleTreeRenderIfVisible(si, gi, ri, query, false);
                }
            });

            if (changed) {
                if (feature === 'info') refreshRuleInfoLayoutAfterFeatureChange();
                else if (requestedPlanPositionStability() && isDiffActive()) renderDiffInlineTrees();
                refreshFullscreenPlans();
                refreshSearchStateForCurrentLayout();
            }
        });
        updateBulkDetailControls();
    }

    /**
     * @param {RuleRef} ref
     * @param {PinnedFieldFeedbackFeature} feature
     * @returns {boolean}
     */
    function setRuleFeatureVisibleForPinnedFieldFeedback(ref, feature) {
        if (!ruleHasFeature(ref.si, ref.gi, ref.ri, feature)) return false;
        const change = TraceState.setRuleFeature(uiState(), ref.si, ref.gi, ref.ri, feature, true);
        if (!change.changed) return false;
        updateRuleFeatureButtons(ref.si, ref.gi, ref.ri);
        return true;
    }

    /**
     * @param {RuleRef} ref
     * @param {PinnedFieldFeedbackFeature} feature
     */
    function renderPinnedFieldFeedbackFeatureChange(ref, feature) {
        renderRuleFeatureChange(feature, ref.si, ref.gi, ref.ri);
        refreshSearchStateForCurrentLayout();
        updateBulkDetailControls();
    }

    /** @param {boolean} pairChanged */
    function applyPinnedFieldProjectionRefresh(pairChanged) {
        const query = currentSearchQuery();

        if (pairChanged) {
            cancelPendingDiffJob();
            invalidateActiveDiffResult();
            beginPendingDiffJob(activeDiffPairKey());
            renderPendingDiffPlainTrees();
            syncFullscreenModeWithDiff();
            updateDiffSelectionButtonContent();
        }
        invalidateTraceLayout();
        refreshVirtualRowsNow();
        requestVisibleRuleRenders(query, true);
        refreshFullscreenPlans(pairChanged ? 'fields' : undefined);
        refreshSearchStateForCurrentLayout();
        updateBulkDetailControls();
        scheduleDiffMoveArrows();
    }

    /**
     * @param {() => boolean} mutation
     * @param {() => void} [unchanged]
     */
    function runPinnedFieldProjectionMutation(mutation, unchanged) {
        withLayoutViewportStability(function() {
            const pair = isDiffActive() ? activeDiffPairKey() : '';
            if (mutation()) {
                applyPinnedFieldProjectionRefresh(!!pair && pair !== activeDiffPairKey());
            } else if (unchanged) {
                unchanged();
            } else {
                updateBulkDetailControls();
            }
        });
    }

    /**
     * @param {string} key
     * @param {boolean} visible
     * @param {Event | undefined} ev
     */
    function setPinnedFieldVisibleAction(key, visible, ev) {
        consumeEvent(ev);
        runPinnedFieldProjectionMutation(function() {
            return setPinnedFieldVisible(key, visible);
        });
    }

    /**
     * @param {Element} actionElement
     * @param {string} key
     * @param {boolean} visible
     * @param {Event | undefined} ev
     */
    function setPinnedFieldFromTreeAction(actionElement, key, visible, ev) {
        consumeEvent(ev);
        const ref = planGraphViewForElement(actionElement)?.ref ?? treeMaterializedRuleRef(actionElement);
        /** @type {PinnedFieldFeedbackFeature} */
        const feedbackFeature = visible ? 'pinned' : 'fields';
        runPinnedFieldProjectionMutation(function() {
            const pinnedFieldChanged = setPinnedFieldVisible(key, visible);
            const featureChanged = setRuleFeatureVisibleForPinnedFieldFeedback(
                ref,
                feedbackFeature
            );
            if (!pinnedFieldChanged && featureChanged) {
                renderPinnedFieldFeedbackFeatureChange(ref, feedbackFeature);
            }
            return pinnedFieldChanged;
        });
    }

    /**
     * @param {string} key
     * @param {Event | undefined} ev
     */
    function soloPinnedFieldAction(key, ev) {
        consumeEvent(ev);
        runPinnedFieldProjectionMutation(function() {
            return soloPinnedField(key);
        });
    }

    /**
     * @param {boolean} visible
     * @param {Event | undefined} ev
     */
    function setAllPinnedFieldsAction(visible, ev) {
        consumeEvent(ev);
        runPinnedFieldProjectionMutation(function() {
            return setAllPinnedFieldsVisible(visible);
        });
    }

    /**
     * @param {number} index
     * @param {Event | undefined} ev
     */
    function applyPinnedFieldPresetAction(index, ev) {
        consumeEvent(ev);
        runPinnedFieldProjectionMutation(function() {
            return setPinnedFieldPreset(index);
        });
    }

    /** @param {Event | undefined} ev */
    function resetPinnedFieldsAction(ev) {
        consumeEvent(ev);
        runPinnedFieldProjectionMutation(function() {
            return resetPinnedFieldsToDefault();
        });
    }

    /**
     * @param {string} key
     * @param {number} width
     * @param {Event | undefined} ev
     */
    function setPinnedFieldWidthAction(key, width, ev) {
        consumeEvent(ev);
        runPinnedFieldProjectionMutation(function() {
            return setPinnedFieldWidth(key, width);
        });
    }

    /**
     * @param {string} key
     * @param {number} dropIndex
     * @param {Event | undefined} ev
     */
    function reorderPinnedFieldAction(key, dropIndex, ev) {
        consumeEvent(ev);
        runPinnedFieldProjectionMutation(function() {
            return reorderPinnedField(key, dropIndex);
        });
    }

    /**
     * @param {RuleFeature} feature
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     */
    function renderRuleFeatureChange(feature, si, gi, ri) {
        if (feature === 'info') {
            updateRuleInfoDisplay(si, gi, ri);
            refreshRuleInfoLayoutAfterFeatureChange();
            rerenderFullscreenRuleIfActive(si, gi, ri);
            return;
        }

        rerenderRuleAfterFeatureChange(si, gi, ri);
        updateRuleFeatureButtons(si, gi, ri);
    }

    /**
     * @param {RuleFeature} feature
     * @param {RuleRef | null} ref
     */
    function updateDisabledFullscreenPeerFeature(feature, ref) {
        if (ref === null) return;
        if (feature === 'info') {
            updateRuleInfoDisplay(ref.si, ref.gi, ref.ri);
            refreshRuleInfoLayoutAfterFeatureChange();
        } else {
            updateRuleFeatureButtons(ref.si, ref.gi, ref.ri);
        }
    }

    /**
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {Event | undefined} ev
     */
    function toggleRulePinnedAction(si, gi, ri, ev) {
        stopEvent(ev);
        if (!ruleHasFeature(si, gi, ri, 'pinned')) {
            updateBulkDetailControls();
            return;
        }
        withRuleLocalViewportStability(function() {
            const change = TraceState.toggleRuleFeature(uiState(), si, gi, ri, 'pinned');
            if (!change.changed) return;

            renderRuleFeatureChange('pinned', si, gi, ri);
            refreshSearchStateForCurrentLayout();
            updateBulkDetailControls();
        });
    }

    /**
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {boolean} expanded
     */
    function setRuleFieldsExpanded(si, gi, ri, expanded) {
        if (!ruleHasFeature(si, gi, ri, 'fields')) return;

        const state = ruleState(si, gi, ri);
        const featureChanged = state.fields !== expanded;
        const sessionChanged = clearRuleFieldRowSessionOverrides(si, gi, ri);
        if (!featureChanged && !sessionChanged) {
            updateRuleFeatureButtons(si, gi, ri);
            return;
        }

        withRuleLocalViewportStability(function() {
            if (featureChanged) {
                TraceState.setRuleFeature(uiState(), si, gi, ri, 'fields', expanded);
            }
            const disabledOther = expanded && !diffRuntime().combined
                ? disableOtherFullscreenDiffFeature(si, gi, ri, 'fields')
                : null;

            renderRuleFeatureChange('fields', si, gi, ri);
            updateDisabledFullscreenPeerFeature('fields', disabledOther);
            refreshSearchStateForCurrentLayout();
            updateBulkDetailControls();
        });
    }

    /**
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {Event | undefined} ev
     */
    function toggleRuleFieldsAction(si, gi, ri, ev) {
        // Shown fields hide; hidden or partly shown fields all show. A combined
        // comparison's controls use the graph meaning, as they display it.
        const graph = eventTargetElement(ev)?.closest('.combined-source-controls') != null;
        stopEvent(ev);
        setRuleFieldsExpanded(si, gi, ri, !ruleFeatureButtonActive('fields', si, gi, ri, graph));
    }

    /**
     * @param {RuleRef} ref
     * @returns {readonly string[]}
     */
    function copyRuleButtonIds(ref) {
        const key = ruleKey(ref.si, ref.gi, ref.ri);
        return ['copybtn-' + key, 'copybtn-fs-' + key, 'copybtn-fs-' + key + '-a', 'copybtn-fs-' + key + '-b'];
    }

    /**
     * @param {readonly string[]} buttonIds
     * @param {string} token
     */
    function clearCopyRuleButtonFeedback(buttonIds, token) {
        for (const id of buttonIds) {
            const btn = document.getElementById(id);
            if (btn?.dataset.copyFeedbackToken !== token) continue;
            delete btn.dataset.copyFeedbackToken;
            btn.classList.remove('copy-pending', 'copied', 'copy-error');
            btn.removeAttribute('aria-busy');
            btn.querySelector('.copy-feedback-icon')?.remove();
            const mode = /** @type {HTMLElement | null} */ (btn.closest('.plan-toolbar'))?.dataset.planMode ?? 'text';
            const label = mode === 'text' ? 'Copy text' : 'Copy plan as text';
            btn.setAttribute('title', label);
            btn.setAttribute('aria-label', label);
        }
    }

    /**
     * @param {readonly string[]} buttonIds
     * @param {string} token
     * @param {CopyRuleFeedbackState} state
     * @param {string} title
     */
    function setCopyRuleButtonFeedback(
        buttonIds, token, state,
        title
    ) {
        for (const id of buttonIds) {
            const btn = document.getElementById(id);
            if (btn?.dataset.copyFeedbackToken !== token) continue;
            btn.classList.toggle('copy-pending', state === 'pending');
            btn.classList.toggle('copied', state === 'copied');
            btn.classList.toggle('copy-error', state === 'error');
            if (state === 'pending') btn.setAttribute('aria-busy', 'true');
            else btn.removeAttribute('aria-busy');
            // Pending keeps the (dimmed) copy icon; the outcome swaps in a check or a cross.
            let icon = /** @type {HTMLElement | null} */ (btn.querySelector('.copy-feedback-icon'));
            if (state === 'pending') {
                icon?.remove();
            } else {
                if (!icon) {
                    icon = document.createElement('span');
                    icon.className = 'copy-feedback-icon';
                    icon.setAttribute('aria-hidden', 'true');
                    btn.appendChild(icon);
                }
                icon.innerHTML = traceIconSvg(state === 'copied' ? 'check' : 'cross');
            }
            btn.setAttribute('title', title);
            btn.setAttribute('aria-label', title);
        }
    }

    /**
     * @param {string} text
     * @returns {boolean}
     */
    function fallbackWriteClipboardText(text) {
        const previousFocus = document.activeElement;
        const textarea = document.createElement('textarea');
        textarea.value = text;
        textarea.setAttribute('readonly', '');
        textarea.style.position = 'fixed';
        textarea.style.left = '-9999px';
        textarea.style.top = '0';
        document.body.appendChild(textarea);
        textarea.focus({ preventScroll: true });
        textarea.select();
        /** @type {boolean} */
        let ok;
        try {
            ok = document.execCommand('copy');
        } finally {
            textarea.remove();
            if (previousFocus instanceof window.HTMLElement && previousFocus.isConnected) {
                previousFocus.focus({ preventScroll: true });
            }
        }
        return ok;
    }

    /**
     * @param {string} text
     * @returns {Promise<void>}
     */
    async function writeClipboardText(text) {
        const clipboard = (/** @type {{ readonly clipboard?: Clipboard }} */ (navigator)).clipboard;
        if (clipboard !== undefined) {
            await clipboard.writeText(text);
            return;
        }
        if (!fallbackWriteClipboardText(text)) throw new Error('Clipboard copy failed');
    }

    /**
     * @param {HTMLButtonElement} button
     * @param {string} text
     */
    function showManualCopy(button, text) {
        const dialog = document.createElement('dialog');
        dialog.className = 'manual-copy';
        dialog.setAttribute('aria-label', 'Copy text');
        const label = document.createElement('label');
        label.textContent = 'Use your device’s Copy command.';
        const field = document.createElement('textarea');
        field.readOnly = true;
        field.value = text;
        label.append(field);
        const done = document.createElement('button');
        done.type = 'button';
        done.className = 'ctrl-btn';
        done.textContent = 'Done';
        done.addEventListener('click', () => dialog.close());
        dialog.append(label, done);
        dialog.addEventListener('keydown', event => event.stopPropagation());
        dialog.addEventListener('click', event => event.stopPropagation());
        dialog.addEventListener('close', () => {
            dialog.remove();
            if (button.isConnected) button.focus({ preventScroll: true });
        }, { once: true });
        // Keep the dialog in its pane without inheriting the toolbar's
        // compact segmented buttons or participating in toolbar navigation.
        (button.closest('.plan-tools') ?? button).after(dialog);
        dialog.showModal();
        field.focus({ preventScroll: true });
        // Keep the caret at the start so the first line stays in view.
        field.setSelectionRange(0, field.value.length, 'backward');
        field.scrollTop = 0;
    }

    /**
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {Event | undefined} ev
     */
    function copyRuleTreeAction(si, gi, ri, ev) {
        consumeEvent(ev);
        const ref = ruleRef(si, gi, ri);
        let origin = /** @type {HTMLButtonElement | null | undefined} */ (eventTargetElement(ev)?.closest('.tree-copy'));
        const traceGeneration = currentTraceGeneration();
        const request = ++lastCopyRequest;
        const token = String(request);
        const buttonIds = copyRuleButtonIds(ref);
        for (const id of buttonIds) {
            const button = document.getElementById(id);
            if (button) button.dataset.copyFeedbackToken = token;
        }
        setCopyRuleButtonFeedback(buttonIds, token, 'pending', 'Copying…');

        /**
         * @param {'copied' | 'error'} state
         * @param {string} title
         */
        function finish(state, title) {
            if (traceGeneration !== currentTraceGeneration()) return;
            setCopyRuleButtonFeedback(buttonIds, token, state, title);
            scheduleRuntimeTimeout(function() {
                clearCopyRuleButtonFeedback(buttonIds, token);
            }, state === 'copied' ? 1500 : 2400);
        }
        // Keep the click's user activation for ready plans. A fast keyboard
        // user can reach Copy before the first payload has finished decoding.
        /** @type {string | undefined} */
        let text;
        void (async function() {
            const store = currentTraceStore();
            const pending = requestAsyncRulePayloadForRender(store, ref, TraceStore.ruleForRef(store, ref).payload);
            if (pending) {
                await pending;
                if (traceGeneration !== currentTraceGeneration()) return;
                // Settling a fullscreen payload replaces its toolbar.
                if (origin && !origin.isConnected) origin = /** @type {HTMLButtonElement | null} */ (document.querySelector('#' + origin.id));
                if (request !== lastCopyRequest || origin === null) {
                    clearCopyRuleButtonFeedback(buttonIds, token);
                    return;
                }
                if (origin && origin.dataset.copyFeedbackToken !== token) {
                    origin.dataset.copyFeedbackToken = token;
                    setCopyRuleButtonFeedback(buttonIds, token, 'pending', 'Copying…');
                }
            }
            text = copyRulePlanText(ref);
            await writeClipboardText(text);
            finish('copied', 'Copied');
        })().catch(function() {
            finish('error', 'Copy failed. Try again');
            if (text !== undefined && origin?.isConnected && origin.dataset.copyFeedbackToken === token &&
                traceGeneration === currentTraceGeneration() &&
                (document.activeElement === origin || document.activeElement === document.body)) {
                showManualCopy(origin, text);
            }
        });
    }

    /**
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {Event | undefined} ev
     */
    function toggleRuleInfoAction(si, gi, ri, ev) {
        stopEvent(ev);
        if (!ruleHasFeature(si, gi, ri, 'info')) {
            updateBulkDetailControls();
            return;
        }

        const wasOpen = effectiveRuleOpen(si, gi, ri);
        const nextVisible = wasOpen
            ? !ruleFeatureButtonActive('info', si, gi, ri)
            : true;

        withRuleLocalViewportStability(function() {
            const layoutChange = wasOpen ? null : openRulePath(si, gi, ri);
            const change = TraceState.setRuleFeature(uiState(), si, gi, ri, 'info', nextVisible);

            if (layoutChange && layoutChange.changed) {
                refreshLayoutTransitionDisplays(layoutChange);
            }

            if (change.changed || layoutChange && layoutChange.changed) {
                renderRuleFeatureChange('info', si, gi, ri);
                refreshSearchStateForCurrentLayout();
            }
            updateBulkDetailControls();
        });
    }

    /**
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {string} tabKey
     * @param {Event | undefined} ev
     */
    function setRuleInfoTabAction(si, gi, ri, tabKey, ev) {
        stopEvent(ev);
        withRuleLocalViewportStability(function() {
            if (!setRuleInfoTab(si, gi, ri, tabKey)) return;
            clearInlineRuleInfoRenderSignature(si, gi, ri);
            renderRuleInfoPanel(si, gi, ri);
            rerenderFullscreenInfoPanel(si, gi, ri);
        });
    }

    /**
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {string} switcherKey
     * @param {number} optionIndex
     * @param {Event | undefined} ev
     */
    function setRuleInfoSwitcherAction(si, gi, ri, switcherKey, optionIndex, ev) {
        stopEvent(ev);
        withRuleLocalViewportStability(function() {
            if (!setRuleInfoSwitcher(si, gi, ri, switcherKey, optionIndex)) return;
            clearInlineRuleInfoRenderSignature(si, gi, ri);
            renderRuleInfoPanel(si, gi, ri);
            rerenderFullscreenInfoPanel(si, gi, ri);
        });
    }

    /**
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {TreeIdScope} idScope
     */
    function scrollFieldDetailsAfterRender(si, gi, ri, idScope) {
        scheduleRenderWork('field-details-scroll-' + ruleKey(si, gi, ri), function() {
            scrollRuleInfoFieldDetailIntoView(si, gi, ri, {
                idScope: idScope
            });
        });
    }

    /**
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {TreeIdScope} idScope
     */
    function renderFieldDetailsPanel(si, gi, ri, idScope) {
        if (idScope) {
            rerenderFullscreenInfoPanel(si, gi, ri);
        } else {
            updateRuleInfoDisplay(si, gi, ri);
            renderRuleInfoPanel(si, gi, ri);
            refreshRuleInfoLayoutAfterFeatureChange();
        }
        scrollFieldDetailsAfterRender(si, gi, ri, idScope);
    }

    /**
     * @param {Element} actionElement
     * @param {Event | undefined} ev
     * @returns {boolean}
     */
    function openFieldDetailsAction(actionElement, ev) {
        consumeEvent(ev);
        const graph = planGraphViewForElement(actionElement);
        const tree = graph ? null : treeMaterializedActionContext(actionElement);
        const source = graph ? graph.metadataSourceForElement(actionElement) : tree ? {
            ref: tree.ref, node: tree.row.node, idScope: tree.idScope,
            metaIndex: tree.row.kind === 'fields' ? tree.row.meta.metaIndex :
                Number(actionElement.getAttribute('data-meta-index') ?? NaN)
        } : null;
        if (!source || !Number.isInteger(source.metaIndex) || source.metaIndex < 0 || source.metaIndex >= source.node.a.length) {
            throw new Error('Field details action is not attached to a valid field');
        }
        const { ref, node, metaIndex, idScope } = source;

        return withRuleLocalViewportStability(function() {
            setRuleInfoFieldDetails(ref.si, ref.gi, ref.ri, node, metaIndex);
            clearInlineRuleInfoRenderSignature(ref.si, ref.gi, ref.ri);

            const change = TraceState.setRuleFeature(uiState(), ref.si, ref.gi, ref.ri, 'info', true);
            if (change.changed) {
                if (idScope) {
                    updateRuleInfoDisplay(ref.si, ref.gi, ref.ri);
                    refreshRuleInfoLayoutAfterFeatureChange();
                }
                refreshSearchStateForCurrentLayout();
                updateBulkDetailControls();
            }
            renderFieldDetailsPanel(ref.si, ref.gi, ref.ri, idScope);
            return true;
        });
    }

    /**
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {Event | undefined} ev
     */
    function renderInfoFieldDetailsControlChange(si, gi, ri, ev) {
        const idScope = eventTargetElement(ev)?.closest('.fullscreen-root') ? 'fs' : '';
        if (idScope === 'fs') {
            rerenderFullscreenInfoPanel(si, gi, ri);
        } else {
            renderRuleInfoPanel(si, gi, ri);
            refreshRuleInfoLayoutAfterFeatureChange();
        }
    }

    /**
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {string} tabKey
     * @param {Event | undefined} ev
     * @returns {boolean}
     */
    function pinInfoFieldDetailsAction(si, gi, ri, tabKey, ev) {
        stopEvent(ev);
        return withRuleLocalViewportStability(function() {
            if (!pinRuleInfoFieldDetails(si, gi, ri, tabKey)) return false;
            clearInlineRuleInfoRenderSignature(si, gi, ri);
            renderInfoFieldDetailsControlChange(si, gi, ri, ev);
            return true;
        });
    }

    /**
     * @param {number} si
     * @param {number} gi
     * @param {number} ri
     * @param {string} tabKey
     * @param {Event | undefined} ev
     * @returns {boolean}
     */
    function closeInfoFieldDetailsAction(si, gi, ri, tabKey, ev) {
        stopEvent(ev);
        return withRuleLocalViewportStability(function() {
            if (!closeRuleInfoFieldDetails(si, gi, ri, tabKey)) return false;
            clearInlineRuleInfoRenderSignature(si, gi, ri);
            if (!ruleHasInfo(ruleRef(si, gi, ri))) {
                TraceState.setRuleFeature(uiState(), si, gi, ri, 'info', false);
                renderRuleFeatureChange('info', si, gi, ri);
                refreshSearchStateForCurrentLayout();
                updateBulkDetailControls();
                return true;
            }
            renderInfoFieldDetailsControlChange(si, gi, ri, ev);
            return true;
        });
    }

    const detailActions = {
        applyPinnedFieldPreset: applyPinnedFieldPresetAction,
        closeInfoFieldDetails: closeInfoFieldDetailsAction,
        copyRuleTree: copyRuleTreeAction,
        openFieldDetails: openFieldDetailsAction,
        pinInfoFieldDetails: pinInfoFieldDetailsAction,
        reorderPinnedField: reorderPinnedFieldAction,
        resetPinnedFields: resetPinnedFieldsAction,
        setAllPinnedFields: setAllPinnedFieldsAction,
        setAllRuleFeature: setAllRuleFeatureAction,
        setPinnedFieldWidth: setPinnedFieldWidthAction,
        setPinnedFieldFromTree: setPinnedFieldFromTreeAction,
        setPinnedFieldVisible: setPinnedFieldVisibleAction,
        soloPinnedField: soloPinnedFieldAction,
        setRuleInfoTab: setRuleInfoTabAction,
        setRuleInfoSwitcher: setRuleInfoSwitcherAction,
        toggleRuleInfo: toggleRuleInfoAction,
        toggleRuleFields: toggleRuleFieldsAction,
        toggleRulePinned: toggleRulePinnedAction
    };

    return detailActions;
}

function refreshRuleInfoLayoutAfterFeatureChange() {
    scheduleVirtualRowsRefresh();
    scheduleDiffMoveArrows();
}

export { createTraceDetailActions };
