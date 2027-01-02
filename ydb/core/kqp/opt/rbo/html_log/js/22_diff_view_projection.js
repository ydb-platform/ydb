import { htmlEscape } from './04_core_services.js';
import { InfoTargetController } from './09_info_target_controller.js';
import { TraceActionBoundary } from './11_action_contracts.js';
import {
    currentTraceStore,
    ruleDisplayName,
    ruleState,
    traceRuleInfo,
    traceRuleStageOrdinal,
    traceStageName
} from './12_trace_access.js';
import { effectiveRuleFeature, pinnedFieldRenderSignature } from './12_trace_field_preferences.js';
import {
    diffButtonAvailabilityHtmlAttributes,
    diffButtonContentHtml,
    diffButtonPendingClass,
    deltaButtonHtml,
    ruleFeatureButtonHtml,
    ruleInfoPanelIdentityHtmlAttributes,
    ruleTitleHtml,
    scopedRuleKey
} from './14_rule_row_projection.js';
import { traceIconSvg } from './06_icons.js';
import { diffChangeStepperHtml, diffCountHtml } from './16_html_shell.js';
import { requestedPlanPositionStability, planViewMode } from './17_plan_view_state.js';
import { DiffRenderer } from './17_plan_diff_projection.js';
import { planTargetView, visiblePlanNodeElements } from './17_plan_runtime.js';
import { disposePlanViewsInSubtree, renderCombinedPlanView, renderPlanView } from './17_plan_view.js';
import { combinedDiffToolbarHtml, planToolbarHtml } from './17_plan_toolbar.js';
import { ruleHasInfo } from './18_rule_features.js';
import { infoPanelHtml } from './18_rule_info_projection.js';
import {
    infoPanelHeightHtmlAttributes,
    infoPanelResizerHtml,
    projectMountedInfoPanelHeights,
    setRuleRenderSignature
} from './18_rule_panel_projection.js';
import { diagramChangeLabel, syncDiagramComparisons } from './18_rule_graph_changes.js';
import { infoTabsModel, ruleInfoPanelPreferredHeight } from './18_rule_panel_state.js';
import { renderPendingDiffPlainTree } from './18_rule_payload_render.js';
import { clearRuleTreePending } from './18_rule_render_status.js';
import { updateRuleFeatureButtons } from './18_rule_ui_controls.js';
import { currentSearchQuery } from './21_runtime_search.js';
import { reactivateActiveSearchMatchForRule } from './21_search_projection.js';
import { diffRuntime } from './22_diff_runtime.js';
import {
    activeDiffPairKey,
    activeDiffPendingWithoutResult,
    activeDiffResultForRender,
    diffMoveScopeKey,
    diffRuleKey,
    isDiffActive,
    sameRuleRef,
    shiftedDeltaPair
} from './22_diff_state.js';
import { cancelDiffMoveArrowUpdate, scheduleDiffMoveArrows } from './22_diff_view_arrows.js';

/** @import { PlanDiffChangeStop, PlanDiffResult, PlanDiffSide } from './types/comparison' */
/** @import { ChangeHighlightEntry } from './types/details' */
/** @import { PlanNodeId, RuleRef } from './types/model' */
/** @import { CombinedPlanRenderModel, CombinedPlanViewSources, PlanDiffRenderOptions } from './types/plans' */
/** @import { TraceDiffSelection } from './types/services' */
/** @import { TreeAnchorKey, TreeIdScope } from './types/tree' */

/* Diff controls, inline/fullscreen shells, and tree projection. */

/** @param {TraceDiffSelection} which */
function clearDiffSelectionButtons(which) {
    const runtime = diffRuntime();
    const a = runtime.diffA;
    if ((which === 'a' || which === 'both') && a !== null) {
        const aBtn = document.getElementById('abtn-' + diffRuleKey(a));
        if (aBtn) {
            aBtn.classList.remove('selected-a');
            aBtn.classList.remove('diff-pending');
            aBtn.innerHTML = 'A';
        }
    }
    const b = runtime.diffB;
    if ((which === 'b' || which === 'both') && b !== null) {
        const bBtn = document.getElementById('bbtn-' + diffRuleKey(b));
        if (bBtn) {
            bBtn.classList.remove('selected-b');
            bBtn.classList.remove('diff-pending');
            bBtn.innerHTML = 'B';
        }
    }
}

/* Changes of the active comparison and the current one. Like a search match,
 * the first change is current until the user steps. */
/** @returns {{ readonly stops: readonly PlanDiffChangeStop[]; readonly index: number } | null} */
function activeDiffChanges() {
    const result = activeDiffResultForRender();
    if (result === null || !isDiffActive()) return null;
    const stops = DiffRenderer.changeStops(result);
    const cursor = diffRuntime().changeCursor;
    const index = cursor !== null && cursor.pairKey === activeDiffPairKey() && cursor.index < stops.length ? cursor.index : 0;
    return { stops, index };
}

/**
 * @param {PlanDiffSide} side
 * @param {RuleRef} ref
 * @param {string} [name]
 * @returns {string}
 */
function diffEndpointHtml(side, ref, name) {
    const source = name ? '<span>' + htmlEscape(name) + '</span> · ' : '';
    return '<span class="diff-endpoint">' + side.toUpperCase() + ' ' + source +
        (traceRuleStageOrdinal(ref.si, ref.gi, ref.ri) + 1) + '</span>';
}

/**
 * @param {PlanDiffSide} side
 * @param {RuleRef} ref
 * @returns {string}
 */
function diffEndpointTitle(side, ref) {
    return side.toUpperCase() + ': ' + (traceRuleStageOrdinal(ref.si, ref.gi, ref.ri) + 1) + '. ' +
        ruleDisplayName(ref) + ' (' + traceStageName(ref.si) + ')';
}

/** @returns {{ readonly count: string; readonly disabled: boolean } | null} */
function diffChangeStepperState() {
    const changes = activeDiffChanges();
    if (changes === null) return activeDiffPendingWithoutResult() ? { count: '…', disabled: true } : null;
    return {
        count: changes.stops.length === 0 ? diagramChangeLabel() : (changes.index + 1) + '/' + changes.stops.length,
        disabled: changes.stops.length === 0
    };
}

/* Every mounted view of the pair outlines the current change's operators. */
/** @returns {ChangeHighlightEntry[]} */
function currentChangeHighlight() {
    const changes = activeDiffChanges();
    const stop = changes?.stops[changes.index];
    const { diffA: a, diffB: b } = diffRuntime();
    const result = activeDiffResultForRender();
    if (stop === undefined || a === null || b === null || result === null) return [];
    const idsA = new Set(stop.a), idsB = new Set(stop.b);
    /** @type {Set<PlanNodeId> | undefined} */
    let combined;
    return [
        { containerId: 'tree-' + diffRuleKey(a), nodeIds: idsA },
        { containerId: 'tree-' + diffRuleKey(b), nodeIds: idsB },
        { containerId: 'tree-fs-' + diffRuleKey(a) + '-a', nodeIds: idsA },
        { containerId: 'tree-fs-' + diffRuleKey(b) + '-b', nodeIds: idsB },
        {
            containerId: 'tree-fs-' + diffRuleKey(b) + '-combined',
            // Only a mounted combined graph needs A's ids translated into B's
            // namespace. Keep that mapping through pans and virtual remounts.
            get nodeIds() {
                if (combined) return combined;
                const fromA = DiffRenderer.buildCombinedRenderModel(result).idsFromA;
                combined = new Set(idsB);
                for (const id of idsA) combined.add(fromA.get(id) ?? id);
                return combined;
            }
        }
    ];
}

/** @param {HTMLElement} host */
function syncDiffPairStepper(host) {
    const nav = /** @type {HTMLElement | null} */ (host.querySelector('.diff-pair-nav'));
    if (!nav) return;
    const prev = shiftedDeltaPair('prev') !== null;
    const next = shiftedDeltaPair('next') !== null;
    nav.hidden = !prev && !next;
    for (const button of /** @type {NodeListOf<HTMLButtonElement>} */ (nav.querySelectorAll('button'))) {
        button.disabled = button.dataset.direction === '1' ? !next : !prev;
    }
}

/**
 * @param {HTMLElement} nav
 * @param {ReturnType<typeof diffChangeStepperState>} state
 */
function syncDiffChangeStepper(nav, state) {
    nav.hidden = state === null;
    const count = /** @type {HTMLElement | null} */ (nav.querySelector('.diff-change-count'));
    if (count && count.textContent !== (state?.count ?? '')) count.innerHTML = diffCountHtml(state?.count);
    const single = state?.count === '1/1';
    if (count) count.hidden = single;
    for (const button of /** @type {NodeListOf<HTMLButtonElement>} */ (nav.querySelectorAll('button'))) {
        const next = button.dataset.direction === '1';
        button.disabled = state?.disabled ?? true;
        button.hidden = button.disabled || (single && !next);
        if (!next) continue;
        const label = single ? 'Show change' : 'Next change';
        if (button.title !== label) {
            button.title = label;
            button.setAttribute('aria-label', label);
            button.innerHTML = single ? traceIconSvg('locate') : '&#8250;';
        }
    }
}

function updateDiffChangeSteppers() {
    const state = diffChangeStepperState();
    for (const nav of /** @type {NodeListOf<HTMLElement>} */ (document.querySelectorAll('.diff-change-nav'))) {
        syncDiffChangeStepper(nav, state);
    }
    InfoTargetController.setChangeHighlight(currentChangeHighlight());
}

/* The top-bar chip names the compared rules, steps through their changes,
 * and closes the comparison (or clears a pending A/B selection). */
function updateDiffButton() {
    syncDiagramComparisons(document);
    const chip = document.getElementById('diff-chip');
    const pair = document.getElementById('diff-chip-pair');
    const btn = document.getElementById('diff-button');
    if (!chip || !pair || !btn) return;
    const runtime = diffRuntime();
    const endpoints = (/** @type {const} */ ([['a', runtime.diffA], ['b', runtime.diffB]]))
        .flatMap(([side, ref]) => ref === null ? [] : [{ side, ref }]);
    const active = runtime.savedDiffState !== null;
    syncDiffPairStepper(chip);
    const combined = document.getElementById('diff-combined');
    if (combined) combined.hidden = !active || !!runtime.lastDiffError;
    chip.hidden = endpoints.length === 0 && !runtime.lastDiffError;
    chip.classList.toggle('diff-active', active);
    const { diffA: a, diffB: b } = runtime;
    const source = /** @param {RuleRef} ref */ (ref) => currentTraceStore().stages[ref.si].sourceTraceTitle;
    const shared = a && b && a.si === b.si ? source(a) : undefined;
    const distinguishStages = a !== null && b !== null && a.si !== b.si && source(a) === source(b) &&
        traceRuleStageOrdinal(a.si, a.gi, a.ri) === traceRuleStageOrdinal(b.si, b.gi, b.ri);
    const prefix = shared ? '<span class="diff-source">' + htmlEscape(shared) + '</span> · ' : '';
    pair.innerHTML = prefix + endpoints.map(({ side, ref }) => {
        const name = distinguishStages ? traceStageName(ref.si) : source(ref);
        return diffEndpointHtml(side, ref, shared ? undefined : name);
    }).join(' <span class="diff-swap">↔</span> ');
    let title = endpoints.map(endpoint => diffEndpointTitle(endpoint.side, endpoint.ref)).join('\n');
    const close = active ? 'Close comparison' : 'Clear A/B selection';
    btn.title = close;
    btn.setAttribute('aria-label', close);
    const limited = !runtime.lastDiffError && activeDiffResultForRender()?.statistics.limited === true;
    if (runtime.lastDiffError) title = runtime.lastDiffError;
    else if (limited) {
        pair.insertAdjacentText('beforeend', ' \u00b7 limited');
        title += '\nMatching reached its work limit. All nodes and edges are shown, but some correspondences may remain unresolved.';
    }
    chip.classList.toggle('diff-error', runtime.lastDiffError !== '');
    btn.classList.toggle('diff-error', runtime.lastDiffError !== '');
    chip.classList.toggle('diff-limited', limited);
    // The panes already identify both rules. Keep the pair available on
    // hover and to screen readers without repeating it beside every step.
    pair.hidden = active && !limited && !runtime.lastDiffError;
    chip.title = title;
    chip.setAttribute('aria-label', title || 'Comparison');
    pair.title = title;
    updateDiffChangeSteppers();
}

/* Center one change in every mounted view of the comparison: the dialog's
 * panes (or combined graph) when it is open, else the inline panes. */
/* Move a pane only when its target is not comfortably in view (inside the
 * middle 60% of the pane), so stepping between nearby changes keeps panes still. */

/**
 * @param {Element | null} container
 * @param {PlanNodeId | null} nodeId
 */
function revealChangeTarget(container, nodeId) {
    if (container === null || nodeId === null) return;
    const view = planTargetView(container);
    if (view === null) return;
    const target = { type: /** @type {const} */ ('node'), nodeId };
    const element = visiblePlanNodeElements(container, new Set([nodeId])).at(0);
    if (element !== undefined) {
        const pane = (container.querySelector('.plan-graph-viewport') ?? container).getBoundingClientRect();
        const box = element.getBoundingClientRect();
        const margin = pane.height * 0.2;
        if (box.top >= pane.top + margin && box.bottom <= pane.bottom - margin &&
                box.left < pane.right && box.right > pane.left) return;
    }
    view.revealTarget(target, 'center');
}

/* Bring one change into every mounted view of the comparison: the dialog's
 * panes (or combined graph) when it is open, else the inline panes. Each side
 * shows the change's first outlined operator; a side without one shows the
 * nearest kept ancestor. */
/** @param {PlanDiffChangeStop} stop */
function revealDiffChange(stop) {
    const runtime = diffRuntime();
    const a = runtime.diffA, b = runtime.diffB, result = activeDiffResultForRender();
    if (a === null || b === null || result === null) return;
    const dialog = document.getElementById('fullscreen-rule');
    const inDialog = dialog !== null && dialog.classList.contains('fullscreen-diff-mode');
    const firstA = stop.a.at(0) ?? stop.anchorA, firstB = stop.b.at(0) ?? stop.anchorB;
    if (inDialog && runtime.combined) {
        const fromA = DiffRenderer.buildCombinedRenderModel(result).idsFromA;
        revealChangeTarget(document.getElementById('tree-fs-' + diffRuleKey(b) + '-combined'),
            stop.b.at(0) ?? (stop.a.at(0) === undefined ? firstB : fromA.get(stop.a[0]) ?? firstB));
        return;
    }
    const container = /** @param {RuleRef} ref @param {PlanDiffSide} side */ (ref, side) => document.getElementById(
        inDialog ? 'tree-fs-' + diffRuleKey(ref) + '-' + side : 'tree-' + diffRuleKey(ref));
    revealChangeTarget(container(a, 'a'), firstA);
    revealChangeTarget(container(b, 'b'), firstB);
}

/**
 * @param {RuleRef} ref
 * @param {PlanDiffSide} [side]
 * @returns {string}
 */
function fullscreenFeatureButtonsHtml(ref, side) {
    const html = ruleFeatureButtonHtml(ref, 'fields', null, side) +
        ruleFeatureButtonHtml(ref, 'pinned', null, side) +
        ruleFeatureButtonHtml(ref, 'info', null, side);
    return side === undefined ? html : '<span class="combined-source-controls" data-diff-source="' + side +
        '" role="group" aria-label="Plan ' + side.toUpperCase() + ' controls"><span>' + side.toUpperCase() + '</span>' + html + '</span>';
}

/**
 * @param {RuleRef} ref
 * @returns {string}
 */
function fullscreenDiffSelectorButtonsHtml(ref) {
    const runtime = diffRuntime();
    return deltaButtonHtml(ref) + '<button class="tbtn ab' +
           (sameRuleRef(runtime.diffA, ref.si, ref.gi, ref.ri) ? ' selected-a' : '') +
           diffButtonPendingClass(ref, 'a') +
           '"' + TraceActionBoundary.actionAttr('set-diff-a', ref.si, ref.gi, ref.ri) +
           diffButtonAvailabilityHtmlAttributes(ref, 'a') + '>' +
           diffButtonContentHtml(ref, 'a') + '</button>' +
           '<button class="tbtn ab' +
           (sameRuleRef(runtime.diffB, ref.si, ref.gi, ref.ri) ? ' selected-b' : '') +
           diffButtonPendingClass(ref, 'b') +
           '"' + TraceActionBoundary.actionAttr('set-diff-b', ref.si, ref.gi, ref.ri) +
           diffButtonAvailabilityHtmlAttributes(ref, 'b') + '>' +
           diffButtonContentHtml(ref, 'b') + '</button>';
}

/**
 * @param {RuleRef} ref
 * @returns {string}
 */
function fullscreenDiffRuleHeaderHtml(ref) {
    return '<div class="rule-title-bar"' +
           TraceActionBoundary.actionAttr(
               'close-rule-fullscreen-to-rule-from-title', ref.si, ref.gi, ref.ri
           ) + '>' +
           '<div class="title-left">' +
           '<div class="rule-title">' + ruleTitleHtml(ref, true) + '</div>' +
           fullscreenFeatureButtonsHtml(ref) +
           '</div>' +
           '<div class="title-right">' + fullscreenDiffSelectorButtonsHtml(ref) + '</div>' +
           '</div>';
}

/**
 * @param {PlanDiffSide} side
 * @returns {TreeIdScope}
 */
function diffTreeIdScope(side) {
    return side === 'a' ? 'fsdiff-a' : 'fsdiff-b';
}

/**
 * @param {RuleRef} ref
 * @param {PlanDiffSide} side
 * @returns {string}
 */
function fullscreenDiffInfoHtml(ref, side, labelSource = false) {
    if (!ruleState(ref.si, ref.gi, ref.ri).info || !ruleHasInfo(ref)) return '';
    const idScope = diffTreeIdScope(side);
    const key = scopedRuleKey(ref, idScope);
    const sections = traceRuleInfo(ref.si, ref.gi, ref.ri);
    const tabbed = infoTabsModel(sections, ref.si, ref.gi, ref.ri) !== null;
    return (labelSource ? '' : infoPanelResizerHtml()) +
           '<div class="rule-info-panel visible' + (tabbed ? ' info-panel-tabbed' : '') +
           '" id="info-' + key + '"' +
           (labelSource ? ' role="region" aria-label="Plan ' + side.toUpperCase() + ' details"' : '') +
           ruleInfoPanelIdentityHtmlAttributes(ref) +
           (labelSource ? '' : infoPanelHeightHtmlAttributes(ruleInfoPanelPreferredHeight(ref) ?? undefined)) + '>' +
           (labelSource ? '<div class="combined-info-source">Plan ' + side.toUpperCase() + '</div>' : '') +
           '<div class="rule-info-content" id="info-content-' + key + '">' +
           infoPanelHtml(
               sections,
               ref.si,
               ref.gi,
               ref.ri,
               { idScope }
           ) +
           '</div></div>';
}

/**
 * @param {CombinedPlanRenderModel} model
 * @param {RuleRef} a
 * @param {RuleRef} b
 * @returns {CombinedPlanViewSources}
 */
function combinedSources(model, a, b) {
    return {
        nodes: model.sources,
        a: { ref: a, ids: model.idsFromA, showFields: effectiveRuleFeature(a.si, a.gi, a.ri, 'fields'),
            showPinned: effectiveRuleFeature(a.si, a.gi, a.ri, 'pinned') },
        b: { ref: b, ids: model.idsFromB, showFields: effectiveRuleFeature(b.si, b.gi, b.ri, 'fields'),
            showPinned: effectiveRuleFeature(b.si, b.gi, b.ri, 'pinned') }
    };
}

/**
 * @param {HTMLElement} container
 * @param {PlanDiffResult} diffResult
 * @param {string} key
 * @param {PlanDiffSide} side
 * @param {RuleRef} ref
 * @param {TreeIdScope} idScope
 */
function renderDiffTreeIntoContainer(
    container,
    diffResult,
    key,
    side,
    ref,
    idScope,
    moveScope = diffMoveScopeKey()
) {
    const showPinned = effectiveRuleFeature(ref.si, ref.gi, ref.ri, 'pinned');
    const showFields = effectiveRuleFeature(ref.si, ref.gi, ref.ri, 'fields');
    const renderModel = DiffRenderer.buildSideRenderModel(diffResult, side, {
        moveScope
    });
    const a = diffRuntime().diffA, b = diffRuntime().diffB;
    const peer = side === 'a' ? b : a;
    /** @type {PlanDiffRenderOptions} */
    const renderOptions = { ...renderModel.renderOptions };
    if (peer) {
        // A follows B only out of the combined view, which is drawn in B's ids.
        if (side === 'a') renderOptions.anchorPeer = {
            ref: peer, ids: new Map(diffResult.matches.map(match => [match.b, match.a])), onlyFromCombined: true
        };
        // If only one snapshot has estimates, line up the two plan rows
        // without reserving any empty columns on the other side.
        renderOptions.peerPinned = planViewMode(peer) === 'tree' &&
            effectiveRuleFeature(peer.si, peer.gi, peer.ri, 'pinned');
    }
    if (!idScope && requestedPlanPositionStability() && planViewMode(ref) === 'graph' && a && b) {
        const model = DiffRenderer.buildCombinedRenderModel(diffResult);
        renderOptions.alignment = {
            key: activeDiffPairKey(), tree: model.tree, side,
            ids: side === 'a' ? model.idsFromA : model.idsFromB,
            options: { ...model.renderOptions, sources: combinedSources(model, a, b) }
        };
    }
    /** @type {TreeAnchorKey} */
    const anchorKey = `diff:${activeDiffPairKey()}:${side}`;
    renderPlanView(
        container,
        renderModel.tree,
        ref,
        key,
        anchorKey,
        idScope,
        showFields,
        showPinned,
        currentSearchQuery(),
        renderOptions
    );
}

/**
 * @param {RuleRef} ref
 * @param {PlanDiffSide} side
 * @param {string} key
 * @returns {string}
 */
function renderFullscreenDiffSideShell(ref, side, key) {
    return '<div class="rule-cell expanded fullscreen-diff-rule fullscreen-diff-side" data-side="' +
           side + '">' +
           '<div class="rule-exp-wrap">' +
           fullscreenDiffRuleHeaderHtml(ref) +
           '<div class="rule-content">' +
           '<div class="rule-tree-pane">' +
           planToolbarHtml(ref, key, true, true) +
           '<div class="rule-tree-wrap diff-tree-wrap" id="tree-' + key + '"></div>' +
           '</div>' +
           fullscreenDiffInfoHtml(ref, side) +
           '</div>' +
           '</div>' +
           '</div>';
}

/**
 * @param {HTMLElement} container
 * @param {string} key
 * @param {PlanDiffSide} side
 * @param {RuleRef} ref
 * @param {PlanDiffResult} diffResult
 * @param {string} moveScope
 */
function mountFullscreenDiffSideTree(container, key, side, ref, diffResult, moveScope) {
    const treeContainer = /** @type {HTMLElement | null} */ (container.querySelector('#tree-' + key));
    if (treeContainer === null) throw new Error('Fullscreen diff tree mount is missing');
    renderDiffTreeIntoContainer(
        treeContainer,
        diffResult,
        key,
        side,
        ref,
        diffTreeIdScope(side),
        moveScope
    );
}

/**
 * @param {HTMLElement} container
 * @param {RuleRef} a
 * @param {RuleRef} b
 * @param {string} keyA
 * @param {string} keyB
 * @param {string} moveScope
 * @param {PlanDiffResult} diffResult
 */
function mountFullscreenDiffPairTrees(container, a, b, keyA, keyB, moveScope, diffResult) {
    mountFullscreenDiffSideTree(
        container,
        keyA,
        'a',
        a,
        diffResult,
        moveScope
    );
    mountFullscreenDiffSideTree(
        container,
        keyB,
        'b',
        b,
        diffResult,
        moveScope
    );
}

/**
 * @param {RuleRef} ref
 * @param {PlanDiffSide} side
 * @param {PlanDiffResult | null} diffResult
 */
function renderDiffRuleTree(ref, side, diffResult) {
    const key = diffRuleKey(ref);
    const container = document.getElementById('tree-' + key);
    if (!container) {
        clearRuleTreePending(ref.si, ref.gi, ref.ri);
        return;
    }
    if (!container.isConnected) return;

    clearRuleTreePending(ref.si, ref.gi, ref.ri);
    container.classList.remove('fullscreen-diff-wrap');
    container.classList.remove('diff-tree-wrap');
    if (!diffResult) {
        renderPendingDiffPlainTree(ref);
        return;
    }

    container.classList.add('diff-tree-wrap');
    renderDiffTreeIntoContainer(container, diffResult, key, side, ref, '');
    setRuleRenderSignature(container, {
        kind: 'diff-tree',
        query: currentSearchQuery(),
        diffSide: side,
        diffPair: activeDiffPairKey(),
        diffResult: diffResult,
        showFields: effectiveRuleFeature(ref.si, ref.gi, ref.ri, 'fields'),
        showPinned: effectiveRuleFeature(ref.si, ref.gi, ref.ri, 'pinned'),
        pinnedFields: pinnedFieldRenderSignature()
    });
    updateRuleFeatureButtons(ref.si, ref.gi, ref.ri);
    reactivateActiveSearchMatchForRule(ref.si, ref.gi, ref.ri);
    scheduleDiffMoveArrows();
}

/** @returns {boolean} */
function renderDiffInlineTrees(diffResult = activeDiffResultForRender()) {
    const runtime = diffRuntime();
    const a = runtime.diffA;
    const b = runtime.diffB;
    if (a === null || b === null) return false;

    renderDiffRuleTree(a, 'a', diffResult);
    renderDiffRuleTree(b, 'b', diffResult);
    cancelDiffMoveArrowUpdate();
    scheduleDiffMoveArrows();
    return true;
}

/** @returns {HTMLElement} */
function createDiffPresentationBar() {
    const button = /** @param {string} command @param {string} label @param {string} title */ (command, label, title) =>
        '<button type="button"' + TraceActionBoundary.actionAttr('diff-presentation') +
        ' data-diff-presentation="' + command + '" title="' + title + '" aria-label="' + label + '">' +
        traceIconSvg(command === 'split' ? 'split' : 'merge') + '<span>' + label + '</span></button>';
    const bar = document.createElement('div');
    bar.className = 'diff-presentation-bar';
    bar.innerHTML = '<span class="diff-presentation-controls">' +
        '<span class="segmented-control diff-presentation-mode" role="group" aria-label="Diff presentation">' +
        button('split', 'Split', 'Show A and B in separate panes') +
        button('combined', 'Combined', 'Show A and B as one combined graph') + '</span>' +
        '<span class="diff-status-error" role="status" hidden>Diff unavailable</span>' + diffChangeStepperHtml() +
        '</span>';
    return bar;
}

// A worker can complete between pointerdown and pointerup. Preserve the
// actual buttons throughout the comparison.
/** @param {HTMLElement} host */
function syncDiffPresentationBar(host) {
    const { combined, lastDiffError } = diffRuntime();
    const bar = /** @type {HTMLElement | null} */ (host.querySelector('.diff-presentation-bar')) ?? createDiffPresentationBar();
    if (activeDiffPendingWithoutResult()) bar.setAttribute('aria-busy', 'true');
    else bar.removeAttribute('aria-busy');
    for (const button of /** @type {NodeListOf<HTMLButtonElement>} */ (bar.querySelectorAll('[data-diff-presentation]'))) {
        const pressed = (button.dataset.diffPresentation === 'combined') === combined;
        button.setAttribute('aria-pressed', String(pressed));
        button.classList.toggle('active', pressed);
    }
    const error = /** @type {HTMLElement | null} */ (bar.querySelector('.diff-status-error'));
    if (error) {
        error.hidden = !lastDiffError;
        error.title = lastDiffError;
    }
    syncDiffPairStepper(bar);
    const nav = /** @type {HTMLElement | null} */ (bar.querySelector('.diff-change-nav'));
    if (nav) syncDiffChangeStepper(nav, lastDiffError ? null : diffChangeStepperState());
    if (!bar.parentElement) host.appendChild(bar);
}

// One divider budgets space for both details panes. As with the combined
// graph, B owns the dimension when both are open. Tab and scroll state
// still belong to each source separately.

/**
 * @param {RuleRef} a
 * @param {RuleRef} b
 * @returns {string}
 */
function combinedDetailsHtml(a, b) {
    const left = fullscreenDiffInfoHtml(a, 'a', true);
    const right = fullscreenDiffInfoHtml(b, 'b', true);
    if (!left && !right) return '';
    const owner = right ? b : a;
    return infoPanelResizerHtml() +
        '<div class="combined-details"' + ruleInfoPanelIdentityHtmlAttributes(owner) +
        infoPanelHeightHtmlAttributes(ruleInfoPanelPreferredHeight(owner) ?? undefined) + '>' +
        left + right + '</div>';
}

/* One union graph of the pair; B drives its shape (see buildCombinedRenderModel). */

/**
 * @param {HTMLElement} container
 * @param {RuleRef} a
 * @param {RuleRef} b
 * @param {PlanDiffResult} diffResult
 * @param {boolean} keepControls
 */
function renderFullscreenCombinedDiff(
    container, a, b, diffResult, keepControls
) {
    const key = 'fs-' + diffRuleKey(b) + '-combined';
    if (!keepControls) container.innerHTML =
        '<div class="rule-cell expanded fullscreen-diff-rule fullscreen-diff-combined">' +
        '<div class="rule-exp-wrap"><div class="rule-title-bar"><div class="title-left"><div class="rule-title">' +
        '<span class="diff-source">' + ruleTitleHtml(a, true) + '</span>' +
        '<span class="diff-combined-arrow" aria-label="compared with"> → </span>' +
        '<span class="diff-source">' + ruleTitleHtml(b, true) + '</span>' +
        '</div>' + fullscreenFeatureButtonsHtml(a, 'a') + fullscreenFeatureButtonsHtml(b, 'b') + '</div>' +
        '</div><div class="rule-content"><div class="rule-tree-pane">' +
        combinedDiffToolbarHtml(b) +
        '<div class="rule-tree-wrap diff-tree-wrap" id="tree-' + key + '"></div>' +
        '</div>' + combinedDetailsHtml(a, b) + '</div></div></div>';
    const graph = /** @type {HTMLElement | null} */ (container.querySelector('#tree-' + key));
    if (graph === null) throw new Error('Combined diff graph mount is missing');
    const model = DiffRenderer.buildCombinedRenderModel(diffResult);
    renderCombinedPlanView(graph, model.tree, b, key, activeDiffPairKey(),
        effectiveRuleFeature(b.si, b.gi, b.ri, 'fields'), effectiveRuleFeature(b.si, b.gi, b.ri, 'pinned'),
        currentSearchQuery(), {
            ...model.renderOptions,
            sources: combinedSources(model, a, b),
            anchorPeer: { ref: a, ids: model.idsFromA, onlyFromCombined: false }
        });
    projectMountedInfoPanelHeights(container);
}

/**
 * @param {HTMLElement} container
 * @param {string} fullscreenKey
 * @param {PlanDiffResult} diffResult
 * @param {boolean} keepControls
 */
function renderFullscreenDiffPair(container, fullscreenKey, diffResult, keepControls) {
    const runtime = diffRuntime();
    const a = runtime.diffA;
    const b = runtime.diffB;
    if (a === null || b === null) {
        throw new Error('Fullscreen diff requires both selected rules');
    }
    const moveScope = 'fs-' + fullscreenKey;
    const keyA = 'fs-' + diffRuleKey(a) + '-a';
    const keyB = 'fs-' + diffRuleKey(b) + '-b';
    if (!container.isConnected) {
        throw new Error('Fullscreen diff container is not mounted');
    }

    container.classList.add('fullscreen-diff-wrap');
    disposePlanViewsInSubtree(container);
    if (runtime.combined) {
        renderFullscreenCombinedDiff(container, a, b, diffResult, keepControls);
        scheduleDiffMoveArrows();
        return;
    }
    if (!keepControls) container.innerHTML =
        '<div class="fullscreen-diff-pair">' +
            renderFullscreenDiffSideShell(a, 'a', keyA) +
            renderFullscreenDiffSideShell(b, 'b', keyB) +
        '</div>';
    mountFullscreenDiffPairTrees(container, a, b, keyA, keyB, moveScope, diffResult);
    projectMountedInfoPanelHeights(container);
    scheduleDiffMoveArrows();
}

export {
    activeDiffChanges,
    clearDiffSelectionButtons,
    syncDiffPresentationBar,
    renderDiffInlineTrees,
    renderDiffRuleTree,
    renderFullscreenDiffPair,
    revealDiffChange,
    updateDiffButton,
    updateDiffChangeSteppers
};
